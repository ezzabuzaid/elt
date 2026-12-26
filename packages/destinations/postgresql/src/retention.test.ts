import assert from 'node:assert/strict';
import { test } from 'node:test';

import { Latch, SemaphoreSlim } from '@zukhruf/async';
import { Postgres } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

import {
  Catalog,
  type ChangeSignal,
  Connection,
  Copy,
  type CopyConfiguration,
  Gauge,
  Pipeline,
  Source,
  type SourceMessage,
  Stream,
  type Upstream,
} from '@eltjs/elt';

import {
  PostgresDestination,
  PostgresSyncHistory,
  type PostgresTable,
} from './index.ts';
import { warehouseDatabases } from './testing/warehouse-databases.ts';

const databases = warehouseDatabases(
  new Postgres({ environment: process.env }),
);

// The upstream of a test source, which the test fills before it reads.
class Filled extends Gauge<number> {
  protected async read(): Promise<number> {
    return 0;
  }
}

// A step of a test source's read: a message, or a wait the test ends.
type Step = SourceMessage | (() => Promise<void>);

// Reads the steps a test scripts for each stream, keyed by the stream's name.
class Scripted extends Source {
  readonly identity = 'scripted';
  protected readonly catalog: Catalog;
  readonly #steps: Readonly<Record<string, readonly Step[]>>;

  constructor(
    streams: readonly Stream[],
    steps: Readonly<Record<string, readonly Step[]>>,
  ) {
    super();
    this.catalog = new Catalog(streams);
    this.#steps = steps;
  }

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  override changeSignals(streams: readonly Stream[]): ChangeSignal[] {
    return [{ gauge: new Filled(), streams, interval: 1000, timeout: 1000 }];
  }

  protected override async *extract(configuration: CopyConfiguration) {
    for (const step of this.#steps[configuration.stream.name] ?? [])
      if (typeof step === 'function') await step();
      else yield step;
  }
}

// Notes keyed by id; a newer copy of a note has a greater version.
const notes = () =>
  new Stream({
    name: 'notes',
    jsonSchema: {
      type: 'object',
      description: 'A note.',
      properties: {
        id: { type: 'string', description: 'Note id.' },
        version: { type: 'integer', description: 'Version of the note.' },
        body: { type: 'string', description: 'Text of the note.' },
      },
      required: ['id', 'version'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['incremental'],
  });

const note = (id: string, version: number, body: string) => ({
  stream: 'notes',
  data: { id, version, body },
});
const checkpoint = (stream: string, read: number) => ({
  type: 'STATE' as const,
  stream,
  state: { read },
});

// A destination of the database, with the retention a test sets, a pass of
// one copy that keeps the newest version of each note, or of the copy a test
// gives, and the wall time of every pass, which the test moves, as elt's own
// tests do (ADR 0019). The timers run for real, so a pass runs as it does, but
// the time of each commit, which the retention compares with its window, is
// the test's own: a slow machine cannot make a commit older than the test
// says. Each test owns its wall time, because the tests of a file run at the
// same time: one test's 29 days would otherwise age every other test's commits.
function warehouse(
  url: string,
  retention?: Temporal.Duration,
  stream: Stream = notes(),
) {
  let now = Date.UTC(2026, 0, 1);
  const clock = {
    Date: { now: () => now },
    performance,
    setTimeout,
    clearTimeout,
  };
  const elapse = (duration: Temporal.DurationLike) => {
    now += Temporal.Duration.from(duration).total('milliseconds');
  };
  const destination = new PostgresDestination({
    url,
    ...(retention === undefined ? {} : { retention }),
  });
  const pass = (
    steps: Readonly<Record<string, readonly Step[]>>,
    copy: Copy<PostgresTable> = new Copy(
      stream,
      destination.table(stream.name),
      {
        id: stream.name,
        syncMode: 'incremental',
        destinationSyncMode: 'append_dedup',
        cursorField: 'version',
      },
    ),
  ) =>
    new Pipeline({
      clock,
      history: new PostgresSyncHistory({ url }),
      connections: [
        new Connection({
          name: 'raw',
          source: new Scripted([stream], steps),
          destination,
          steps: [copy],
        }),
      ],
      admission: new SemaphoreSlim(1),
    });
  return { destination, pass, clock, elapse };
}

// A client of the test's own, ended with the test.
function client(url: string, stack: AsyncDisposableStack): postgres.Sql {
  return stack.use(postgres(url, { max: 1, onnotice: () => {} }));
}

async function positions(destination: PostgresDestination) {
  const listed = await destination.positions();
  if ('expired' in listed) assert.fail(listed.expired);
  return listed;
}

async function newest(destination: PostgresDestination): Promise<string> {
  const position = (await positions(destination)).at(-1);
  if (position === undefined) assert.fail('the database has no position yet');
  return position;
}

// The rows a query reads as of a position, or as of the newest one.
async function asOf(
  destination: PostgresDestination,
  query: string,
  position?: string,
) {
  const reading = await destination.reading(position);
  if ('expired' in reading) assert.fail(reading.expired);
  await using _reading = reading;
  return (await reading.sql.unsafe(query)).map((row) => Object.assign({}, row));
}

// Why a reading of a position is expired; fails when it is not.
async function expiredReading(
  destination: PostgresDestination,
  position: string,
): Promise<string> {
  const reading = await destination.reading(position);
  if (!('expired' in reading)) {
    await reading[Symbol.asyncDispose]();
    assert.fail(`${position} reads`);
  }
  return reading.expired;
}

// The bodies that the history of _warehouse.raw_notes keeps, oldest replaced first.
async function kept(sql: postgres.Sql, column = 'body') {
  const [history] = await sql<{ name: string }[]>`
    SELECT relname AS name FROM pg_class
    WHERE relnamespace = '_warehouse'::regnamespace AND relkind = 'r' AND relname LIKE '\_elt\_history\_%'`;
  if (history === undefined) assert.fail('_warehouse has no history');
  return (
    await sql.unsafe<{ value: unknown }[]>(
      `SELECT "${column}" AS value FROM _warehouse."${history.name}" ORDER BY replaced_in, 1`,
    )
  ).map(({ value }) => value);
}

const body = 'SELECT body FROM marts.notes';
const retentionReason = /retention/;

test('a commit after the window deletes the history that only positions older than the window read, and the oldest position left reads exactly', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = client(database.connectionString, clients);
  const { destination, pass, elapse } = warehouse(
    database.connectionString,
    Temporal.Duration.from({ seconds: 1 }),
  );
  await pass({ notes: [note('n1', 1, 'first'), checkpoint('notes', 1)] }).run();
  await pass({
    notes: [note('n1', 2, 'second'), checkpoint('notes', 2)],
  }).run();
  const second = await newest(destination);
  elapse({ milliseconds: 1500 });

  await pass({ notes: [note('n1', 3, 'third'), checkpoint('notes', 3)] }).run();

  assert.deepEqual(await positions(destination), [
    second,
    await newest(destination),
  ]);
  assert.deepEqual(await asOf(destination, body, second), [{ body: 'second' }]);
  assert.deepEqual(await kept(sql), ['second']);
});

test('the retention deletes the commits before the oldest position it keeps and the closed loads left with none, and that position still lists and reads', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = client(database.connectionString, clients);
  const { destination, pass, elapse } = warehouse(
    database.connectionString,
    Temporal.Duration.from({ seconds: 1 }),
  );
  await pass({ notes: [note('n1', 1, 'first'), checkpoint('notes', 1)] }).run();
  await pass({
    notes: [note('n1', 2, 'second'), checkpoint('notes', 2)],
  }).run();
  const second = await newest(destination);
  elapse({ milliseconds: 1500 });

  await pass({ notes: [note('n1', 3, 'third'), checkpoint('notes', 3)] }).run();

  const [oldest] = await sql<{ number: number }[]>`
    SELECT min("number") AS "number" FROM _warehouse."_elt_commits"`;
  assert.equal(oldest?.number, Number(second.split(':')[1]));
  assert.deepEqual(
    (
      await sql<{ id: string }[]>`
        SELECT "id" FROM _warehouse."_elt_loads" AS l
        WHERE NOT EXISTS (SELECT 1 FROM _warehouse."_elt_commits" AS c WHERE c."load" = l."id")`
    ).map(({ id }) => id),
    [],
  );
  const last = await newest(destination);
  assert.deepEqual(await positions(destination), [second, last]);
  assert.deepEqual(await destination.positions(second), [last]);
  assert.deepEqual(await asOf(destination, body, second), [{ body: 'second' }]);
});

test('the retention keeps an open load that has no commit yet, and that load commits after it', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = client(database.connectionString, clients);
  const url = database.connectionString;
  const { pass, clock, elapse } = warehouse(
    url,
    Temporal.Duration.from({ seconds: 1 }),
  );
  const reached = new Latch();
  const released = new Latch();
  const stream = notes();
  const drafts = new PostgresDestination({
    url,
    retention: Temporal.Duration.from({ seconds: 1 }),
  });
  const copy = new Copy(stream, drafts.table('drafts_notes'), {
    id: 'drafts_notes',
    syncMode: 'incremental',
    destinationSyncMode: 'append_dedup',
    cursorField: 'version',
  });
  const draftPass = new Pipeline({
    clock,
    history: new PostgresSyncHistory({ url }),
    connections: [
      new Connection({
        name: 'drafts',
        source: new Scripted([stream], {
          notes: [
            async () => {
              reached.open();
              await released.wait();
            },
            note('d1', 1, 'draft'),
            checkpoint('notes', 1),
          ],
        }),
        destination: drafts,
        steps: [copy],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const openDrafts = () => sql<{ id: string }[]>`
    SELECT "id" FROM _warehouse."_elt_loads"
    WHERE "connector" = 'drafts' AND "closed_at" IS NULL`;
  await pass({ notes: [note('n1', 1, 'first'), checkpoint('notes', 1)] }).run();
  await pass({
    notes: [note('n1', 2, 'second'), checkpoint('notes', 2)],
  }).run();
  const running = draftPass.run();
  await reached.wait();
  const open = (await openDrafts()).map(({ id }) => id);
  elapse({ milliseconds: 1500 });

  await pass({ notes: [note('n1', 3, 'third'), checkpoint('notes', 3)] }).run();

  assert.equal(open.length, 1);
  assert.deepEqual(
    (await openDrafts()).map(({ id }) => id),
    open,
  );
  released.open();
  await running;
  assert.deepEqual(await asOf(drafts, 'SELECT body FROM marts.drafts_notes'), [
    { body: 'draft' },
  ]);
});

test('a reading of a position older than the window, and the positions after it, are expired with a reason that names the retention', async () => {
  await using database = await databases.database();
  const { destination, pass, elapse } = warehouse(
    database.connectionString,
    Temporal.Duration.from({ seconds: 1 }),
  );
  await pass({ notes: [note('n1', 1, 'first'), checkpoint('notes', 1)] }).run();
  const first = await newest(destination);
  await pass({
    notes: [note('n1', 2, 'second'), checkpoint('notes', 2)],
  }).run();
  elapse({ milliseconds: 1500 });

  await pass({ notes: [note('n1', 3, 'third'), checkpoint('notes', 3)] }).run();

  assert.match(await expiredReading(destination, first), retentionReason);
  const after = await destination.positions(first);
  assert.ok('expired' in after, JSON.stringify(after));
  assert.match(after.expired, retentionReason);
});

test('the commit that first outwaits the window keeps readable each position inside it, and the newest position older than it', async () => {
  await using database = await databases.database();
  const { destination, pass, elapse } = warehouse(
    database.connectionString,
    Temporal.Duration.from({ seconds: 4 }),
  );
  await pass({ notes: [note('n1', 1, 'first'), checkpoint('notes', 1)] }).run();
  const first = await newest(destination);
  elapse({ milliseconds: 2400 });
  await pass({
    notes: [note('n1', 2, 'second'), checkpoint('notes', 2)],
  }).run();
  const second = await newest(destination);
  await pass({ notes: [note('n1', 3, 'third'), checkpoint('notes', 3)] }).run();
  const third = await newest(destination);
  elapse({ milliseconds: 2400 });

  await pass({
    notes: [note('n1', 4, 'fourth'), checkpoint('notes', 4)],
  }).run();

  assert.deepEqual(await positions(destination), [
    first,
    second,
    third,
    await newest(destination),
  ]);
  assert.deepEqual(await asOf(destination, body, first), [{ body: 'first' }]);
  assert.deepEqual(await asOf(destination, body, second), [{ body: 'second' }]);
});

test('with no window set, the window is 30 days: a position stays readable for 30 days and is expired after', async () => {
  await using database = await databases.database();
  const { destination, pass, elapse } = warehouse(database.connectionString);
  await pass({ notes: [note('n1', 1, 'first'), checkpoint('notes', 1)] }).run();
  const first = await newest(destination);
  await pass({
    notes: [note('n1', 2, 'second'), checkpoint('notes', 2)],
  }).run();
  elapse({ days: 29 });
  await pass({ notes: [note('n1', 3, 'third'), checkpoint('notes', 3)] }).run();

  assert.equal(destination.retention.toString(), 'P30D');
  assert.deepEqual(await asOf(destination, body, first), [{ body: 'first' }]);

  elapse({ days: 2 });
  await pass({
    notes: [note('n1', 4, 'fourth'), checkpoint('notes', 4)],
  }).run();

  assert.match(await expiredReading(destination, first), retentionReason);
});

test('a pass that stays open longer than the window leaves the position before it readable exactly', async () => {
  await using database = await databases.database();
  const { destination, pass, elapse } = warehouse(
    database.connectionString,
    Temporal.Duration.from({ seconds: 1 }),
  );
  await pass({ notes: [note('n1', 1, 'first'), checkpoint('notes', 1)] }).run();
  const first = await newest(destination);

  await pass({
    notes: [
      note('n1', 2, 'second'),
      checkpoint('notes', 2),
      async () => elapse({ milliseconds: 1500 }),
      note('n1', 3, 'third'),
      checkpoint('notes', 3),
    ],
  }).run();

  assert.deepEqual(await asOf(destination, body, first), [{ body: 'first' }]);
});

test('a clear expires more than the retention: the positions start at the clear, and the history keeps no row of the table', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = client(database.connectionString, clients);
  const { destination, pass } = warehouse(
    database.connectionString,
    Temporal.Duration.from({ seconds: 1 }),
  );
  await pass({ notes: [note('n1', 1, 'first'), checkpoint('notes', 1)] }).run();
  const pipeline = pass({
    notes: [note('n1', 2, 'second'), checkpoint('notes', 2)],
  });
  await pipeline.run();
  const second = await newest(destination);

  await pipeline.clear();

  assert.deepEqual(await kept(sql), []);
  assert.match(
    await expiredReading(destination, second),
    /a clear that forgot the rows of its table/,
  );
  assert.deepEqual(await destination.positions(), [await newest(destination)]);
});

test('a clear dates its load and its commit on the clock of the pipeline, to the millisecond, prunes the commits older than the window, and expires each position before its number', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = client(database.connectionString, clients);
  const { pass, clock, elapse } = warehouse(
    database.connectionString,
    Temporal.Duration.from({ seconds: 1 }),
  );
  await pass({ notes: [note('n1', 1, 'first'), checkpoint('notes', 1)] }).run();
  const pipeline = pass({
    notes: [note('n1', 2, 'second'), checkpoint('notes', 2)],
  });
  await pipeline.run();
  elapse({ milliseconds: 1500 });
  const at = new Date(clock.Date.now());

  await pipeline.clear();

  assert.deepEqual(
    [
      ...(await sql`
        SELECT c.number, c.committed_at, l.connector, l.opened_at, l.closed_at
        FROM _warehouse._elt_commits AS c
        JOIN _warehouse._elt_loads AS l ON l.id = c.load ORDER BY c.number`),
    ].map((row) => ({ ...row })),
    [
      {
        number: 2,
        committed_at: new Date(at.getTime() - 1500),
        connector: 'raw',
        opened_at: new Date(at.getTime() - 1500),
        closed_at: new Date(at.getTime() - 1500),
      },
      {
        number: 3,
        committed_at: at,
        connector: 'raw',
        opened_at: at,
        closed_at: at,
      },
    ],
  );
  assert.deepEqual(
    [
      ...(await sql`SELECT min_valid, expired_by FROM _warehouse._elt_epoch`),
    ].map((row) => ({ ...row })),
    [{ min_valid: 3, expired_by: 'clear' }],
  );
});
