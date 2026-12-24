import assert from 'node:assert/strict';
import { hash } from 'node:crypto';
import { setImmediate } from 'node:timers/promises';

import { Latch, SemaphoreSlim } from '@zukhruf/async';
import { test } from '@zukhruf/parameterized-test';
import { waitFor } from '@zukhruf/testing/async';
import { Postgres } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

import {
  Connection,
  Copy,
  DerivedDatasetError,
  IterableSource,
  type LoadedRow,
  Pipeline,
  Rule,
  type RuleResult,
  type RuleValues,
  TableRule,
  type TableRuleResult,
  UniformRule,
} from '@eltjs/elt';

import {
  ComputedDataset,
  PostgresDestination,
  PostgresSyncHistory,
} from './index.ts';
import { warehouseDatabases } from './testing/warehouse-databases.ts';

const databases = warehouseDatabases(
  new Postgres({ environment: process.env }),
);

const columns = {
  text: { type: 'text', description: 'The text made of the input.' },
} as const;

// A rule whose call on each input waits until the test releases that input,
// and records the inputs it started and the ones it made.
class Held extends UniformRule<string, typeof columns, readonly ['id']> {
  override readonly key = { name: 'id', description: 'The row.' };
  override readonly output = columns;
  override readonly batch = 1;
  override readonly concurrency: number;
  override readonly reads = ['id'] as const;
  readonly started: string[] = [];
  readonly made: string[] = [];
  readonly #releases = new Map<string, Latch>();

  constructor(concurrency: number) {
    super();
    this.concurrency = concurrency;
  }

  override read(row: LoadedRow<'id'>) {
    return typeof row.id === 'string' ? { key: row.id, input: row.id } : null;
  }

  override async madeBy() {
    return 'held-1';
  }

  override async compute(
    inputs: readonly string[],
  ): Promise<readonly RuleResult<RuleValues<typeof columns>>[]> {
    return Promise.all(
      inputs.map(async (input) => {
        this.started.push(input);
        await this.#release(input).wait();
        this.made.push(input);
        return { value: { text: `text of ${input}` } };
      }),
    );
  }

  release(input: string): void {
    this.#release(input).open();
  }

  #release(input: string): Latch {
    const latch = this.#releases.get(input) ?? new Latch();
    this.#releases.set(input, latch);
    return latch;
  }
}

// A rule whose identity of each input waits until the test opens its gate,
// and that records the inputs whose identity it started to read, how many it
// reads at once and the most it read at once. Its identity of an input in
// refused throws.
class HeldIdentity extends Rule<string, typeof columns, readonly ['id']> {
  override readonly key = { name: 'id', description: 'The row.' };
  override readonly output = columns;
  override readonly batch = 1;
  override readonly concurrency: number;
  override readonly reads = ['id'] as const;
  readonly gate = new Latch();
  readonly started: string[] = [];
  reading = 0;
  most = 0;
  readonly #refused: ReadonlySet<string>;

  constructor(concurrency: number, refused: ReadonlySet<string>) {
    super();
    this.concurrency = concurrency;
    this.#refused = refused;
  }

  override read(row: LoadedRow<'id'>) {
    return typeof row.id === 'string' ? { key: row.id, input: row.id } : null;
  }

  override async identity(input: string) {
    this.started.push(input);
    this.reading += 1;
    this.most = Math.max(this.most, this.reading);
    try {
      await this.gate.wait();
      if (this.#refused.has(input))
        throw new Error(`The identity of ${input} is refused`);
      return 'held-1';
    } finally {
      this.reading -= 1;
    }
  }

  override async fingerprint() {
    return 'held-1';
  }

  override async compute(
    inputs: readonly string[],
  ): Promise<readonly RuleResult<RuleValues<typeof columns>>[]> {
    return inputs.map((input) => ({ value: { text: `text of ${input}` } }));
  }
}

// A rule that fails every input while it handles them, and handles none once
// handles is false, as a parser that stops handling a format.
class Unhandled extends Rule<string, typeof columns, readonly ['id']> {
  override readonly key = { name: 'id', description: 'The row.' };
  override readonly output = columns;
  override readonly batch = 1;
  override readonly concurrency = 1;
  override readonly reads = ['id'] as const;
  handles = true;

  override read(row: LoadedRow<'id'>) {
    return typeof row.id === 'string' ? { key: row.id, input: row.id } : null;
  }

  override async identity() {
    return this.handles ? 'unhandled-1' : null;
  }

  override async fingerprint() {
    return String(await this.identity());
  }

  override async compute(
    inputs: readonly string[],
  ): Promise<readonly RuleResult<RuleValues<typeof columns>>[]> {
    return inputs.map((input) => ({ error: `${input} is refused` }));
  }
}

const place = {
  start: { type: 'integer', description: 'Where the piece starts.' },
} as const;

// Unhandled as a table rule, whose rows keep their parts in
// _warehouse.raw_held_parts.
class UnhandledPieces extends TableRule<
  string,
  typeof columns,
  typeof place,
  readonly ['id']
> {
  override readonly key = { name: 'id', description: 'The row.' };
  override readonly output = columns;
  override readonly place = place;
  override readonly batch = 1;
  override readonly concurrency = 1;
  override readonly reads = ['id'] as const;
  handles = true;

  override read(row: LoadedRow<'id'>) {
    return typeof row.id === 'string' ? { key: row.id, input: row.id } : null;
  }

  override async identity() {
    return this.handles ? 'unhandled-1' : null;
  }

  override async fingerprint() {
    return String(await this.identity());
  }

  override async compute(
    inputs: readonly string[],
  ): Promise<
    readonly TableRuleResult<RuleValues<typeof columns & typeof place>>[]
  > {
    return inputs.map((input) => ({ error: `${input} is refused` }));
  }
}

// A pipeline that loads one row for each id into _warehouse.raw_rows and
// makes each row's output with rule into marts.held.
function heldPipeline(
  url: string,
  ids: readonly string[],
  rule:
    | Rule<string, typeof columns, readonly string[]>
    | TableRule<string, typeof columns, typeof place, readonly string[]>,
) {
  const source = new IterableSource({
    identity: 'rows',
    streams: {
      rows: {
        description: 'The rows of the test.',
        jsonSchema: {
          type: 'object',
          description: 'A row.',
          properties: { id: { type: 'string', description: 'Row id.' } },
          required: ['id'],
        },
        primaryKey: ['id'],
        snapshot: () => ids.map((id) => ({ id })),
      },
    },
  });
  const destination = new PostgresDestination({ url });
  const target = destination.table('rows');
  return new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url }),
    connections: [
      new Connection({
        name: 'rows',
        source,
        destination,
        steps: [new Copy(source.streams.rows, target)],
      }),
    ],
    derived: [
      new ComputedDataset({
        into: destination,
        name: 'held',
        description: 'The text made of each row.',
        from: [target],
        compute: rule,
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
}

const client = (url: string, clients: AsyncDisposableStack) =>
  clients.adopt(postgres(url, { max: 1, onnotice: () => {} }), (sql) =>
    sql.end(),
  );

// Locks the status row of marts.held from a session of its own until the
// dispose, so a commit of the dataset, which lowers the pending count in that
// row, waits for it.
async function holdStatus(sql: postgres.Sql): Promise<AsyncDisposable> {
  const held = await sql.reserve();
  await held`BEGIN`;
  await held`
    SELECT 1 FROM _warehouse.derived_status
    WHERE dataset = 'marts.held' FOR UPDATE`;
  return {
    [Symbol.asyncDispose]: async () => {
      await held`ROLLBACK`;
      held.release();
    },
  };
}

// Ends once a session of the database waits for a lock, as the commit does
// while holdStatus holds the status row.
const commitWaits = (sql: postgres.Sql, signal: AbortSignal) =>
  waitFor(
    async () => {
      const [waiting] = await sql`
        SELECT count(*)::int AS n FROM pg_stat_activity
        WHERE datname = current_database() AND wait_event_type = 'Lock'`;
      assert.equal(waiting?.n, 1);
    },
    { signal },
  );

test('a call frees its place once its rows are made: with two calls at a time, a third input is computed while the rows of the first wait for their commit', async (t) => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const holder = client(url, clients);
  const ids = ['a', 'b', 'c'];
  const rule = new Held(2);
  const { signal } = t;
  const running = heldPipeline(url, ids, rule).run();
  clients.defer(async () => {
    for (const id of ids) rule.release(id);
    await running;
  });

  const started = await waitFor(
    () => {
      assert.equal(rule.started.length, 2);
      return [...rule.started];
    },
    { signal },
  );
  const [first] = started;
  if (first === undefined) throw new Error('no row started');
  {
    await using _held = await holdStatus(holder);
    rule.release(first);
    await commitWaits(sql, signal);
    await waitFor(() => assert.equal(rule.started.length, 3), { signal });
    const [pending] = await sql`
      SELECT count(*)::int AS n FROM _warehouse.raw_held WHERE id = ${first}`;
    assert.equal(pending?.n, 0, `the rows of ${first} committed`);
  }
  for (const id of ids) rule.release(id);
  await running;

  assert.deepEqual(
    [...(await sql`SELECT id, status FROM marts.held ORDER BY id`)],
    ids.map((id) => ({ id, status: 'computed' })),
  );
});

test('the rows of the calls that end while a commit runs commit together in the next commit, each with its input hash and rule', async (t) => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const holder = client(url, clients);
  const ids = ['a', 'b', 'c'];
  const rule = new Held(3);
  const { signal } = t;
  const running = heldPipeline(url, ids, rule).run();
  clients.defer(async () => {
    for (const id of ids) rule.release(id);
    await running;
  });

  await waitFor(() => assert.equal(rule.started.length, 3), { signal });
  const [first, ...others] = rule.started;
  if (first === undefined) throw new Error('no row started');
  {
    await using _held = await holdStatus(holder);
    rule.release(first);
    await commitWaits(sql, signal);
    for (const id of others) rule.release(id);
    await waitFor(() => assert.equal(rule.made.length, 3), { signal });
    // The calls hand their rows in the steps after their compute ends.
    await setImmediate();
  }
  await running;

  const rows = await sql<
    {
      id: string;
      input_hash: string;
      rule: string;
      status: string;
      text: string;
      committed_in: string;
    }[]
  >`
    SELECT id, input_hash, rule, status, text, committed_in::text
    FROM _warehouse.raw_held ORDER BY id`;
  const commits = Map.groupBy(rows, (row) => row.committed_in);
  assert.deepEqual(
    {
      commits: [...commits.values()]
        .map((group) => group.map(({ id }) => id))
        .sort((one, other) => one.length - other.length),
      rows: rows.map(({ committed_in: _, ...row }) => row),
    },
    {
      commits: [[first], others.toSorted()],
      rows: ids.map((id) => ({
        id,
        input_hash: hash('sha256', JSON.stringify(id)),
        rule: 'held-1',
        status: 'computed',
        text: `text of ${id}`,
      })),
    },
  );
});

// The commit fails once every call has ended, so only the drain of the
// writer meets the failure; or while calls still run, so the hand of a call
// meets it. With one call at a time, the inputs in flight when the commit
// fails are the one it commits, one whose rows wait for the next commit and
// one whose rows wait for room beside them.
void test.each(
  [
    { when: 'once every call has ended', inputs: 1, inFlight: 1 },
    { when: 'while calls still run', inputs: 20, inFlight: 3 },
  ],
  ({ when, inputs, inFlight }) =>
    test(`a commit that fails ${when}, here on a check the table refuses every row by, fails the refresh with the error of Postgres, and the refresh computes no input but the ${inFlight} in flight`, async (t) => {
      await using database = await databases.database();
      await using clients = new AsyncDisposableStack();
      const url = database.connectionString;
      const sql = client(url, clients);
      const ids = Array.from({ length: inputs }, (_, index) => `r${index}`);
      const rule = new Held(1);
      const { signal } = t;
      const failing = heldPipeline(url, ids, rule)
        .run()
        .then(
          () => assert.fail('the dataset reported no failure'),
          (error: unknown) => error,
        );
      clients.defer(async () => {
        for (const id of ids) rule.release(id);
        await failing;
      });

      await waitFor(() => assert.equal(rule.started.length, 1), { signal });
      await sql`
        ALTER TABLE _warehouse.raw_held
        ADD CONSTRAINT refused CHECK (false) NOT VALID`;
      for (const id of ids) rule.release(id);
      const failed = await failing;

      assert.ok(failed instanceof DerivedDatasetError, String(failed));
      assert.ok(
        failed.cause instanceof postgres.PostgresError,
        String(failed.cause),
      );
      assert.deepEqual(
        {
          code: failed.cause.code,
          constraint: failed.cause.constraint_name,
          state: (
            await sql<
              { state: string }[]
            >`SELECT state FROM marts.derived_status WHERE dataset = 'marts.held'`
          ).map(({ state }) => state),
          stored: (
            await sql<
              { n: number }[]
            >`SELECT count(*)::int AS n FROM _warehouse.raw_held`
          ).map(({ n }) => n),
          computedInFlightOnly: new Set(rule.started).size <= inFlight,
        },
        {
          code: '23514',
          constraint: 'refused',
          state: ['failed'],
          stored: [0],
          computedInFlightOnly: true,
        },
      );
    }),
);

test('a refresh reads the rule identities of its inputs side by side, at most rule.concurrency at once, and makes the row of every input', async (t) => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const ids = Array.from({ length: 8 }, (_, index) => `r${index}`);
  const rule = new HeldIdentity(3, new Set());
  const { signal } = t;
  const running = heldPipeline(url, ids, rule).run();
  clients.defer(async () => {
    rule.gate.open();
    await running;
  });

  // A read beyond the limit would start in the steps after the reads before
  // it, so before the check that sees them.
  await waitFor(
    () => assert.ok(rule.reading >= 3, `${rule.reading} reads at once`),
    { signal },
  );
  const most = rule.most;
  rule.gate.open();
  await running;

  assert.deepEqual(
    {
      most,
      rows: [
        ...(await sql`SELECT id, status, text FROM marts.held ORDER BY id`),
      ],
    },
    {
      most: 3,
      rows: ids.map((id) => ({
        id,
        status: 'computed',
        text: `text of ${id}`,
      })),
    },
  );
});

test('a stop while identity reads wait starts no other identity read, and the refresh ends before it prepares its outputs', async (t) => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const ids = Array.from({ length: 6 }, (_, index) => `r${index}`);
  const rule = new HeldIdentity(2, new Set());
  const { signal } = t;
  const stop = new AbortController();
  const running = heldPipeline(url, ids, rule).run({ signal: stop.signal });
  clients.defer(async () => {
    rule.gate.open();
    await running;
  });

  await waitFor(() => assert.equal(rule.started.length, 2), { signal });
  stop.abort();
  rule.gate.open();
  await running;

  assert.deepEqual(
    {
      started: rule.started.length,
      status: [
        ...(await sql`SELECT state FROM marts.derived_status WHERE dataset = 'marts.held'`),
      ],
      table: (
        await sql<
          { name: string | null }[]
        >`SELECT to_regclass('_warehouse.raw_held') AS name`
      ).map(({ name }) => name),
    },
    { started: 2, status: [], table: [null] },
  );
});

test('an identity read that throws fails the refresh with its error', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const ids = Array.from({ length: 6 }, (_, index) => `r${index}`);
  const rule = new HeldIdentity(3, new Set(['r4']));
  rule.gate.open();

  const failed = await heldPipeline(url, ids, rule)
    .run()
    .then(
      () => assert.fail('the dataset reported no failure'),
      (error: unknown) => error,
    );

  assert.ok(failed instanceof DerivedDatasetError, String(failed));
  assert.deepEqual(
    {
      cause: Error.isError(failed.cause) ? failed.cause.message : failed.cause,
      state: (
        await sql<
          { state: string }[]
        >`SELECT state FROM marts.derived_status WHERE dataset = 'marts.held'`
      ).map(({ state }) => state),
    },
    { cause: 'The identity of r4 is refused', state: ['failed'] },
  );
});

test('the rows of the inputs that the rule stops handling commit in one commit, each stored empty as unsupported with its input hash as the write of one row stored it, and the view as of before reads the failed rows they replaced', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const ids = Array.from(
    { length: 30 },
    (_, index) => `r${String(index).padStart(2, '0')}`,
  );
  const rule = new Unhandled();
  const pipeline = heldPipeline(url, ids, rule);
  await pipeline.run();
  const marts = new PostgresDestination({ url });
  const positions = await marts.positions();
  if ('expired' in positions) assert.fail(positions.expired);
  const before = positions.at(-1);
  rule.handles = false;

  await pipeline.run();

  const rows = await sql<
    {
      id: string;
      input_hash: string;
      rule: string;
      status: string;
      error: string | null;
      text: string | null;
      version: string;
      committed_in: string;
    }[]
  >`
    SELECT id, input_hash, rule, status, error, text,
      _elt_row_hash AS version, committed_in::text
    FROM _warehouse.raw_held ORDER BY id`;
  const then = await marts.reading(before);
  if ('expired' in then) assert.fail(then.expired);
  await using _then = then;
  assert.deepEqual(
    {
      commits: new Set(rows.map(({ committed_in }) => committed_in)).size,
      rows: rows.map(({ committed_in: _, version: __, ...row }) => row),
      // The row hash that the write of one unsupported row stored for r00.
      version: rows[0]?.version,
      then: [
        ...(await then.sql`SELECT id, status, rule, error FROM marts.held ORDER BY id`),
      ],
    },
    {
      commits: 1,
      rows: ids.map((id) => ({
        id,
        input_hash: hash('sha256', JSON.stringify(id)),
        rule: 'unsupported',
        status: 'empty',
        error: null,
        text: null,
      })),
      version:
        '88e5f9d59a6ecb2d32517c8c44773097daa56d167e59d3da01fde7505948e8bf',
      then: ids.map((id) => ({
        id,
        status: 'failed',
        rule: 'unhandled-1',
        error: `${id} is refused`,
      })),
    },
  );
});

test('the rows of the inputs that a table rule stops handling commit in one commit, each stored empty as unsupported as the write of one row stored it, with no parts', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const ids = Array.from(
    { length: 30 },
    (_, index) => `r${String(index).padStart(2, '0')}`,
  );
  const rule = new UnhandledPieces();
  const pipeline = heldPipeline(url, ids, rule);
  await pipeline.run();
  rule.handles = false;

  await pipeline.run();

  const rows = await sql<
    {
      id: string;
      input_hash: string;
      rule: string;
      status: string;
      error: string | null;
      version: string;
      committed_in: string;
    }[]
  >`
    SELECT id, input_hash, rule, status, error,
      _elt_row_hash AS version, committed_in::text
    FROM _warehouse.raw_held ORDER BY id`;
  assert.deepEqual(
    {
      commits: new Set(rows.map(({ committed_in }) => committed_in)).size,
      rows: rows.map(({ committed_in: _, version: __, ...row }) => row),
      // The row hash that the write of one unsupported row stored for r00.
      version: rows[0]?.version,
      parts: (
        await sql<
          { n: number }[]
        >`SELECT count(*)::int AS n FROM _warehouse.raw_held_parts`
      ).map(({ n }) => n),
    },
    {
      commits: 1,
      rows: ids.map((id) => ({
        id,
        input_hash: hash('sha256', JSON.stringify(id)),
        rule: 'unsupported',
        status: 'empty',
        error: null,
      })),
      version:
        '88e5f9d59a6ecb2d32517c8c44773097daa56d167e59d3da01fde7505948e8bf',
      parts: [0],
    },
  );
});
