import assert from 'node:assert/strict';
import { type Socket, connect } from 'node:net';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import { Server, TcpEndpoint } from '@zukhruf/net';
import { Postgres } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  IterableSource,
  type LoadedRow,
  Pipeline,
  PipelineError,
  type RuleResult,
  type RuleValues,
  Source,
  type SourceMessage,
  Stream,
  UniformRule,
  type Upstream,
} from '@eltjs/elt';

import {
  ComputedDataset,
  PostgresDestination,
  PostgresSyncHistory,
  View,
} from './index.ts';
import { warehouseDatabases } from './testing/warehouse-databases.ts';

const databases = warehouseDatabases(
  new Postgres({ environment: process.env }),
);

// What the client of one connection sent, message by message: a Parse, Bind
// or Describe of a statement with the statement's text, a simple Query with
// its text, a Flush, or another message, each with the flight that sent it.
type Sent = { readonly flight: number } & (
  | { readonly type: 'P' | 'B' | 'D' | 'Q'; readonly text: string }
  | { readonly type: 'H' | 'other' }
);

// A TCP proxy between the destination and the test server that reads what
// each client connection sends, in the frontend protocol of Postgres.
class Wire implements AsyncDisposable {
  readonly url: string;
  readonly #connections: readonly Sent[][];
  readonly #serving: AsyncDisposable;

  private constructor(
    url: string,
    connections: readonly Sent[][],
    serving: AsyncDisposable,
  ) {
    this.url = url;
    this.#connections = connections;
    this.#serving = serving;
  }

  static async before(connectionString: string): Promise<Wire> {
    const server = new URL(connectionString);
    const connections: Sent[][] = [];
    const serving = await new Server((client) => {
      const sent: Sent[] = [];
      connections.push(sent);
      const upstream = connect(Number(server.port), server.hostname);
      relay(client, upstream, sent);
    }).serve(new TcpEndpoint());
    const proxied = new URL(connectionString);
    proxied.hostname = serving.address.address;
    proxied.port = String(serving.address.port);
    return new Wire(proxied.href, connections, serving);
  }

  // The texts of the statements whose Describe the client waited for, on
  // each connection, in order: postgres.js sends Parse, Describe and Flush
  // for a statement whose parameter types it does not know, and its Bind
  // only once the server answered; a statement whose types it knows goes
  // out as Parse, Describe, Bind, Execute and Sync at once, and a statement
  // that the session prepared before as Bind, Execute and Sync.
  waits(): string[][] {
    return this.#connections.map((sent) =>
      sent.flatMap((message, index) =>
        message.type === 'D' && sent[index + 1]?.type === 'H'
          ? [message.text]
          : [],
      ),
    );
  }

  // Each transaction of each connection, from its BEGIN to its COMMIT: the
  // texts it ran, by Bind or by simple Query, and how many flights it took,
  // each one a wait for the server.
  transactions(): { readonly texts: string[]; readonly flights: number }[] {
    return this.#connections.flatMap((sent) => {
      const ran = sent.flatMap((message) =>
        message.type === 'B' || message.type === 'Q' ? [message] : [],
      );
      return ran.flatMap((begin, index) => {
        if (begin.text !== 'BEGIN') return [];
        const rest = ran.slice(index + 1);
        const end = rest.findIndex(({ text }) =>
          ['BEGIN', 'COMMIT', 'ROLLBACK'].includes(text),
        );
        const commit = rest[end];
        if (commit?.text !== 'COMMIT') return [];
        return [
          {
            texts: rest.slice(0, end).map(({ text }) => text),
            flights: commit.flight - begin.flight + 1,
          },
        ];
      });
    });
  }

  // The texts of the statements each connection ran, once per run.
  runs(): string[][] {
    return this.#connections.map((sent) =>
      sent.flatMap((message) => (message.type === 'B' ? [message.text] : [])),
    );
  }

  // The texts of all that each connection ran, with each simple Query.
  statements(): string[][] {
    return this.#connections.map((sent) =>
      sent.flatMap((message) =>
        message.type === 'B' || message.type === 'Q' ? [message.text] : [],
      ),
    );
  }

  // The texts of all that each connection ran, by the flight that sent them.
  flights(): string[][][] {
    return this.#connections.map((sent) =>
      Map.groupBy(
        sent.flatMap((message) =>
          message.type === 'B' || message.type === 'Q' ? [message] : [],
        ),
        ({ flight }) => flight,
      )
        .values()
        .map((messages) => messages.map(({ text }) => text))
        .toArray(),
    );
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.#serving[Symbol.asyncDispose]();
  }
}

// Sends each byte as it comes, both ways, and reads the client's messages
// into sent. The first message of a client has no type byte: a startup, or
// a request for TLS that comes before it, which the server answers with one
// byte.
// A flight is what the client sends from a moment the server has answered
// all it was sent until the next such moment: a Sync or a simple Query is
// answered by a ReadyForQuery, and a Flush, once each of those before it is
// answered, by the reply that ends what it flushed: the RowDescription or
// NoData of a Describe, the suspension or end of a cursor's Execute, or an
// error. Each flight after the first waited for the server.
function relay(client: Socket, upstream: Socket, sent: Sent[]): void {
  const statements = new Map<string, string>();
  const parsed = (name: string) =>
    statements.get(name) ?? assert.fail(`statement ${name} was never parsed`);
  let started = false;
  let pending: Buffer = Buffer.alloc(0);
  let flight = 0;
  let answered = true;
  // The startup is answered by a ReadyForQuery too.
  let syncs = 1;
  let readies = 0;
  let describing = false;
  let tlsAnswer = false;
  let replies: Buffer = Buffer.alloc(0);
  const cString = (body: Buffer, from: number) => {
    const end = body.indexOf(0, from);
    return { value: body.toString('utf8', from, end), next: end + 1 };
  };
  const flown = () => {
    if (answered) {
      flight += 1;
      answered = false;
    }
    return flight;
  };
  client.on('data', (data: Buffer) => {
    upstream.write(data);
    pending = Buffer.concat([pending, data]);
    for (;;) {
      if (!started) {
        if (pending.length < 8) return;
        const length = pending.readInt32BE(0);
        if (pending.length < length) return;
        started = pending.readInt32BE(4) === 196608;
        tlsAnswer = !started;
        flown();
        pending = pending.subarray(length);
        continue;
      }
      if (pending.length < 5) return;
      const length = pending.readInt32BE(1);
      if (pending.length < 1 + length) return;
      const type = pending.toString('latin1', 0, 1);
      const body = pending.subarray(5, 1 + length);
      pending = pending.subarray(1 + length);
      const at = flown();
      if (type === 'S' || type === 'Q') syncs += 1;
      if (type === 'H') describing = true;
      if (type === 'P') {
        const name = cString(body, 0);
        const text = cString(body, name.next).value;
        statements.set(name.value, text);
        sent.push({ flight: at, type, text });
      } else if (type === 'B') {
        const portal = cString(body, 0);
        const name = cString(body, portal.next).value;
        sent.push({ flight: at, type, text: parsed(name) });
      } else if (type === 'Q')
        sent.push({ flight: at, type, text: cString(body, 0).value });
      else if (type === 'D' && body.toString('latin1', 0, 1) === 'S')
        sent.push({ flight: at, type, text: parsed(cString(body, 1).value) });
      else sent.push({ flight: at, type: type === 'H' ? 'H' : 'other' });
    }
  });
  upstream.on('data', (data: Buffer) => {
    replies = Buffer.concat([replies, data]);
    if (tlsAnswer && replies.length > 0) {
      tlsAnswer = false;
      replies = replies.subarray(1);
    }
    for (;;) {
      if (replies.length < 5) break;
      const length = replies.readInt32BE(1);
      if (replies.length < 1 + length) break;
      const type = replies.toString('latin1', 0, 1);
      replies = replies.subarray(1 + length);
      if (type === 'Z') readies += 1;
      if (['T', 'n', 's', 'C', 'E'].includes(type) && readies === syncs)
        describing = false;
      if (readies === syncs && !describing) answered = true;
    }
    client.write(data);
  });
  const close = () => {
    client.destroy();
    upstream.destroy();
  };
  for (const socket of [client, upstream]) {
    socket.on('close', close);
    socket.on('error', close);
  }
}

// Notes keyed by id, read incrementally.
const notes = new Stream({
  name: 'notes',
  jsonSchema: {
    type: 'object',
    description: 'A note.',
    properties: { id: { type: 'string', description: 'Note id.' } },
    required: ['id'],
  },
  primaryKey: ['id'],
  supportedSyncModes: ['incremental'],
  sourceDefinedCursor: true,
});

// Reads its ids in order, each note followed by a STATE that counts the
// notes read, so each note commits with a checkpoint of its own.
class Notes extends Source {
  readonly identity = 'notes';
  protected readonly catalog = new Catalog([notes]);
  readonly #ids: readonly string[];

  constructor(ids: readonly string[]) {
    super();
    this.#ids = ids;
  }

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }

  // No test watches: each runs the pipeline itself.
  override changeSignals() {
    return [];
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  protected override async *extract(
    _configuration: CopyConfiguration,
  ): AsyncGenerator<SourceMessage> {
    for (const [index, id] of this.#ids.entries()) {
      yield { stream: 'notes', data: { id } };
      yield { type: 'STATE', stream: 'notes', state: { read: index + 1 } };
    }
  }
}

// A run of one incremental copy of the notes, whose destination connects
// through the wire; the sync history connects to the server directly.
async function loadThrough(
  wire: Wire,
  direct: string,
  ids: string[],
  derived: readonly View[] = [],
) {
  const destination = new PostgresDestination({ url: wire.url });
  await new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: direct }),
    connections: [
      new Connection({
        name: 'notes',
        source: new Notes(ids),
        destination,
        steps: [
          new Copy(notes, destination.table('notes'), {
            id: 'notes',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          }),
        ],
      }),
    ],
    derived,
    admission: new SemaphoreSlim(1),
  }).run();
}

const checkpointStatement = (text: string) =>
  text.includes('zukhruf_checkpoint');

test('a checkpoint commit on a warm session waits for no Describe: each statement of the checkpoint store waits for one only at its first run on a connection', async () => {
  await using database = await databases.database();
  await using wire = await Wire.before(database.connectionString);

  await loadThrough(wire, database.connectionString, ['a', 'b', 'c']);

  const fences = wire
    .runs()
    .map(
      (runs) =>
        runs.filter(
          (text) => checkpointStatement(text) && /FOR UPDATE/.test(text),
        ).length,
    );
  assert.ok(
    fences.some((count) => count >= 2),
    `a connection fenced the checkpoint ${Math.max(...fences)} times`,
  );
  assert.deepEqual(
    wire
      .waits()
      .flatMap((texts) =>
        texts.filter(
          (text, index) =>
            checkpointStatement(text) && texts.indexOf(text) !== index,
        ),
      ),
    [],
  );
});

test("a stream's commit with its checkpoint, on a warm session, waits four times: for the fence, for the numbering, for the merge with the checkpoint's writes, and for the COMMIT", async () => {
  await using database = await databases.database();
  await using wire = await Wire.before(database.connectionString);

  await loadThrough(wire, database.connectionString, ['a', 'b', 'c', 'd']);

  const commits = wire
    .transactions()
    .filter(({ texts }) =>
      texts.some(
        (text) => checkpointStatement(text) && /FOR UPDATE/.test(text),
      ),
    );
  assert.equal(commits.length, 4);
  assert.deepEqual(
    commits.slice(1).map(({ flights }) => flights),
    [4, 4, 4],
  );
});

test("a merge statement that fails in the flight of the checkpoint's writes fails the copy with its own error, not with the abort of the checkpoint's statements after it", async () => {
  await using database = await databases.database();
  await using wire = await Wire.before(database.connectionString);
  await loadThrough(wire, database.connectionString, ['a']);
  await using sql = postgres(database.connectionString, {
    max: 1,
    onnotice: () => {},
  });
  await sql.unsafe(
    `ALTER TABLE _warehouse.raw_notes ADD CONSTRAINT "no_b" CHECK ("id" <> 'b')`,
  );

  await assert.rejects(
    loadThrough(wire, database.connectionString, ['a', 'b']),
    (error) => {
      assert.ok(error instanceof PipelineError, String(error));
      assert.deepEqual(
        error.errors.map((failure: unknown) =>
          failure instanceof postgres.PostgresError ? failure.code : failure,
        ),
        ['23514'],
      );
      return true;
    },
  );
});

test("staging a stream's rows waits for no Describe, on its first batch too", async () => {
  await using database = await databases.database();
  await using wire = await Wire.before(database.connectionString);

  await loadThrough(wire, database.connectionString, ['a', 'b', 'c']);

  const stageInsert = (text: string) =>
    text.startsWith('INSERT INTO "_elt_stage_');
  assert.ok(
    wire.runs().some((runs) => runs.some(stageInsert)),
    'no connection staged a row',
  );
  assert.deepEqual(
    wire.waits().flatMap((texts) => texts.filter(stageInsert)),
    [],
  );
});

const lengths = {
  text: { type: 'text', description: 'The id, written out.' },
  size: { type: 'integer', description: 'How long the id is.' },
} as const;

// A rule that makes the values of every input in one call, so a refresh
// commits all its rows in one group.
class Lengths extends UniformRule<string, typeof lengths, readonly ['id']> {
  override readonly key = { name: 'id', description: 'The row.' };
  override readonly output = lengths;
  override readonly batch = 100;
  override readonly concurrency = 1;
  override readonly reads = ['id'] as const;

  override read(row: LoadedRow<'id'>) {
    return typeof row.id === 'string' ? { key: row.id, input: row.id } : null;
  }

  override async madeBy() {
    return 'lengths-1';
  }

  override async compute(
    inputs: readonly string[],
  ): Promise<readonly RuleResult<RuleValues<typeof lengths>>[]> {
    return inputs.map((input) => ({
      value: { text: `row ${input}`, size: input.length },
    }));
  }
}

// How many statements a first refresh of rows with the given ids runs on
// _warehouse.raw_lengths, through the wire.
async function lengthsStatements(ids: readonly string[]): Promise<number> {
  await using database = await databases.database();
  await using wire = await Wire.before(database.connectionString);
  await lengthsRun(wire, database.connectionString, ids);
  return wire
    .runs()
    .flat()
    .filter((text) => text.includes('raw_lengths')).length;
}

// One run of the dataset lengths over rows with the given ids, through the wire.
async function lengthsRun(
  wire: Wire,
  url: string,
  ids: readonly string[],
): Promise<void> {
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
  const destination = new PostgresDestination({ url: wire.url });
  const target = destination.table('rows');
  await new Pipeline({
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
        name: 'lengths',
        description: 'The length of each row.',
        from: [target],
        compute: new Lengths(),
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();
}

// The statement that no other of a run without a view shares.
const datasetLock = 'pg_advisory_xact_lock(hashtextextended($1, 0))';

test('a refresh whose group commit writes 40 computed rows runs as many statements on the output table as one that writes one row', async () => {
  const one = await lengthsStatements(['r00']);
  const forty = await lengthsStatements(
    Array.from(
      { length: 40 },
      (_, index) => `r${String(index).padStart(2, '0')}`,
    ),
  );

  assert.deepEqual({ forty }, { forty: one });
});

test('a refresh of a computed dataset in which nothing changed asks for its claim where it opens its load and where it writes its status, and waits for neither alone', async () => {
  await using database = await databases.database();
  await using wire = await Wire.before(database.connectionString);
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
        snapshot: () => [{ id: 'a' }],
      },
    },
  });
  const destination = new PostgresDestination({ url: wire.url });
  const target = destination.table('rows');
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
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
        name: 'lengths',
        description: 'The length of each row.',
        from: [target],
        compute: new Lengths(),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  await pipeline.run();
  const before = wire.flights().length;

  await pipeline.run();

  const refreshes = wire
    .flights()
    .slice(before)
    .filter((flights) =>
      flights.flat().some((text) => /_elt_loads.*dataset/.test(text)),
    );
  // The relation that each statement reads or writes first, of each flight that
  // asks for the claim.
  const asking = refreshes.map((flights) =>
    flights
      .filter((texts) => texts.some((text) => text.includes('FOR SHARE')))
      .map((texts) =>
        texts.map((text) => /(?:FROM|INTO) (\S+)/.exec(text)?.[1]),
      ),
  );
  const asked = [
    ['"_warehouse"."derived_lineage"', '_warehouse."_elt_epoch"'],
    ['_warehouse.derived_status'],
  ];
  assert.deepEqual(asking, [asked, asked]);
});

test('a refresh that prepares its outputs takes the lock of its dataset one time, once it has the answer for its claim, and one in which nothing changed takes no such lock', async () => {
  await using database = await databases.database();
  await using wire = await Wire.before(database.connectionString);
  const run = () => lengthsRun(wire, database.connectionString, ['a']);
  // The flights that take the lock, each statement by its first words.
  const locking = () =>
    wire
      .flights()
      .flat()
      .filter((texts) => texts.some((text) => text.includes(datasetLock)))
      .map((texts) => texts.map((text) => text.split(' ', 2).join(' ')));

  await run();
  const making = locking();
  await run();

  assert.deepEqual(making, [
    ['SELECT pg_advisory_xact_lock(hashtextextended($1,'],
  ]);
  assert.deepEqual(locking(), making);
});

// A rule over the ref of each row, which reads no other column.
class RefLengths extends UniformRule<string, typeof lengths, readonly ['ref']> {
  override readonly key = { name: 'ref', description: 'The ref.' };
  override readonly output = lengths;
  override readonly batch = 100;
  override readonly concurrency = 1;
  override readonly reads = ['ref'] as const;

  override read(row: LoadedRow<'ref'>) {
    return typeof row.ref === 'string'
      ? { key: row.ref, input: row.ref }
      : null;
  }

  override async madeBy() {
    return 'ref-lengths-1';
  }

  override async compute(
    inputs: readonly string[],
  ): Promise<readonly RuleResult<RuleValues<typeof lengths>>[]> {
    return inputs.map((input) => ({
      value: { text: input, size: input.length },
    }));
  }
}

test('a dataset more in a run in which nothing changed costs three sessions, one for each of its two refreshes and one for its question, and one statement for each refresh in a session that the lineage of the datasets shares', async () => {
  await using database = await databases.database();
  await using wire = await Wire.before(database.connectionString);
  const into = new PostgresDestination({ url: wire.url });
  const views = ['one', 'two', 'three', 'four'].map(
    (name) =>
      new View({
        into,
        name,
        description: 'Some notes.',
        columns: { id: 'Note id.' },
        sql: 'SELECT id FROM marts.notes',
      }),
  );
  const run = async (derived: readonly View[]) => {
    const before = wire.statements().length;
    await loadThrough(wire, database.connectionString, ['a'], derived);
    const sessions = wire.statements().slice(before);
    // A question of a view reads the lineage once too, in a session of its own.
    const lineage = sessions.flatMap((texts) => {
      const reads = texts.filter((text) => text.includes('FULL JOIN')).length;
      return reads > 1 ? [{ reads, beside: texts.length - reads }] : [];
    });
    return {
      others: sessions.length - lineage.length,
      reads: lineage.reduce((sum, { reads }) => sum + reads, 0),
      beside: [...new Set(lineage.map(({ beside }) => beside))],
    };
  };
  await run(views);

  const two = await run(views.slice(0, 2));
  const four = await run(views);

  assert.equal(two.reads, 2 * 2);
  assert.deepEqual(four, {
    others: two.others + 2 * 3,
    reads: 2 * 4,
    beside: two.beside,
  });
});

test('a refresh selects only the columns that the rule reads from each input, and none from an input that has none of them', async () => {
  await using database = await databases.database();
  await using wire = await Wire.before(database.connectionString);
  const source = new IterableSource({
    identity: 'items',
    streams: {
      items: {
        description: 'The items of the test.',
        jsonSchema: {
          type: 'object',
          description: 'An item.',
          properties: {
            id: { type: 'string', description: 'Item id.' },
            ref: { type: 'string', description: 'The ref.' },
            extra: { type: 'string', description: 'A column no rule reads.' },
          },
          required: ['id', 'ref', 'extra'],
        },
        primaryKey: ['id'],
        snapshot: () => [{ id: '1', ref: 'a', extra: 'x' }],
      },
      notes: {
        description: 'The notes of the test.',
        jsonSchema: {
          type: 'object',
          description: 'A note.',
          properties: { id: { type: 'string', description: 'Note id.' } },
          required: ['id'],
        },
        primaryKey: ['id'],
        snapshot: () => [{ id: 'n1' }],
      },
    },
  });
  const destination = new PostgresDestination({ url: wire.url });
  const items = destination.table('items');
  const notes = destination.table('notes');

  await new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'items',
        source,
        destination,
        steps: [
          new Copy(source.streams.items, items),
          new Copy(source.streams.notes, notes),
        ],
      }),
    ],
    derived: [
      new ComputedDataset({
        into: destination,
        name: 'ref_lengths',
        description: 'The length of each ref.',
        from: [items, notes],
        compute: new RefLengths(),
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();

  assert.deepEqual(
    [
      ...new Set(
        wire
          .runs()
          .flat()
          .filter((text) =>
            /^SELECT .*FROM "marts"\."(?:items|notes)"$/.test(text),
          ),
      ),
    ],
    ['SELECT "ref" FROM "marts"."items"', 'SELECT  FROM "marts"."notes"'],
  );
});
