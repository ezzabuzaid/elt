import assert from 'node:assert/strict';

import { test } from '@testrig/parameterized';
import { SqlServer } from '@testrig/sqlserver';
import { SemaphoreSlim } from '@zukhruf/async';
import { SqlServerError } from '@zukhruf/sql/sqlserver';

import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  type DestinationSyncMode,
  type FieldSchema,
  Pipeline,
  PipelineError,
  Source,
  StoredRowsRefusedError,
  Stream,
  type Upstream,
} from '@eltjs/elt';
import { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import {
  SqlServerDestination,
  type SqlServerLogin,
  SqlServerSyncHistory,
  warehouse,
} from './index.ts';
import { holding } from './testing/holding.ts';
import { passwordLogin } from './testing/password-login.ts';

const sqlServer = new SqlServer({
  environment: process.env,
});

const emulation = await SqlServer.emulation({ environment: process.env });

// A database of its own for one test, which keeps row versions for readers.
async function scratch() {
  const database = await sqlServer.database();
  const login = passwordLogin(database.config);
  const admin = new SqlServerDatabase(login).dataSource();
  await admin.query(
    `ALTER DATABASE [${database.database}] SET ALLOW_SNAPSHOT_ISOLATION ON; ALTER DATABASE [${database.database}] SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE`,
    {},
  );
  // The warehouse, which a host applies before the first load.
  {
    await using host = new SqlServerDatabase(login).dataSource();
    await warehouse.apply(host, { rows: 'keep' });
  }
  return {
    login,
    admin,
    handle: database,
    async [Symbol.asyncDispose]() {
      await admin[Symbol.asyncDispose]();
      await database[Symbol.asyncDispose]();
    },
  };
}

// Measures keyed by id, with the fields that a run declares, which a listed
// run declares lists every row.
function measures(properties: Record<string, FieldSchema>, listed: boolean) {
  const fields: Record<string, FieldSchema> = {
    id: { type: 'string' },
    ...properties,
  };
  return new Stream({
    name: 'measures',
    jsonSchema: {
      type: 'object',
      description: 'Measures.',
      properties: Object.fromEntries(
        Object.entries(fields).map(([name, schema]) => [
          name,
          { ...schema, description: `The ${name} of the measure.` },
        ]),
      ),
      required: ['id'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
    ...(listed && { emitsDeletes: true, listsEveryRow: true }),
  });
}

// Reads the records of a run, then a checkpoint of its run number, and keeps
// each state that the engine gave it.
class Measured extends Source {
  readonly identity = 'measured';
  protected readonly catalog: Catalog;
  readonly #records: readonly object[];
  readonly #run: number;
  readonly #states: unknown[];

  constructor(
    stream: Stream,
    records: readonly object[],
    run: number,
    states: unknown[],
  ) {
    super();
    this.catalog = new Catalog([stream]);
    this.#records = records;
    this.#run = run;
    this.#states = states;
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
    configuration: CopyConfiguration,
    state: unknown,
  ) {
    this.#states.push(state);
    const stream = configuration.stream.name;
    for (const data of this.#records) yield { stream, data };
    yield { type: 'STATE' as const, stream, state: { run: this.#run } };
  }
}

type Run = {
  properties: Record<string, FieldSchema>;
  records: readonly object[];
  number: number;
  states?: unknown[];
  mode?: DestinationSyncMode;
  listed: boolean;
};

// One run of the measures copy, with the fields that the run declares.
const run = (login: SqlServerLogin, declared: Run) =>
  pipeline(login, declared).run();

function pipeline(
  login: SqlServerLogin,
  {
    properties,
    records,
    number,
    states = [],
    mode = 'append_dedup',
    listed,
  }: Run,
) {
  const stream = measures(properties, listed);
  const destination = new SqlServerDestination({ login });
  // An append of a stream that emits deletions reads it in full.
  const full =
    mode === 'overwrite' || mode === 'overwrite_dedup' || mode === 'append';
  return new Pipeline({
    clock: globalThis,
    history: new SqlServerSyncHistory({ login }),
    connections: [
      new Connection({
        name: 'raw',
        source: new Measured(stream, records, number, states),
        destination,
        steps: [
          new Copy(stream, destination.table('measures'), {
            id: 'measures',
            syncMode: full ? 'full_refresh' : 'incremental',
            destinationSyncMode: mode,
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
}

async function positionsOf(login: SqlServerLogin) {
  const positions = await new SqlServerDestination({ login }).positions();
  if ('expired' in positions) assert.fail(positions.expired);
  return positions;
}

async function newest(login: SqlServerLogin) {
  return String((await positionsOf(login)).at(-1));
}

// The rows that a session reads of a relation as of a position.
async function asOf(login: SqlServerLogin, position: string, query: string) {
  await using reader = new SqlServerDatabase(login).dataSource();
  // A session context value is a sql_variant, which holds no nvarchar(max).
  await reader.query(
    `DECLARE @position bigint = CAST(@number AS bigint); EXEC sp_set_session_context @key = N'elt.position', @value = @position, @read_only = 1`,
    { number: String(position.split(':')[1]) },
  );
  return await reader.query(query, {});
}

// The type of a column of the raw table, as sys.columns names it.
async function typeOf(
  connection: Awaited<ReturnType<typeof scratch>>['admin'],
  column: string,
) {
  const [row] = await connection.query(
    `SELECT TYPE_NAME(user_type_id) AS [type] FROM sys.columns WHERE object_id = OBJECT_ID(N'_warehouse.raw_measures') AND name = @column`,
    { column },
  );
  return row?.type;
}

// The message of the first error of a failed run.
async function failure(running: Promise<unknown>): Promise<string> {
  const error = await running.then(
    () => assert.fail('the run fails'),
    (error: unknown) => error,
  );
  assert.ok(error instanceof PipelineError, 'the run fails');
  return String(error.errors[0]);
}

test(
  'a number field that becomes an integer fails its copy, naming the column, while a stored value has a fraction, and the row and checkpoint stay as they were',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const states: unknown[] = [];
    await run(database.login, {
      properties: { amount: { type: 'number' } },
      records: [{ id: 'a', amount: 1.5 }],
      number: 1,
      states,
      listed: false,
    });

    const message = await failure(
      run(database.login, {
        properties: { amount: { type: 'integer' } },
        records: [],
        number: 2,
        states,
        listed: false,
      }),
    );

    assert.match(message, /\[amount\]/);
    assert.match(message, /bigint/);
    assert.deepEqual(
      await database.admin.query('SELECT id, amount FROM marts.measures', {}),
      [{ id: 'a', amount: 1.5 }],
    );
    await run(database.login, {
      properties: { amount: { type: 'number' } },
      records: [],
      number: 3,
      states,
      listed: false,
    });
    assert.deepEqual(states, [null, { run: 1 }]);
  },
);

test(
  'a number field that becomes an integer evolves in place when each stored value is whole, keeping its rows and checkpoint, and expires each position before it, since the history cannot widen it',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const states: unknown[] = [];
    await run(database.login, {
      properties: { amount: { type: 'number' } },
      records: [{ id: 'a', amount: 2 }],
      number: 1,
      states,
      listed: false,
    });
    const before = await newest(database.login);

    await run(database.login, {
      properties: { amount: { type: 'integer' } },
      records: [{ id: 'b', amount: 3 }],
      number: 2,
      states,
      listed: false,
    });

    assert.deepEqual(
      {
        type: await typeOf(database.admin, 'amount'),
        rows: await database.admin.query(
          'SELECT id, amount FROM marts.measures ORDER BY id',
          {},
        ),
        states,
        listed: (await positionsOf(database.login)).includes(before),
      },
      {
        type: 'bigint',
        rows: [
          { id: 'a', amount: '2' },
          { id: 'b', amount: '3' },
        ],
        states: [null, { run: 1 }],
        listed: false,
      },
    );
  },
);

test(
  'an integer field that becomes a string widens in place and its history widens with it and keeps the rows that the change converts, so a field that the stream drops and later has again reads as it was now and as of each position before the drop',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    await run(database.login, {
      properties: { amount: { type: 'integer' }, note: { type: 'string' } },
      records: [{ id: 'a', amount: 7, note: 'first' }],
      number: 1,
      listed: false,
    });
    await run(database.login, {
      properties: { amount: { type: 'integer' }, note: { type: 'string' } },
      records: [{ id: 'a', amount: 8, note: 'second' }],
      number: 2,
      listed: false,
    });
    const [first, second] = (await positionsOf(database.login)).map(String);
    if (first === undefined || second === undefined)
      throw new Error('a load made no position');

    await run(database.login, {
      properties: { amount: { type: 'string' } },
      records: [{ id: 'b', amount: 'x' }],
      number: 3,
      listed: false,
    });
    await run(database.login, {
      properties: { amount: { type: 'string' }, note: { type: 'string' } },
      records: [],
      number: 4,
      listed: false,
    });

    const read = (position: string) =>
      asOf(
        database.login,
        position,
        'SELECT id, amount, note FROM marts.measures ORDER BY id',
      );
    assert.deepEqual(
      {
        type: await typeOf(database.admin, 'amount'),
        listed: (await positionsOf(database.login)).includes(first),
        first: await read(first),
        second: await read(second),
        now: await database.admin.query(
          'SELECT id, amount, note FROM marts.measures ORDER BY id',
          {},
        ),
      },
      {
        type: 'nvarchar',
        listed: true,
        first: [{ id: 'a', amount: '7', note: 'first' }],
        second: [{ id: 'a', amount: '8', note: 'second' }],
        now: [
          { id: 'a', amount: '8', note: 'second' },
          { id: 'b', amount: 'x', note: null },
        ],
      },
    );
  },
);

test(
  'a field that the stream adds enters the stored table, null in the stored rows, and an array field that it drops stays in the table with its values and leaves the reader view, keeping the rows, the checkpoint and the positions',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const states: unknown[] = [];
    await run(database.login, {
      properties: { tags: { type: 'array', items: { type: 'string' } } },
      records: [{ id: 'a', tags: ['x'] }],
      number: 1,
      states,
      listed: false,
    });
    const before = await newest(database.login);

    await run(database.login, {
      properties: { size: { type: 'integer' } },
      records: [{ id: 'b', size: 4 }],
      number: 2,
      states,
      listed: false,
    });

    assert.deepEqual(
      {
        tags: await database.admin.query(
          'SELECT id, tags FROM _warehouse.raw_measures ORDER BY id',
          {},
        ),
        view: await database.admin.query(
          `SELECT name FROM sys.columns WHERE object_id = OBJECT_ID(N'marts.measures') ORDER BY column_id`,
          {},
        ),
        rows: await database.admin.query(
          'SELECT id, size FROM marts.measures ORDER BY id',
          {},
        ),
        states,
        before: await asOf(
          database.login,
          before,
          'SELECT id, size FROM marts.measures ORDER BY id',
        ),
      },
      {
        tags: [
          { id: 'a', tags: '["x"]' },
          { id: 'b', tags: null },
        ],
        view: [{ name: 'id' }, { name: 'size' }, { name: 'loaded_at' }],
        rows: [
          { id: 'a', size: null },
          { id: 'b', size: '4' },
        ],
        states: [null, { run: 1 }],
        before: [{ id: 'a', size: null }],
      },
    );
  },
);

test(
  'an overwrite whose field widens swaps its table in, and its history widens with it, so the position before the swap reads the old rows',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    await run(database.login, {
      properties: { amount: { type: 'integer' } },
      records: [{ id: 'a', amount: 7 }],
      number: 1,
      mode: 'overwrite',
      listed: false,
    });
    const before = await newest(database.login);

    await run(database.login, {
      properties: { amount: { type: 'string' } },
      records: [{ id: 'b', amount: 'x' }],
      number: 2,
      mode: 'overwrite',
      listed: false,
    });

    assert.deepEqual(
      {
        listed: (await positionsOf(database.login)).includes(before),
        before: await asOf(
          database.login,
          before,
          'SELECT id, amount FROM marts.measures ORDER BY id',
        ),
        now: await database.admin.query(
          'SELECT id, amount FROM marts.measures ORDER BY id',
          {},
        ),
      },
      {
        listed: true,
        before: [{ id: 'a', amount: '7' }],
        now: [{ id: 'b', amount: 'x' }],
      },
    );
  },
);

test(
  'a reader that holds the table delays its change: the copy fails after the lock timeout with the table as it was, and the next run evolves it',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const states: unknown[] = [];
    await run(database.login, {
      properties: { amount: { type: 'integer' } },
      records: [{ id: 'a', amount: 7 }],
      number: 1,
      states,
      listed: false,
    });
    const reshaped = {
      properties: { amount: { type: 'string' } },
      records: [],
      states,
      listed: false,
    } as const;
    {
      await using readers = new SqlServerDatabase(database.login).dataSource();
      const reader = await holding(
        readers,
        'SELECT COUNT(*) AS [rows] FROM _warehouse.raw_measures WITH (TABLOCK, HOLDLOCK)',
      );

      const message = await failure(
        run(database.login, { ...reshaped, number: 2 }),
      );

      assert.match(message, /lock/i);
      assert.equal(await typeOf(database.admin, 'amount'), 'bigint');
      await reader[Symbol.asyncDispose]();
    }

    await run(database.login, { ...reshaped, number: 3 });

    assert.deepEqual(
      {
        type: await typeOf(database.admin, 'amount'),
        rows: await database.admin.query(
          'SELECT id, amount FROM marts.measures',
          {},
        ),
        states,
      },
      {
        type: 'nvarchar',
        rows: [{ id: 'a', amount: '7' }],
        states: [null, { run: 1 }],
      },
    );
  },
);

test(
  'a key field that changes its type fails the copy, since the stored key hashes are of the old values, and the table stays as it was',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const keyed = (id: FieldSchema) =>
      new Stream({
        name: 'measures',
        jsonSchema: {
          type: 'object',
          description: 'Measures.',
          properties: {
            id: { ...id, description: 'The id of the measure.' },
          },
          required: ['id'],
        },
        primaryKey: ['id'],
        supportedSyncModes: ['incremental'],
        sourceDefinedCursor: true,
      });
    const once = (stream: Stream, records: readonly object[]) => {
      const destination = new SqlServerDestination({ login: database.login });
      return new Pipeline({
        clock: globalThis,
        history: new SqlServerSyncHistory({ login: database.login }),
        connections: [
          new Connection({
            name: 'raw',
            source: new Measured(stream, records, 1, []),
            destination,
            steps: [
              new Copy(stream, destination.table('measures'), {
                id: 'measures',
                syncMode: 'incremental',
                destinationSyncMode: 'append_dedup',
              }),
            ],
          }),
        ],
        admission: new SemaphoreSlim(1),
      }).run();
    };
    await once(keyed({ type: 'integer' }), [{ id: 1 }]);

    const message = await failure(
      once(keyed({ type: 'string' }), [{ id: '1' }]),
    );

    assert.equal(
      message,
      'StoredRowsRefusedError: The rows stored in [_warehouse].[raw_measures] do not fit the new shape of stream measures: its stored key hashes are of another key or of key values of another type. Clear the copy to load it again, or change the stream so they fit.',
    );
    assert.equal(await typeOf(database.admin, 'id'), 'bigint');
  },
);

test(
  'a view WITH SCHEMABINDING that reads a column the stream converts stops the evolve with an error that names it, and the table stays as it was',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    await run(database.login, {
      properties: { amount: { type: 'integer' } },
      records: [{ id: 'a', amount: 7 }],
      number: 1,
      listed: false,
    });
    await database.admin.query(
      'CREATE VIEW dbo.bound WITH SCHEMABINDING AS SELECT id, amount FROM _warehouse.raw_measures',
      {},
    );

    const message = await failure(
      run(database.login, {
        properties: { amount: { type: 'string' } },
        records: [],
        number: 2,
        listed: false,
      }),
    );

    assert.match(message, /\[dbo\]\.\[bound\] WITH SCHEMABINDING/);
    assert.equal(await typeOf(database.admin, 'amount'), 'bigint');
  },
);

// The refusal of the first error of a failed run, which must be the evolve's.
async function refusal(running: Promise<unknown>) {
  const error = await running.then(
    () => assert.fail('the run fails'),
    (error: unknown) => error,
  );
  assert.ok(error instanceof PipelineError, 'the run fails');
  const first: unknown = error.errors[0];
  assert.ok(first instanceof StoredRowsRefusedError, String(first));
  return {
    refusal: first.refusal,
    message: first.message,
    cause: first.cause,
  };
}

// The number of the SqlServerError that caused error.
function errorNumber(error: unknown): number {
  for (let at = error; Error.isError(at); at = at.cause)
    if (at instanceof SqlServerError) return at.number;
  assert.fail(`${String(error)} has no SqlServerError for its cause`);
}

void test.each(
  [
    {
      number: 8115,
      from: { type: 'string' },
      value: '99999999999999999999',
      to: { type: 'integer' },
    },
    {
      number: 241,
      from: { type: 'string' },
      value: 'later',
      to: { type: 'string', format: 'date-time' },
    },
    {
      number: 245,
      from: { type: 'string' },
      value: 'maybe',
      to: { type: 'boolean' },
    },
  ] satisfies {
    number: number;
    from: FieldSchema;
    value: unknown;
    to: FieldSchema;
  }[],
  ({ number, from, value, to }) =>
    test(
      `a stream whose new shape converts a stored value ${JSON.stringify(value)} from ${JSON.stringify(from)} to ${JSON.stringify(to)} fails its copy with a type refusal of number ${number}`,
      { skip: emulation },
      async () => {
        await using database = await scratch();
        const states: unknown[] = [];
        await run(database.login, {
          properties: { amount: from },
          records: [{ id: 'a', amount: value }],
          number: 1,
          states,
          listed: false,
        });

        const failed = await refusal(
          run(database.login, {
            properties: { amount: to },
            records: [],
            number: 2,
            states,
            listed: false,
          }),
        );

        assert.deepEqual(
          [failed.refusal, errorNumber(failed.cause)],
          ['type', number],
        );
        assert.deepEqual(states, [null]);
      },
    ),
);

test(
  'a number field of a stream that lists every row becomes an integer while a stored value has a fraction, and the copy loads again from its upstream and swaps the rows in',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const states: unknown[] = [];
    await run(database.login, {
      properties: { amount: { type: 'number' } },
      records: [{ id: 'a', amount: 1.5 }],
      number: 1,
      states,
      listed: true,
    });

    await run(database.login, {
      properties: { amount: { type: 'integer' } },
      records: [{ id: 'a', amount: 2 }],
      number: 2,
      states,
      listed: true,
    });
    await run(database.login, {
      properties: { amount: { type: 'integer' } },
      records: [],
      number: 3,
      states,
      listed: true,
    });

    assert.deepEqual(
      {
        type: await typeOf(database.admin, 'amount'),
        rows: await database.admin.query(
          'SELECT id, amount FROM marts.measures ORDER BY id',
          {},
        ),
        states,
      },
      {
        type: 'bigint',
        rows: [{ id: 'a', amount: '2' }],
        states: [null, null, { run: 2 }],
      },
    );
  },
);

test(
  'a string field of a stream that lists every row becomes an integer while a stored value does not parse as one, and the copy loads again from its upstream and swaps the rows in',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const states: unknown[] = [];
    await run(database.login, {
      properties: { amount: { type: 'string' } },
      records: [{ id: 'a', amount: '1.5' }],
      number: 1,
      states,
      listed: true,
    });

    await run(database.login, {
      properties: { amount: { type: 'integer' } },
      records: [{ id: 'a', amount: 2 }],
      number: 2,
      states,
      listed: true,
    });

    assert.deepEqual(
      {
        type: await typeOf(database.admin, 'amount'),
        rows: await database.admin.query(
          'SELECT id, amount FROM marts.measures ORDER BY id',
          {},
        ),
        states,
      },
      {
        type: 'bigint',
        rows: [{ id: 'a', amount: '2' }],
        states: [null, null],
      },
    );
  },
);

test(
  'a number field of a stream that lists every row becomes an integer in place, keeping its checkpoint, when each stored value is whole',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const states: unknown[] = [];
    await run(database.login, {
      properties: { amount: { type: 'number' } },
      records: [{ id: 'a', amount: 2 }],
      number: 1,
      states,
      listed: true,
    });

    await run(database.login, {
      properties: { amount: { type: 'integer' } },
      records: [],
      number: 2,
      states,
      listed: true,
    });

    assert.deepEqual(
      {
        type: await typeOf(database.admin, 'amount'),
        rows: await database.admin.query(
          'SELECT id, amount FROM marts.measures ORDER BY id',
          {},
        ),
        states,
      },
      {
        type: 'bigint',
        rows: [{ id: 'a', amount: '2' }],
        states: [null, { run: 1 }],
      },
    );
  },
);

test(
  'a stream that does not list every row fails its copy with a type refusal when the new shape refuses a stored value, and the table stays as it was',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const states: unknown[] = [];
    await run(database.login, {
      properties: { amount: { type: 'string' } },
      records: [{ id: 'a', amount: '1.5' }],
      number: 1,
      states,
      listed: false,
    });

    const failed = await refusal(
      run(database.login, {
        properties: { amount: { type: 'integer' } },
        records: [{ id: 'a', amount: 2 }],
        number: 2,
        states,
        listed: false,
      }),
    );

    assert.equal(failed.refusal, 'type');
    assert.match(failed.message, /Clear the copy/);
    assert.equal(await typeOf(database.admin, 'amount'), 'nvarchar');
    assert.deepEqual(states, [null]);
  },
);

test(
  'an append copy of a stream that lists every row fails with a type refusal, naming the column, when the new shape refuses a stored value, and keeps the rows of its past syncs',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const appended = {
      mode: 'append',
      listed: true,
    } as const;
    await run(database.login, {
      ...appended,
      properties: { amount: { type: 'number' } },
      records: [{ id: 'a', amount: 1.5 }],
      number: 1,
      listed: false,
    });
    await run(database.login, {
      ...appended,
      properties: { amount: { type: 'number' } },
      records: [{ id: 'b', amount: 2.5 }],
      number: 2,
      listed: false,
    });

    const failed = await refusal(
      run(database.login, {
        ...appended,
        properties: { amount: { type: 'integer' } },
        records: [{ id: 'c', amount: 3 }],
        number: 3,
        listed: false,
      }),
    );

    assert.equal(failed.refusal, 'type');
    assert.match(failed.message, /\[amount\]/);
    assert.match(failed.message, /Clear the copy/);
    assert.deepEqual(
      await database.admin.query(
        'SELECT id, amount FROM marts.measures ORDER BY id',
        {},
      ),
      [
        { id: 'a', amount: 1.5 },
        { id: 'b', amount: 2.5 },
      ],
    );
  },
);

test(
  'a stream that lists every row fails its copy with a conflict, keeping its checkpoint, when the host table declares a primary key on a column a stored row leaves null, and loads nothing again',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const named = new Stream({
      name: 'measures',
      jsonSchema: {
        type: 'object',
        description: 'Measures.',
        properties: {
          id: { type: 'string', description: 'The id of the measure.' },
          name: { type: 'string', description: 'The name of the measure.' },
        },
        required: ['id'],
      },
      primaryKey: ['id'],
      supportedSyncModes: ['incremental'],
      sourceDefinedCursor: true,
      emitsDeletes: true,
      listsEveryRow: true,
    });
    const states: unknown[] = [];
    const rows = [{ id: 'a', name: 'x' }, { id: 'b' }];
    const keyedSync = (number: number, keyed: boolean) => {
      const destination = new SqlServerDestination({ login: database.login });
      const table = keyed
        ? destination.table('measures', (columns) => [
            columns.text('id'),
            columns.text('name').primaryKey(),
          ])
        : destination.table('measures');
      return new Pipeline({
        clock: globalThis,
        history: new SqlServerSyncHistory({ login: database.login }),
        connections: [
          new Connection({
            name: 'raw',
            source: new Measured(named, rows, number, states),
            destination,
            steps: [
              new Copy(named, table, {
                id: 'measures',
                syncMode: 'incremental',
                destinationSyncMode: 'append_dedup',
              }),
            ],
          }),
        ],
        admission: new SemaphoreSlim(1),
      }).run();
    };
    await keyedSync(1, false);

    const first = await refusal(keyedSync(2, true));
    const second = await refusal(keyedSync(3, true));

    assert.deepEqual([first.refusal, second.refusal], ['conflict', 'conflict']);
    assert.deepEqual(states, [null]);
  },
);

test(
  'a host index on a column that a stream drops stays with the column, and the copy loads',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const states: unknown[] = [];
    await run(database.login, {
      properties: { amount: { type: 'integer' }, rank: { type: 'integer' } },
      records: [{ id: 'a', amount: 7, rank: 1 }],
      number: 1,
      states,
      listed: false,
    });
    await database.admin.query(
      'CREATE INDEX [by_rank] ON _warehouse.raw_measures ([rank])',
      {},
    );

    await run(database.login, {
      properties: { amount: { type: 'integer' } },
      records: [{ id: 'b', amount: 8 }],
      number: 2,
      states,
      listed: false,
    });

    assert.deepEqual(
      {
        indexes: await database.admin.query(
          `SELECT COL_NAME(object_id, column_id) AS [column] FROM sys.index_columns WHERE object_id = OBJECT_ID(N'_warehouse.raw_measures') AND index_id = INDEXPROPERTY(object_id, N'by_rank', 'IndexID')`,
          {},
        ),
        rows: await database.admin.query(
          'SELECT id, amount, rank FROM _warehouse.raw_measures ORDER BY id',
          {},
        ),
        states,
      },
      {
        indexes: [{ column: 'rank' }],
        rows: [
          { id: 'a', amount: '7', rank: '1' },
          { id: 'b', amount: '8', rank: null },
        ],
        states: [null, { run: 1 }],
      },
    );
  },
);

test(
  'a host CHECK that the evolve of a stream which lists every row breaks fails the copy with the error of SQL Server, no refusal of its rows, and does not load again',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const states: unknown[] = [];
    await run(database.login, {
      properties: { amount: { type: 'string' } },
      records: [{ id: 'a', amount: '7' }],
      number: 1,
      states,
      listed: true,
    });
    await database.admin.query(
      'ALTER TABLE _warehouse.raw_measures ADD CONSTRAINT [hashed] CHECK ([_elt_row_hash] IS NOT NULL)',
      {},
    );

    const first = await run(database.login, {
      properties: { amount: { type: 'integer' } },
      records: [{ id: 'a', amount: 7 }],
      number: 2,
      states,
      listed: true,
    }).then(
      () => assert.fail('the run fails'),
      (error: unknown): unknown => {
        assert.ok(error instanceof PipelineError);
        return error.errors[0];
      },
    );

    assert.ok(first instanceof SqlServerError, String(first));
    assert.ok(!(first instanceof StoredRowsRefusedError), String(first));
    assert.deepEqual([first.number, /hashed/.test(first.message)], [547, true]);
    assert.equal(await typeOf(database.admin, 'amount'), 'nvarchar');
    assert.deepEqual(states, [null]);
  },
);

test(
  'a host CHECK on a column whose type a stream which lists every row changes stays, and fails the copy with the error of SQL Server that names it, no refusal of its rows, keeping its rows and checkpoint',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const states: unknown[] = [];
    await run(database.login, {
      properties: { amount: { type: 'string' } },
      records: [{ id: 'a', amount: '7' }],
      number: 1,
      states,
      listed: true,
    });
    await database.admin.query(
      `ALTER TABLE _warehouse.raw_measures ADD CONSTRAINT [not_one] CHECK (CAST(amount AS nvarchar(30)) <> N'1')`,
      {},
    );

    const first = await run(database.login, {
      properties: { amount: { type: 'integer' } },
      records: [{ id: 'a', amount: 7 }],
      number: 2,
      states,
      listed: true,
    }).then(
      () => assert.fail('the run fails'),
      (error: unknown): unknown => {
        assert.ok(error instanceof PipelineError);
        return error.errors[0];
      },
    );

    assert.ok(first instanceof SqlServerError, String(first));
    assert.ok(!(first instanceof StoredRowsRefusedError), String(first));
    assert.deepEqual(
      [first.number, /not_one/.test(first.message)],
      [5074, true],
    );
    assert.deepEqual(
      {
        checks: await database.admin.query(
          `SELECT [name] FROM sys.check_constraints WHERE parent_object_id = OBJECT_ID(N'_warehouse.raw_measures')`,
          {},
        ),
        type: await typeOf(database.admin, 'amount'),
        rows: await database.admin.query(
          'SELECT id, amount FROM marts.measures',
          {},
        ),
      },
      {
        checks: [{ name: 'not_one' }],
        type: 'nvarchar',
        rows: [{ id: 'a', amount: '7' }],
      },
    );
    assert.deepEqual(states, [null]);
  },
);

test(
  'a stream that lists every row and drops a column a view of its reader view reads fails its swap with an error that names the view, and the table and the view stay as they were',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    await run(database.login, {
      properties: { amount: { type: 'number' }, note: { type: 'string' } },
      records: [{ id: 'a', amount: 1.5, note: 'x' }],
      number: 1,
      listed: true,
    });
    await database.admin.query(
      'CREATE VIEW dbo.notes AS SELECT note FROM marts.measures',
      {},
    );

    const message = await failure(
      run(database.login, {
        properties: { amount: { type: 'integer' } },
        records: [{ id: 'a', amount: 2 }],
        number: 2,
        listed: true,
      }),
    );

    assert.match(message, /\[dbo\]\.\[notes\]/);
    assert.match(message, /does not fit its change/);
    assert.deepEqual(
      {
        rows: await database.admin.query(
          'SELECT id, amount FROM marts.measures',
          {},
        ),
        notes: await database.admin.query('SELECT note FROM dbo.notes', {}),
      },
      { rows: [{ id: 'a', amount: 1.5 }], notes: [{ note: 'x' }] },
    );
  },
);

test(
  'a key field of a stream that lists every row changes its type, and the copy loads again from its upstream and swaps the rows in, since the stored key hashes are of the old values',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const keyed = (id: FieldSchema) =>
      new Stream({
        name: 'measures',
        jsonSchema: {
          type: 'object',
          description: 'Measures.',
          properties: {
            id: { ...id, description: 'The id of the measure.' },
          },
          required: ['id'],
        },
        primaryKey: ['id'],
        supportedSyncModes: ['incremental'],
        sourceDefinedCursor: true,
        emitsDeletes: true,
        listsEveryRow: true,
      });
    const states: unknown[] = [];
    const once = (
      stream: Stream,
      records: readonly object[],
      number: number,
    ) => {
      const destination = new SqlServerDestination({ login: database.login });
      return new Pipeline({
        clock: globalThis,
        history: new SqlServerSyncHistory({ login: database.login }),
        connections: [
          new Connection({
            name: 'raw',
            source: new Measured(stream, records, number, states),
            destination,
            steps: [
              new Copy(stream, destination.table('measures'), {
                id: 'measures',
                syncMode: 'incremental',
                destinationSyncMode: 'append_dedup',
              }),
            ],
          }),
        ],
        admission: new SemaphoreSlim(1),
      }).run();
    };
    await once(keyed({ type: 'integer' }), [{ id: 1 }], 1);

    await once(keyed({ type: 'string' }), [{ id: '1' }], 2);

    assert.deepEqual(
      {
        type: await typeOf(database.admin, 'id'),
        rows: await database.admin.query('SELECT id FROM marts.measures', {}),
        states,
      },
      { type: 'nvarchar', rows: [{ id: '1' }], states: [null, null] },
    );
  },
);

test(
  'a string field of a stream that lists every row becomes base64 bytes, which SQL Server converts no text to, and the copy loads again from its upstream and swaps the rows in',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const states: unknown[] = [];
    await run(database.login, {
      properties: { amount: { type: 'string' } },
      records: [{ id: 'a', amount: 'abc' }],
      number: 1,
      states,
      listed: true,
    });

    await run(database.login, {
      properties: { amount: { type: 'string', contentEncoding: 'base64' } },
      records: [{ id: 'a', amount: 'AAE=' }],
      number: 2,
      states,
      listed: true,
    });

    assert.deepEqual(
      {
        type: await typeOf(database.admin, 'amount'),
        rows: await database.admin.query(
          'SELECT id, CONVERT(varchar(max), amount, 2) AS amount FROM _warehouse.raw_measures',
          {},
        ),
        states,
      },
      {
        type: 'varbinary',
        rows: [{ id: 'a', amount: '0001' }],
        states: [null, null],
      },
    );
  },
);

test(
  'a string field that becomes base64 bytes, which SQL Server converts no text to, fails its copy until the copy is cleared, and then loads the bytes, and a reader that may select only its column still does',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    await using reader = await database.handle.login();
    const { login, admin } = database;
    await run(login, {
      properties: { amount: { type: 'string' } },
      records: [{ id: 'a', amount: 'abc' }],
      number: 1,
      listed: false,
    });
    await admin.query(
      `GRANT SELECT ON _warehouse.raw_measures (amount) TO [${reader.user}]`,
      {},
    );
    const bytes = pipeline(login, {
      properties: { amount: { type: 'string', contentEncoding: 'base64' } },
      records: [{ id: 'a', amount: 'AAE=' }],
      number: 2,
      listed: false,
    });

    const refused = await refusal(bytes.run());
    await bytes.clear();
    await bytes.run();

    assert.equal(refused.refusal, 'type');
    await using reading = new SqlServerDatabase({
      ...login,
      signIn: {
        kind: 'password',
        user: reader.user,
        password: reader.password,
      },
    }).dataSource();
    assert.deepEqual(
      await reading.query(
        'SELECT CONVERT(varchar(max), amount, 2) AS amount FROM _warehouse.raw_measures',
        {},
      ),
      [{ amount: '0001' }],
    );
  },
);

test(
  'an array field of a stream that lists every row becomes an integer while a row holds a list, and the copy loads again from its upstream and swaps the rows in',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const states: unknown[] = [];
    await run(database.login, {
      properties: { amount: { type: 'array', items: { type: 'string' } } },
      records: [{ id: 'a', amount: ['x'] }],
      number: 1,
      states,
      listed: true,
    });

    await run(database.login, {
      properties: { amount: { type: 'integer' } },
      records: [{ id: 'a', amount: 2 }],
      number: 2,
      states,
      listed: true,
    });

    assert.deepEqual(
      {
        type: await typeOf(database.admin, 'amount'),
        rows: await database.admin.query(
          'SELECT id, amount FROM marts.measures',
          {},
        ),
        states,
      },
      {
        type: 'bigint',
        rows: [{ id: 'a', amount: '2' }],
        states: [null, null],
      },
    );
  },
);

test(
  'a string field of a stream that lists every row becomes an array while a row holds a value, and the copy loads again from its upstream and swaps the rows in',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const states: unknown[] = [];
    await run(database.login, {
      properties: { amount: { type: 'string' } },
      records: [{ id: 'a', amount: 'abc' }],
      number: 1,
      states,
      listed: true,
    });

    await run(database.login, {
      properties: { amount: { type: 'array', items: { type: 'string' } } },
      records: [{ id: 'a', amount: ['x'] }],
      number: 2,
      states,
      listed: true,
    });

    assert.deepEqual(
      {
        type: await typeOf(database.admin, 'amount'),
        rows: await database.admin.query(
          'SELECT id, amount FROM _warehouse.raw_measures',
          {},
        ),
        shown: await database.admin.query(
          `SELECT data_type FROM marts.catalog WHERE kind = N'column' AND name = N'measures.amount'`,
          {},
        ),
        states,
      },
      {
        type: 'nvarchar',
        rows: [{ id: 'a', amount: '["x"]' }],
        shown: [{ data_type: 'text[]' }],
        states: [null, null],
      },
    );
  },
);

test(
  'a stream that drops a column a host view over its table reads loads its copy, and the host view still reads the values of the column',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const states: unknown[] = [];
    await run(database.login, {
      properties: { amount: { type: 'string' }, note: { type: 'string' } },
      records: [{ id: 'a', amount: '7', note: 'x' }],
      number: 1,
      states,
      listed: false,
    });
    await database.admin.query(
      'CREATE VIEW dbo.notes AS SELECT note FROM _warehouse.raw_measures',
      {},
    );

    await run(database.login, {
      properties: { amount: { type: 'string' } },
      records: [{ id: 'b', amount: '8' }],
      number: 2,
      states,
      listed: false,
    });

    assert.deepEqual(
      {
        notes: await database.admin.query(
          'SELECT note FROM dbo.notes ORDER BY note DESC',
          {},
        ),
        states,
      },
      { notes: [{ note: 'x' }, { note: null }], states: [null, { run: 1 }] },
    );
  },
);

test(
  'a stream that lists every row and converts a column that a host view over its table compares to a type the new one does not compare to fails its copy with an error that names the view, keeping its rows and checkpoint',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const states: unknown[] = [];
    await run(database.login, {
      properties: { amount: { type: 'string' } },
      records: [{ id: 'a', amount: '7' }],
      number: 1,
      states,
      listed: true,
    });
    await database.admin.query(
      'CREATE VIEW dbo.recent AS SELECT id FROM _warehouse.raw_measures WHERE amount <> SYSDATETIMEOFFSET()',
      {},
    );

    const message = await failure(
      run(database.login, {
        properties: { amount: { type: 'integer' } },
        records: [{ id: 'a', amount: 7 }],
        number: 2,
        states,
        listed: true,
      }),
    );
    const type = await typeOf(database.admin, 'amount');
    await run(database.login, {
      properties: { amount: { type: 'string' } },
      records: [],
      number: 3,
      states,
      listed: true,
    });

    assert.match(message, /\[dbo\]\.\[recent\] reads/);
    assert.match(message, /does not fit its change/);
    assert.deepEqual(
      {
        type,
        rows: await database.admin.query(
          'SELECT id, amount FROM _warehouse.raw_measures',
          {},
        ),
        states,
      },
      {
        type: 'nvarchar',
        rows: [{ id: 'a', amount: '7' }],
        states: [null, { run: 1 }],
      },
    );
  },
);

test(
  'a host view that the login of a copy may not alter fails the copy of a stream that lists every row with the permission error of SQL Server, not as a view that does not fit, and the table stays as it was',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    await using restricted = await database.handle.login();
    const states: unknown[] = [];
    await run(database.login, {
      properties: { amount: { type: 'string' } },
      records: [{ id: 'a', amount: '7' }],
      number: 1,
      states,
      listed: true,
    });
    await database.admin.query('CREATE SCHEMA reports', {});
    await database.admin.query(
      'CREATE VIEW reports.amounts AS SELECT id, amount FROM _warehouse.raw_measures',
      {},
    );
    await database.admin.query(
      `ALTER ROLE db_owner ADD MEMBER [${restricted.user}]; DENY ALTER ON SCHEMA::reports TO [${restricted.user}]`,
      {},
    );

    const first = await run(
      {
        ...database.login,
        signIn: {
          kind: 'password',
          user: restricted.user,
          password: restricted.password,
        },
      },
      {
        properties: { amount: { type: 'string' }, note: { type: 'string' } },
        records: [],
        number: 2,
        states,
        listed: true,
      },
    ).then(
      () => assert.fail('the run fails'),
      (error: unknown): unknown => {
        assert.ok(error instanceof PipelineError);
        return error.errors[0];
      },
    );

    assert.ok(first instanceof SqlServerError, String(first));
    assert.equal(first.number, 297);
    assert.equal(await typeOf(database.admin, 'note'), undefined);
    assert.deepEqual(states, [null]);
  },
);
