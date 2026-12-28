import assert from 'node:assert/strict';
import { AsyncLocalStorage } from 'node:async_hooks';
import { tmpdir } from 'node:os';
import { extname, join } from 'node:path';
import { setImmediate } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';

import {
  type AcquireOptions,
  type Check,
  Gauge,
  Latch,
  SemaphoreSlim,
  untilAborted,
} from '@zukhruf/async';
import {
  CheckpointFencedError,
  CheckpointStore,
  ConsumerGroup,
} from '@zukhruf/checkpoint';
import { SqliteDatabase } from '@zukhruf/database/sqlite';
import { test } from '@zukhruf/parameterized-test';
import { Command } from '@zukhruf/process';
import { open } from '@zukhruf/sqlite-open';
import { waitFor } from '@zukhruf/testing/async';

import {
  Catalog,
  type ChangeSignal,
  CompositeDataset,
  Connection,
  Copy,
  CopyConfiguration,
  type CopyOutcome,
  CopyProgress,
  type DeclaredCopy,
  type DeclaredDataset,
  DerivedDataset,
  DerivedDatasetError,
  DerivedDatasetsError,
  Destination,
  type DocumentFile,
  DocumentParser,
  DocumentText,
  EscalatedFailure,
  type FailureType,
  FileRead,
  FileStorage,
  type LineageStore,
  type Load,
  LocalFiles,
  type Partition,
  PassFailed,
  PassFinished,
  PassStarted,
  Pipeline,
  PipelineError,
  type ReadMessage,
  type Reads,
  type RecordedPass,
  type RefreshTrigger,
  type ResumedPartition,
  Source,
  type SourceMessage,
  type SourceReadOptions,
  type Stage,
  Stream,
  StreamStatus,
  SyncHistory,
  Target,
  type Upstream,
  type WatchEvent,
  type WriteOperation,
  Writer,
  errorMessage,
  isCalendarDate,
  isTimestamp,
  numbering,
  parsePosition,
  passChannels,
  passError,
  passStatus,
  readingNumber,
  validateRecords,
} from './index.ts';

// What a read resumes, by stream: each stream is not partitioned, and its
// extract resumes from its state here, with the map states of a claim that
// no run commits.
async function resumed(
  states: Readonly<Record<string, unknown>>,
): Promise<ReadonlyMap<string, readonly ResumedPartition[]>> {
  const group = new ConsumerGroup(
    'test',
    new CheckpointStore(new SqliteDatabase(open(':memory:'))),
  );
  return new Map(
    await Promise.all(
      Object.entries(states).map(
        async ([stream, state]): Promise<
          [string, readonly ResumedPartition[]]
        > => [
          stream,
          [
            {
              scope: '0',
              partition: null,
              state,
              states: await group.claim(
                { stream, partition: '0' },
                { version: 1, encode: () => null, decode: () => null },
              ),
            },
          ],
        ],
      ),
    ),
  );
}

// A source whose upstream is current whenever it is read.
abstract class LiveSource<
  Context extends AsyncDisposable = AsyncDisposable,
> extends Source<Context> {
  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }
}

test('file storage declarations validate identities and keep parsing separate without doing I/O', () => {
  const stream = new Stream({
    name: 'files',
    jsonSchema: { type: 'object', properties: { id: { type: 'string' } } },
    supportedSyncModes: ['full_refresh'],
    supportsFileTransfer: true,
  });
  const storage = new (class extends FileStorage {
    override identity = 'test-store';
    override reference = 'A test reference.';
    override async save(): Promise<string> {
      throw new Error('unexpected save');
    }
    override async flush(): Promise<void> {
      throw new Error('unexpected flush');
    }
    override async retain(): Promise<void> {
      throw new Error('unexpected cleanup');
    }
    override async open(): Promise<{ path: string } & AsyncDisposable> {
      throw new Error('unexpected open');
    }
    override async head(): Promise<Uint8Array> {
      throw new Error('unexpected head');
    }
    override failureType(): FailureType {
      throw new Error('unexpected failure');
    }
    override async [Symbol.asyncDispose](): Promise<void> {
      throw new Error('unexpected dispose');
    }
  })();
  const parser = new (class extends DocumentParser {
    override async parse(): Promise<string> {
      throw new Error('unexpected parse');
    }
  })('test-parser');
  const stored = stream.file.store(storage);
  const read = new FileRead('reference', stored);
  read.validate(stream);
  assert.equal(stream.file.storage, undefined);
  assert.partialDeepStrictEqual(JSON.parse(JSON.stringify(read)), {
    storage: storage.identity,
  });
  assert.throws(
    () => new FileRead('reference', stored, parser),
    /separate file fields/,
  );
  storage.identity = 'another-store';
  assert.throws(() => read.validate(stream), /identity changed/);
  storage.identity = '';
  assert.throws(() => stream.file.store(storage), /stable text identity/);
});

void test.each(['', 'bad\0path', '\ud800'], (directory) =>
  test(`local files refuse the directory ${JSON.stringify(directory)}`, () => {
    assert.throws(() => new LocalFiles({ directory }), /requires a directory/);
  }),
);

test('a file field accepts a file name only when its parser does, and a field of stored files accepts every name unless its reference accepts only what a parser accepts', () => {
  const stream = new Stream({
    name: 'files',
    jsonSchema: { type: 'object', properties: { id: { type: 'string' } } },
    supportedSyncModes: ['full_refresh'],
    supportsFileTransfer: true,
  });
  const documents = new (class extends DocumentParser {
    override async parse(): Promise<string> {
      throw new Error('unexpected parse');
    }
    override accepts(fileName: string): boolean {
      return fileName.endsWith('.docx');
    }
  })('documents');
  const anyFormat = new (class extends DocumentParser {
    override async parse(): Promise<string> {
      throw new Error('unexpected parse');
    }
  })('any-format');
  const storage = new (class extends FileStorage {
    override identity = 'test-store';
    override reference = 'A test reference.';
    override async save(): Promise<string> {
      throw new Error('unexpected save');
    }
    override async flush(): Promise<void> {
      throw new Error('unexpected flush');
    }
    override async retain(): Promise<void> {
      throw new Error('unexpected cleanup');
    }
    override async open(): Promise<{ path: string } & AsyncDisposable> {
      throw new Error('unexpected open');
    }
    override async head(): Promise<Uint8Array> {
      throw new Error('unexpected head');
    }
    override failureType(): FailureType {
      throw new Error('unexpected failure');
    }
    override async [Symbol.asyncDispose](): Promise<void> {
      throw new Error('unexpected dispose');
    }
  })();

  const parsed = new FileRead('content', stream.file, documents);
  assert.equal(parsed.accepts('proposal.docx'), true);
  assert.equal(parsed.accepts('team photo.jpg'), false);
  assert.equal(
    new FileRead('content', stream.file, anyFormat).accepts('GroupPhotoImage'),
    true,
  );
  assert.equal(
    new FileRead('ref', stream.file.store(storage)).accepts('team photo.jpg'),
    true,
  );
  const narrowed = new FileRead(
    'ref',
    stream.file.accepting(documents).store(storage),
  );
  assert.equal(narrowed.accepts('proposal.docx'), true);
  assert.equal(narrowed.accepts('team photo.jpg'), false);
  assert.partialDeepStrictEqual(JSON.parse(JSON.stringify(narrowed)), {
    accepting: 'documents',
  });
});

// A parser that picks a format by the extension of a file and names each
// format in its identity, as MacOSDocumentParser does.
class FormatsParser extends DocumentParser {
  readonly #formats: Readonly<Record<string, string>>;

  constructor(formats: Readonly<Record<string, string>>) {
    super(JSON.stringify(['formats', ...Object.values(formats)]));
    this.#formats = formats;
  }

  override async parse(): Promise<string> {
    throw new Error('unexpected parse');
  }

  override async identityFor(file: DocumentFile): Promise<string | null> {
    return this.#formats[extname(file.name).slice(1)] ?? null;
  }
}

test('the fingerprint of document text follows the parser the host gives now: another identity of one of its formats changes it, and another parser of the same formats keeps it', async () => {
  let parser = new FormatsParser({ pdf: 'pdf@1', m4a: 'speech@1' });
  const rule = new DocumentText({
    parser: () => parser,
    files: new LocalFiles({ directory: tmpdir() }),
    column: 'ref',
  });
  const before = await rule.fingerprint();

  parser = new FormatsParser({ pdf: 'pdf@1', m4a: 'speech@1' });
  assert.equal(await rule.fingerprint(), before);
  parser = new FormatsParser({ pdf: 'pdf@1', m4a: 'speech@2' });
  assert.notEqual(await rule.fingerprint(), before);
});

test('date formats accept a canonical UTC timestamp and a real calendar date', () => {
  assert.equal(isTimestamp('2025-01-02T03:04:05.006Z'), true);
  assert.equal(isCalendarDate('2024-02-29'), true);
});

void test.each(
  [
    '2025-01-02T03:04:05Z',
    '2025-01-02T03:04:05.006+00:00',
    '2025-02-30T00:00:00.000Z',
    1735787045006,
  ],
  (value) =>
    test(`the timestamp format refuses ${JSON.stringify(value)}`, () => {
      assert.equal(isTimestamp(value), false);
    }),
);

void test.each(
  ['2025-02-29', '2025-1-02', '2025-01-02T00:00:00.000Z'],
  (value) =>
    test(`the calendar date format refuses ${JSON.stringify(value)}`, () => {
      assert.equal(isCalendarDate(value), false);
    }),
);

test('record validation enforces every property of the stream schema', () => {
  const stream = new Stream({
    name: 'items',
    jsonSchema: {
      type: 'object',
      properties: {
        id: { type: 'string', minLength: 1 },
        count: { type: 'integer', minimum: 0, maximum: 9 },
        ratio: { type: 'number' },
        kind: { type: 'string', enum: ['a', 'b'] },
        done: { type: 'boolean' },
        at: { type: ['string', 'null'], format: 'date-time' },
        on: { type: 'string', format: 'date' },
        tags: { type: 'array', items: { type: 'string', minLength: 1 } },
        seen: {
          type: ['array', 'null'],
          items: { type: 'string', format: 'date-time' },
        },
      },
    },
    supportedSyncModes: ['full_refresh'],
  });
  const valid = {
    id: 'item-1',
    count: 3,
    ratio: 0.5,
    kind: 'a',
    done: false,
    at: null,
    on: '2024-02-29',
    tags: ['x', 'y'],
    seen: null,
  };

  assert.deepEqual(validateRecords(stream, [valid], 'Test'), [valid]);
  const listed = { ...valid, tags: [], seen: ['2025-01-02T03:04:05.000Z'] };
  assert.deepEqual(validateRecords(stream, [listed], 'Test'), [listed]);
  const rejects = (records: unknown, message: string) =>
    assert.throws(() => validateRecords(stream, records, 'Test'), { message });
  rejects({}, 'Test returned invalid items records');
  rejects([null], 'Test returned an invalid items record: null');
  rejects([[valid]], 'Test returned an invalid items record: an array');
  rejects(['item-1'], 'Test returned an invalid items record: not an object');
  rejects(
    [{ ...valid, extra: 1 }],
    'Test returned an invalid items record: unexpected extra',
  );
  const { done: _, ...missing } = valid;
  rejects([missing], 'Test returned an invalid items record: missing done');
  rejects(
    [{ ...missing, extra: 1, other: 2 }],
    'Test returned an invalid items record: unexpected extra, other; missing done',
  );
  for (const [field, value] of [
    ['id', ''],
    ['id', null],
    ['count', 1.5],
    ['count', 2 ** 53],
    ['count', -1],
    ['count', 10],
    ['ratio', Number.NaN],
    ['kind', 'c'],
    ['done', 'false'],
    ['at', '2025-01-02T03:04:05Z'],
    ['on', '2025-02-29'],
    ['tags', 'x'],
    ['tags', null],
    ['tags', ['']],
    ['tags', ['x', 1]],
    ['seen', ['2025-01-02T03:04:05Z']],
    ['seen', [null]],
  ] as const)
    rejects(
      [{ ...valid, [field]: value }],
      `Test returned invalid items.${field}`,
    );
});

void test.each(
  [
    { type: 'array' },
    { type: 'array', items: { type: 'null' } },
    { type: ['array', 'string'], items: { type: 'string' } },
    { type: 'string', items: { type: 'string' } },
    { type: 'array', minLength: 1, items: { type: 'string' } },
  ],
  (tags) =>
    test(`a stream refuses the field schema ${JSON.stringify(tags)}`, () => {
      assert.throws(
        () =>
          new Stream({
            name: 'nested',
            // @ts-expect-error -- some of these schemas are invalid FieldSchemas; the check must reject them at run time too
            jsonSchema: { type: 'object', properties: { tags } },
            supportedSyncModes: ['full_refresh'],
          }),
        /Stream nested\.tags declares an unsupported type/,
      );
    }),
);

test('record validation checks an array of objects: each item has exactly its declared scalar fields, each one valid', () => {
  // A page's language copies, as a web page declares them.
  const stream = new Stream({
    name: 'pages',
    jsonSchema: {
      type: 'object',
      properties: {
        copies: {
          type: ['array', 'null'],
          items: {
            type: 'object',
            properties: {
              language: { type: 'string', minLength: 1 },
              url: { type: 'string' },
              checked: { type: ['string', 'null'], format: 'date-time' },
            },
            required: ['language', 'url', 'checked'],
          },
        },
      },
    },
    supportedSyncModes: ['full_refresh'],
  });
  const copy = {
    language: 'de',
    url: 'https://example.com/de/',
    checked: null,
  };
  const valid = { copies: [copy] };

  assert.deepEqual(validateRecords(stream, [valid], 'Test'), [valid]);
  assert.deepEqual(validateRecords(stream, [{ copies: [] }], 'Test'), [
    { copies: [] },
  ]);
  assert.deepEqual(validateRecords(stream, [{ copies: null }], 'Test'), [
    { copies: null },
  ]);
  for (const copies of [
    [null],
    ['de'],
    [[copy]],
    [{ language: 'de', url: 'https://example.com/de/' }],
    [{ ...copy, extra: 1 }],
    [{ ...copy, language: '' }],
    [{ ...copy, url: null }],
    [{ ...copy, checked: '2025-01-02T03:04:05Z' }],
  ])
    assert.throws(() => validateRecords(stream, [{ copies }], 'Test'), {
      message: 'Test returned invalid pages.copies',
    });
});

void test.each(
  [
    { type: 'array', items: { type: 'object', properties: {}, required: [] } },
    {
      type: 'array',
      items: {
        type: 'object',
        properties: { language: { type: 'string' } },
        required: [],
      },
    },
  ],
  (copies) =>
    test(`a stream refuses the array of objects ${JSON.stringify(copies)}`, () => {
      assert.throws(
        () =>
          new Stream({
            name: 'nested',
            // @ts-expect-error -- some of these schemas are invalid FieldSchemas; the check must reject them at run time too
            jsonSchema: { type: 'object', properties: { copies } },
            supportedSyncModes: ['full_refresh'],
          }),
        /Stream nested\.copies declares an unsupported type/,
      );
    }),
);

test('string formats accept exactly one canonical spelling of each value', () => {
  const stream = new Stream({
    name: 'values',
    jsonSchema: {
      type: 'object',
      properties: {
        legacy: { type: 'string', format: 'date-time' },
        instant: { type: 'string', format: 'date-time', precision: 7 },
        whole: { type: 'string', format: 'date-time', precision: 0 },
        local: { type: 'string', format: 'date-time-local', precision: 7 },
        clock: { type: 'string', format: 'time-local', precision: 3 },
        count: { type: 'string', format: 'int64' },
        money: { type: 'string', format: 'decimal', precision: 19, scale: 4 },
        ratio: { type: ['string', 'null'], format: 'decimal' },
        bytes: { type: 'string', contentEncoding: 'base64' },
        ids: { type: 'array', items: { type: 'string', format: 'int64' } },
      },
    },
    supportedSyncModes: ['full_refresh'],
  });
  const valid = {
    legacy: '2025-01-02T03:04:05.006Z',
    instant: '2025-01-02T03:04:05.1234567Z',
    whole: '2025-01-02T03:04:05Z',
    local: '9999-12-31T23:59:59.9999999',
    clock: '23:59:59.999',
    count: '-9223372036854775808',
    money: '922337203685477.5807',
    ratio: '-0.5',
    bytes: 'AAEC/w==',
    ids: ['9223372036854775807', '0'],
  };

  assert.deepEqual(validateRecords(stream, [valid], 'Test'), [valid]);
  for (const [field, value] of [
    ['legacy', '2025-01-02T03:04:05.1234567Z'],
    ['instant', '2025-01-02T03:04:05.123Z'],
    ['instant', '2025-02-30T03:04:05.1234567Z'],
    ['whole', '2025-01-02T03:04:05.000Z'],
    ['local', '2025-01-02T03:04:05.1234567Z'],
    ['clock', '23:59:59'],
    ['clock', '24:00:00.000'],
    ['count', '9223372036854775808'],
    ['count', '-9223372036854775809'],
    ['count', '007'],
    ['count', '-0'],
    ['count', 7],
    ['money', '1.5'],
    ['money', '12345678901234567.0000'],
    ['money', '-0.0000'],
    ['ratio', '0.50'],
    ['ratio', '1e3'],
    ['ratio', '+1'],
    ['bytes', 'AAEC/w'],
    ['bytes', 'AAEC_w=='],
    ['bytes', 'AAEC/x=='],
    ['ids', ['01']],
  ] as const)
    assert.throws(
      () => validateRecords(stream, [{ ...valid, [field]: value }], 'Test'),
      { message: `Test returned invalid values.${field}` },
    );
});

void test.each(
  [
    { type: 'integer', format: 'int64' },
    { type: 'string', precision: 3 },
    { type: 'string', format: 'date', precision: 3 },
    { type: 'string', format: 'int64', precision: 3 },
    { type: 'string', format: 'date-time', scale: 2 },
    { type: 'string', format: 'date-time', precision: 10 },
    { type: 'string', format: 'date-time-local', precision: 1.5 },
    { type: 'string', format: 'decimal', scale: 2 },
    { type: 'string', format: 'decimal', precision: 2, scale: 3 },
    { type: 'string', format: 'int64', contentEncoding: 'base64' },
    { type: 'string', contentEncoding: 'hex' },
    {
      type: 'array',
      precision: 3,
      items: { type: 'string', format: 'date-time' },
    },
  ],
  (value) =>
    test(`string formats refuse the declaration ${JSON.stringify(value)}`, () => {
      assert.throws(
        () =>
          new Stream({
            name: 'declared',
            // @ts-expect-error -- some of these schemas are invalid FieldSchemas; the check must reject them at run time too
            jsonSchema: { type: 'object', properties: { value } },
            supportedSyncModes: ['full_refresh'],
          }),
        /Stream declared\.value declares an unsupported type/,
      );
    }),
);

test('expiry keeps millisecond timestamps', () => {
  const properties = {
    id: { type: 'string', format: 'int64' },
    amount: { type: 'string', format: 'decimal' },
    hash: { type: 'string', contentEncoding: 'base64' },
    at: { type: 'string', format: 'date-time', precision: 7 },
  } as const;

  assert.throws(
    () =>
      new Stream({
        name: 'expiring',
        jsonSchema: { type: 'object', properties },
        primaryKey: ['id'],
        supportedSyncModes: ['incremental'],
        emitsDeletes: true,
        expiresBy: 'at',
      }),
    { message: 'expiresBy at must keep milliseconds; it declares precision 7' },
  );
});

void test.each(
  [
    ['amount', 'decimal'],
    ['hash', 'base64'],
  ] as const,
  ([cursorField, format]) =>
    test(`a ${format} field cannot be a deduplication cursor`, () => {
      const stream = new Stream({
        name: 'ledger',
        jsonSchema: {
          type: 'object',
          properties: {
            id: { type: 'string', format: 'int64' },
            amount: { type: 'string', format: 'decimal' },
            hash: { type: 'string', contentEncoding: 'base64' },
            at: { type: 'string', format: 'date-time', precision: 7 },
          },
        },
        primaryKey: ['id'],
        supportedSyncModes: ['incremental'],
        emitsDeletes: true,
      });

      assert.throws(
        () =>
          new CopyConfiguration(stream, {
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
            cursorField,
          }).validateSelection(),
        {
          message: `Deduplication cursor ${cursorField} cannot order ${format} values`,
        },
      );
    }),
);

void test.each(['append', 'append_dedup'] as const, (destinationSyncMode) =>
  test(`an incremental copy refuses a cursor field its stream does not describe, in ${destinationSyncMode} mode`, () => {
    // A stream whose cursor field was dropped upstream since the copy chose it.
    const stream = new Stream({
      name: 'items',
      jsonSchema: { type: 'object', properties: { id: { type: 'string' } } },
      primaryKey: ['id'],
      supportedSyncModes: ['incremental'],
    });

    assert.throws(
      () =>
        new CopyConfiguration(stream, {
          syncMode: 'incremental',
          destinationSyncMode,
          cursorField: 'updatedAt',
        }).validateSelection(),
      { message: 'Stream items does not describe cursor field updatedAt' },
    );
  }),
);

type ReadContext = AsyncDisposable & { readonly id: number };

// One scripted extract step: a message to emit or an error to throw. A
// StreamStatus plays a connector that reports status itself, which only
// Source.read may do.
type Step = SourceMessage | StreamStatus | Error;

const idStream = (name: string) =>
  new Stream({
    name,
    jsonSchema: { type: 'object', properties: { id: { type: 'string' } } },
    sourceDefinedCursor: true,
    supportedSyncModes: ['full_refresh', 'incremental'],
  });

const record = (stream: string, id: string): SourceMessage => ({
  stream,
  data: { id },
});

const checkpoint = (stream: string, at: number): SourceMessage => ({
  type: 'STATE',
  stream,
  state: { at },
});

// A store of an upstream that a watch reads at each check: answer gives its
// version, or throws as a store that cannot be read does. It counts its reads
// and its disposals.
class UpstreamGauge extends Gauge<number> implements Disposable {
  readonly reads: number[] = [];
  readonly disposals: number[] = [];
  readonly #answer: () => number;

  constructor(answer: () => number) {
    super();
    this.#answer = answer;
  }

  protected async read(): Promise<number> {
    this.reads.push(this.reads.length);
    return this.#answer();
  }

  [Symbol.dispose](): void {
    this.disposals.push(this.disposals.length);
  }
}

class ContextSource extends LiveSource<ReadContext> {
  override coverage() {
    return { description: 'test', selection: {} };
  }

  readonly identity = 'context-test';
  readonly opened: number[] = [];
  readonly closed: number[] = [];
  readonly contextStreams: string[][] = [];
  readonly readers: { stream: string; context: number }[] = [];
  readonly left = idStream('left');
  readonly middle = idStream('middle');
  readonly right = idStream('right');
  protected readonly catalog = new Catalog([
    this.left,
    this.middle,
    this.right,
  ]);

  // A stream without a script emits one record naming the read context.
  readonly scripts: Readonly<Record<string, readonly Step[]>>;

  constructor(scripts: Readonly<Record<string, readonly Step[]>> = {}) {
    super();
    this.scripts = scripts;
  }

  protected override async open(
    streams: readonly Stream[],
    _signal: AbortSignal | undefined,
    _states: { get(stream: string): unknown },
  ): Promise<ReadContext> {
    const id = this.opened.length + 1;
    this.opened.push(id);
    this.contextStreams.push(streams.map((stream) => stream.name));
    return {
      id,
      [Symbol.asyncDispose]: async () => {
        this.closed.push(id);
      },
    };
  }

  // left and middle never change; right changes one time, after the first
  // check, as a store that one commit changes.
  override changeSignals(streams: readonly Stream[]): Iterable<ChangeSignal> {
    const unchanged = new UpstreamGauge(() => 0);
    const right: UpstreamGauge = new UpstreamGauge(() =>
      right.reads.length > 1 ? 1 : 0,
    );
    return streams.map((stream) => ({
      gauge: stream === this.right ? right : unchanged,
      streams: [stream],
      interval: 5,
      timeout: 5,
    }));
  }

  protected override async *extract(
    configuration: CopyConfiguration,
    _state: unknown,
    _partition: null,
    context: ReadContext,
  ): AsyncIterable<SourceMessage> {
    const stream = configuration.stream.name;
    this.readers.push({ stream, context: context.id });
    for (const step of this.scripts[stream] ?? [
      record(stream, `${stream}-${context.id}`),
    ]) {
      if (Error.isError(step)) throw step;
      // @ts-expect-error -- a scripted StreamStatus plays a connector that reports status itself, which Source.read must reject
      yield step;
    }
  }
}

class LockedSource extends ContextSource {
  readonly refusal: Error;

  constructor(refusal: Error) {
    super();
    this.refusal = refusal;
  }

  protected override async open(): Promise<ReadContext> {
    throw this.refusal;
  }
}

class NamedTarget extends Target {
  readonly name: string;

  constructor(name: string) {
    super();
    this.name = name;
  }
}

// Logs each step of the load protocol and keeps no rows, so these tests
// observe only what the engine asks of a destination.
class RecordingWriter extends Writer<'sqlite'> {
  readonly log: string[];
  readonly refusal?: Error;

  constructor(stream: Stream, log: string[], refusal?: Error) {
    super(stream);
    this.log = log;
    this.refusal = refusal;
  }

  async open(): Promise<Stage<'sqlite'>> {
    const { log, refusal } = this;
    log.push('open');
    return {
      fresh: false,
      reloading: false,
      complete: async () => {
        log.push('complete');
      },
      values: async function* () {},
      apply: async (operation: WriteOperation) => {
        log.push(
          operation.type === 'RECORD'
            ? `apply ${JSON.stringify(operation.data)}`
            : 'delete',
        );
      },
      // The rows commit before the checkpoint, as a store elsewhere than
      // the destination's database takes no write.
      commit: async (checkpoint) => {
        log.push('commit');
        if (refusal !== undefined) throw refusal;
        await checkpoint?.(undefined);
      },
      discard: async () => {
        log.push('discard');
      },
      [Symbol.asyncDispose]: async () => {
        log.push('close');
      },
    };
  }

  override async clear(): Promise<void> {
    this.log.push('clear');
  }
}

// The checkpoints of the copies that DrainingDestination loads, in a
// CheckpointStore over SQLite in memory. Triggers on the store's table call
// back into the test (checkpoint ADR 0018): each commit logs its state as
// "save <state>" and keeps the last committed state of each copy's partition
// as JSON in saved, by the copy's id (and the partition after it, for a
// partitioned stream); a reset forgets it. The database refuses each commit
// of a copy in refusing, and each claim once claims refuses.
class RecordingCheckpoints {
  readonly #database = open(':memory:');
  readonly store = new CheckpointStore(new SqliteDatabase(this.#database));
  readonly log: string[];
  readonly saved = new Map<string, string>();
  readonly refusing = new Map<string, Error>();
  claims: Error | undefined = undefined;

  constructor(log: string[]) {
    this.log = log;
    this.#database.function('claimed', () => {
      if (this.claims !== undefined) throw this.claims;
      return null;
    });
    this.#database.function('committed', (stream, partition, position) => {
      const copy = copyIn(stream);
      const refusal = this.refusing.get(copy);
      if (refusal !== undefined) throw refusal;
      const state = JSON.stringify(
        Reflect.get(Object(JSON.parse(String(position))), 'state'),
      );
      this.log.push(`save ${state}`);
      this.saved.set(savedKey(copy, partition), state);
      return null;
    });
    this.#database.function('reset', (stream, partition) => {
      this.saved.delete(savedKey(copyIn(stream), partition));
      return null;
    });
    // On SQLite a reset runs to its end before it returns (checkpoint ADR
    // 0020), so its provision made the store's tables for the triggers.
    void new ConsumerGroup('recording', this.store).reset({
      stream: 'recording',
    });
    this.#database.exec(`
        CREATE TRIGGER claimed BEFORE INSERT ON zukhruf_checkpoints
        BEGIN SELECT claimed(); END;
        CREATE TRIGGER committed AFTER UPDATE OF position ON zukhruf_checkpoints
        WHEN NEW.position IS NOT NULL
        BEGIN SELECT committed(NEW.stream, NEW.partition, NEW.position); END;
        CREATE TRIGGER reset AFTER UPDATE OF position ON zukhruf_checkpoints
        WHEN NEW.position IS NULL
        BEGIN SELECT reset(NEW.stream, NEW.partition); END;
    `);
  }
}

// The id of the copy whose checkpoint stream is stream.
function copyIn(stream: unknown): string {
  return String(Reflect.get(Object(JSON.parse(String(stream))), 'copy'));
}

function savedKey(copy: string, partition: unknown): string {
  return partition === '0' ? copy : `${copy} ${String(partition)}`;
}

class DrainingDestination extends Destination<NamedTarget, 'sqlite'> {
  readonly supportedDestinationSyncModes = Object.freeze([
    'overwrite',
    'append',
  ] as const);
  readonly log: string[] = [];
  readonly store = new RecordingCheckpoints(this.log);
  // Targets whose stage commit throws the mapped error.
  readonly refusing = new Map<string, Error>();

  override location(target: NamedTarget): string {
    return target.name;
  }

  override createWriter(
    configuration: CopyConfiguration,
    target: NamedTarget,
  ): RecordingWriter {
    this.validateConfiguration(configuration, target);
    return new RecordingWriter(
      configuration.stream,
      this.log,
      this.refusing.get(target.name),
    );
  }

  override async load(): Promise<Load<NamedTarget, 'sqlite'>> {
    return {
      checkpoints: this.store.store,
      prepare: (configuration, target) =>
        this.createWriter(configuration, target).open(),
      [Symbol.asyncDispose]: async () => {},
    };
  }

  override async checkpoints() {
    return {
      store: this.store.store,
      [Symbol.asyncDispose]: async () => {},
    };
  }

  // The datasets of these tests make no relation, so none has a lineage.
  lineage(): LineageStore {
    throw new Error('unexpected lineage');
  }

  override failureType(): FailureType {
    return 'system';
  }
}

const contextPipeline = (
  source: ContextSource,
  destination = new DrainingDestination(),
) =>
  new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(source.left, new NamedTarget('left')),
          new Copy(source.right, new NamedTarget('right')),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

test('one read per run covers every copy inside one source context, closed after the run', async () => {
  const source = new ContextSource();
  const pipeline = contextPipeline(source);

  await pipeline.run();
  await pipeline.run();

  assert.deepEqual(source.readers, [
    { stream: 'left', context: 1 },
    { stream: 'right', context: 1 },
    { stream: 'left', context: 2 },
    { stream: 'right', context: 2 },
  ]);
  assert.deepEqual(source.closed, [1, 2]);
  assert.deepEqual(source.contextStreams, [
    ['left', 'right'],
    ['left', 'right'],
  ]);
});

test('closing a read releases every active extract before its shared context', async () => {
  const released: string[] = [];
  class ClosingSource extends ContextSource {
    protected override readonly concurrency = 2;

    protected override async open(
      streams: readonly Stream[],
      signal: AbortSignal | undefined,
      states: { get(stream: string): unknown },
    ) {
      const context = await super.open(streams, signal, states);
      return {
        id: context.id,
        [Symbol.asyncDispose]: async () => {
          released.push('context');
          await context[Symbol.asyncDispose]();
        },
      };
    }

    protected override async *extract(configuration: CopyConfiguration) {
      const name = configuration.stream.name;
      try {
        yield record(name, `${name}-1`);
      } finally {
        released.push(name);
      }
    }
  }
  const source = new ClosingSource();
  const read = source.read(
    [source.left, source.right].map(
      (stream) =>
        new CopyConfiguration(stream, {
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
    ),
    await resumed({ left: null, right: null }),
    { clock: globalThis },
  );

  try {
    for await (const message of read) {
      if (message instanceof StreamStatus) continue;
      break;
    }
    assert.deepEqual(released.slice(0, -1).sort(), ['left', 'right']);
    assert.equal(released.at(-1), 'context');
  } finally {
    await read.return(undefined);
  }
});

test('a stream that fails outside its extract ends the read, also while another stream of the read waits for it', async (t) => {
  // right waits for what left would give it, as a routes stream waits for
  // its web stream, and stops only once its signal aborts.
  class WaitingSource extends ContextSource {
    protected override readonly concurrency = 2;

    protected override async *extract(
      configuration: CopyConfiguration,
      _state: unknown,
      _partition: null,
      _context: ReadContext,
      signal?: AbortSignal,
    ): AsyncIterable<SourceMessage> {
      await untilAborted(new Latch().wait(), signal);
      yield record(configuration.stream.name, 'never');
    }
  }
  const source = new WaitingSource();
  const read = source.read(
    [source.left, source.right].map(
      (stream) =>
        new CopyConfiguration(stream, {
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
    ),
    // Nothing tells what left resumes.
    await resumed({ right: null }),
    { clock: globalThis },
  );

  const outcome = await untilAborted(
    Array.fromAsync(read).then(
      () => 'ended without the failure',
      (error: unknown) => error,
    ),
    t.signal,
  );

  assert.ok(outcome instanceof TypeError, String(outcome));
  assert.equal(
    outcome.message,
    'A read of left needs what its extracts resume',
  );
});

test("a source's open reads the read's saved states, so a context can depend on a stream's checkpoint", async () => {
  const seen: unknown[] = [];
  class StatefulSource extends ContextSource {
    protected override async open(
      streams: readonly Stream[],
      signal: AbortSignal | undefined,
      states: { get(stream: string): unknown },
    ) {
      seen.push(await states.get('right'));
      return super.open(streams, signal, states);
    }
  }
  const source = new StatefulSource();
  const read = source.read(
    [source.left].map(
      (stream) =>
        new CopyConfiguration(stream, {
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
    ),
    await resumed({ left: null, right: { offset: 7 } }),
    { clock: globalThis },
  );

  await Array.fromAsync(read);

  assert.deepEqual(seen, [{ offset: 7 }]);
});

test('a failed copy does not stop later copies, and the run reports it at the end', async () => {
  const source = new ContextSource({ left: [new Error('left failed')] });
  const pipeline = contextPipeline(source);

  const error = await pipeline.run().then(
    () => assert.fail('run should report the failed copy'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof PipelineError, String(error));
  assert.match(error.message, /did not load completely: left: left failed/);
  assert.ok(Error.isError(error.cause));
  assert.equal(error.cause.message, 'left failed');
  assert.deepEqual(
    error.results.map(({ copy, count, failures }) => [
      copy.from.name,
      count,
      failures.map(({ partition }) => partition),
    ]),
    [
      ['left', 0, [null]],
      ['right', 1, []],
    ],
  );
  assert.deepEqual(source.readers, [
    { stream: 'left', context: 1 },
    { stream: 'right', context: 1 },
  ]);
  assert.deepEqual(source.closed, [1]);
});

// Reads one record per site, then a checkpoint naming the run; sites listed
// in down fail after emitting their record.
class Sites extends LiveSource {
  override coverage() {
    return { description: 'test', selection: {} };
  }

  readonly identity = 'sites';
  readonly down = new Set<string>();
  readonly received: [string, unknown][] = [];
  readonly pages = new Stream({
    name: 'pages',
    jsonSchema: {
      type: 'object',
      properties: { site: { type: 'string' }, run: { type: 'integer' } },
    },
    primaryKey: ['site'],
    partitionKey: ['site'],
    sourceDefinedCursor: true,
    supportedSyncModes: ['full_refresh', 'incremental'],
  });
  protected readonly catalog = new Catalog([this.pages]);
  run = 1;

  protected override async open() {
    return new AsyncDisposableStack();
  }

  // The sites that the source reads, as a host lists them.
  readonly sites = ['a', 'b', 'c'];

  protected override partitions() {
    return this.sites.map((site) => ({ site }));
  }

  // The sites never change after the first check.
  override changeSignals(streams: readonly Stream[]): ChangeSignal[] {
    return [
      { gauge: new UpstreamGauge(() => 0), streams, interval: 5, timeout: 5 },
    ];
  }

  protected override async *extract(
    _configuration: CopyConfiguration,
    state: unknown,
    partition: Partition | null,
  ) {
    const site = String(partition?.site);
    this.received.push([site, state]);
    yield { stream: 'pages', data: { site, run: this.run } };
    if (this.down.has(site)) throw new Error(`${site} is down`);
    yield { type: 'STATE' as const, stream: 'pages', state: { run: this.run } };
  }
}

test('each checkpoint commits its partition, and a failing partition keeps its last checkpoint while the others load', async () => {
  const source = new Sites();
  const destination = new DrainingDestination();
  const checkpoints = destination.store;
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(source.pages, new NamedTarget('pages'), {
            id: 'pages',
            syncMode: 'incremental',
            destinationSyncMode: 'append',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  source.down.add('b');

  const error = await pipeline.run().then(
    () => assert.fail('run should report the failed partition'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof PipelineError, String(error));
  assert.match(error.message, /pages \{"site":"b"\}: b is down/);
  const [result] = error.results;
  assert.equal(result?.count, 2);
  assert.deepEqual(
    result.failures.map(({ partition }) => partition),
    [{ site: 'b' }],
  );
  assert.deepEqual(destination.log, [
    'open',
    'apply {"site":"a","run":1}',
    'commit',
    'save {"run":1}',
    'apply {"site":"b","run":1}',
    'discard',
    'apply {"site":"c","run":1}',
    'commit',
    'save {"run":1}',
    'close',
  ]);

  source.down.clear();
  source.run = 2;
  source.received.length = 0;
  await pipeline.run();

  assert.deepEqual(source.received, [
    ['a', { run: 1 }],
    ['b', null],
    ['c', { run: 1 }],
  ]);
  assert.deepEqual(
    [...checkpoints.saved.values()],
    ['{"run":2}', '{"run":2}', '{"run":2}'],
  );
});

test('a full refresh commits once, and a failing partition commits nothing', async () => {
  const source = new Sites();
  const destination = new DrainingDestination();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [new Copy(source.pages, new NamedTarget('pages'))],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  await pipeline.run();
  assert.deepEqual(destination.log, [
    'open',
    'apply {"site":"a","run":1}',
    'apply {"site":"b","run":1}',
    'apply {"site":"c","run":1}',
    'commit',
    'close',
  ]);

  destination.log.length = 0;
  source.down.add('b');
  await assert.rejects(pipeline.run(), PipelineError);
  assert.deepEqual(destination.log, [
    'open',
    'apply {"site":"a","run":1}',
    'apply {"site":"b","run":1}',
    'discard',
    'close',
  ]);
});

// A run, or a watch until the test ends, of pipeline: each rejects with an
// escalated failure as itself (ADR 0037).
const ends = {
  run: (pipeline: Pipeline<NamedTarget>, _signal: AbortSignal) =>
    pipeline.run(),
  watch: (pipeline: Pipeline<NamedTarget>, signal: AbortSignal) =>
    Array.fromAsync(pipeline.watch({ signal })),
} as const;

test('a read whose extract throws an escalated failure rejects with it and gives no FAILED status for its stream, so the streams after it are never read', async () => {
  const escalated = new EscalatedFailure(new Error('a newer host runs'));
  const source = new ContextSource({ left: [escalated] });
  const read = source.read(
    [source.left, source.right].map(
      (stream) =>
        new CopyConfiguration(stream, {
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
    ),
    await resumed({ left: null, right: null }),
    { clock: globalThis },
  );
  const statuses: string[] = [];

  const error = await (async () => {
    for await (const message of read)
      if (message instanceof StreamStatus)
        statuses.push(`${message.stream} ${message.status}`);
  })().then(
    () => 'ended without the failure',
    (error: unknown) => error,
  );

  assert.equal(error, escalated);
  assert.deepEqual(
    { statuses, readers: source.readers },
    { statuses: ['left STARTED'], readers: [{ stream: 'left', context: 1 }] },
  );
});

void test.each(['run', 'watch'] as const, (mode) =>
  test(`a partition whose extract throws an escalated failure ends the read under a ${mode}: the ${mode} rejects with it, the partitions after it are never read, and the history records the pass cancelled, with no partition failed`, async (t) => {
    const escalated = new EscalatedFailure(new Error('a newer host runs'));
    class Deprecated extends Sites {
      protected override async *extract(
        configuration: CopyConfiguration,
        state: unknown,
        partition: Partition | null,
      ) {
        const site = String(partition?.site);
        if (site === 'b') {
          this.received.push([site, state]);
          throw escalated;
        }
        yield* super.extract(configuration, state, partition);
      }
    }
    const source = new Deprecated();
    const destination = new DrainingDestination();
    const history = new MemoryHistory();
    const pipeline = new Pipeline({
      clock: globalThis,
      history,
      connections: [
        new Connection({
          name: 'test',
          source,
          destination,
          steps: [
            new Copy(source.pages, new NamedTarget('pages'), {
              id: 'pages',
              syncMode: 'incremental',
              destinationSyncMode: 'append',
            }),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    });

    const error = await ends[mode](pipeline, t.signal).then(
      () => assert.fail(`the ${mode} reported no failure`),
      (error: unknown) => error,
    );

    assert.equal(error, escalated);
    assert.deepEqual(
      { received: source.received, history: history.log },
      {
        received: [
          ['a', null],
          ['b', null],
        ],
        history: ['begin test pages:test', 'finish test cancelled'],
      },
    );
  }),
);

void test.each(['run', 'watch'] as const, (mode) =>
  test(`a source that reports a stream FAILED with an escalated failure ends the read under a ${mode}: the ${mode} rejects with it and the stream after it is never read`, async (t) => {
    const escalated = new EscalatedFailure(new Error('a newer host runs'));
    // The source reports left's failure in a status, as a source that does
    // not throw the escalation would, then goes on to read right.
    class ReportingSource extends ContextSource {
      override async *read(
        catalog: readonly CopyConfiguration[],
        states: ReadonlyMap<string, readonly ResumedPartition[]>,
        options: SourceReadOptions,
      ): AsyncGenerator<ReadMessage> {
        yield new StreamStatus('left', 'STARTED');
        yield new StreamStatus('left', 'FAILED', null, escalated);
        yield* super.read(
          catalog.filter(({ stream }) => stream.name === 'right'),
          states,
          options,
        );
      }
    }
    const source = new ReportingSource();
    const pipeline = new Pipeline({
      clock: globalThis,
      history: new MemoryHistory(),
      connections: [
        new Connection({
          name: 'test',
          source,
          destination: new DrainingDestination(),
          steps: [source.left, source.right].map(
            (stream) => new Copy(stream, new NamedTarget(stream.name)),
          ),
        }),
      ],
      admission: new SemaphoreSlim(1),
    });

    const error = await ends[mode](pipeline, t.signal).then(
      () => assert.fail(`the ${mode} reported no failure`),
      (error: unknown) => error,
    );

    assert.equal(error, escalated);
    assert.deepEqual(source.readers, []);
  }),
);

test('a watch opens one read context per batch and holds none while idle', async (t) => {
  const source = new ContextSource();
  const pipeline = contextPipeline(source);
  const controller = new AbortController();
  const held: number[] = [];

  for await (const event of pipeline.watch({
    signal: AbortSignal.any([controller.signal, t.signal]),
  })) {
    if (event.kind !== 'pass') continue;
    held.push(source.opened.length - source.closed.length);
    if (held.length === 2) controller.abort();
  }

  assert.deepEqual(held, [0, 0]);
  assert.deepEqual(source.contextStreams, [['left', 'right'], ['right']]);
  assert.deepEqual(source.readers, [
    { stream: 'left', context: 1 },
    { stream: 'right', context: 1 },
    { stream: 'right', context: 2 },
  ]);
});

test('an empty full refresh still commits, so an overwrite clears its target', async () => {
  const source = new ContextSource({ left: [] });
  const destination = new DrainingDestination();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(source.left, new NamedTarget('left'), {
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  const results = await pipeline.run();

  assert.deepEqual(
    results.map(({ count, deleted }) => [count, deleted]),
    [[0, 0]],
  );
  assert.deepEqual(destination.log, ['open', 'commit', 'close']);
});

test('a read context that does not open fails every copy with its error, and nothing is read or committed', async () => {
  const refusal = new Error('upstream is locked');
  const source = new LockedSource(refusal);
  const destination = new DrainingDestination();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(source.left, new NamedTarget('left')),
          new Copy(source.right, new NamedTarget('right')),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  const error = await pipeline.run().then(
    () => assert.fail('run should report the unopened read'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof PipelineError, String(error));
  assert.equal(error.cause, refusal);
  assert.deepEqual(
    error.results.map(({ copy, count, failures }) => [
      copy.from.name,
      count,
      failures,
    ]),
    [
      ['left', 0, [{ partition: null, error: refusal, failureType: 'system' }]],
      [
        'right',
        0,
        [{ partition: null, error: refusal, failureType: 'system' }],
      ],
    ],
  );
  assert.deepEqual(source.readers, []);
  assert.deepEqual(destination.log, ['open', 'open', 'close', 'close']);
});

test('a connection that copies one stream twice is refused before anything is prepared or read', async () => {
  const source = new ContextSource();
  const destination = new DrainingDestination();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(source.left, new NamedTarget('left')),
          new Copy(source.left, new NamedTarget('left-again')),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  await assert.rejects(pipeline.run(), {
    name: 'TypeError',
    message: 'Connection test copies each stream once',
  });

  assert.deepEqual(source.opened, []);
  assert.deepEqual(destination.log, []);
});

test('the destination names the failure type of what it raised, and the source names the failure type of what it raised', async () => {
  // Every error is config to the destination and system to the source, so
  // each failure type shows which of the two the pipeline asked.
  class Strict extends DrainingDestination {
    override failureType(): FailureType {
      return 'config';
    }
  }
  const refusal = new Error('left target denies the login');
  const broken = new Error('right store broke');
  const source = new ContextSource({ right: [broken] });
  const destination = new Strict();
  destination.refusing.set('left', refusal);
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(source.left, new NamedTarget('left')),
          new Copy(source.right, new NamedTarget('right')),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  const error = await pipeline.run().then(
    () => assert.fail('run should report both failures'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof PipelineError, String(error));
  assert.deepEqual(
    error.results.map(({ copy, failures }) => [copy.from.name, failures]),
    [
      ['left', [{ partition: null, error: refusal, failureType: 'config' }]],
      ['right', [{ partition: null, error: broken, failureType: 'system' }]],
    ],
  );
});

test('a load that the destination cannot open fails every copy with the failure type that the destination names', async () => {
  const refusal = new Error('the warehouse needs row versions');
  class Unready extends DrainingDestination {
    override failureType(): FailureType {
      return 'config';
    }

    override async load(): Promise<Load<NamedTarget, 'sqlite'>> {
      throw refusal;
    }
  }
  const source = new ContextSource();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination: new Unready(),
        steps: [
          new Copy(source.left, new NamedTarget('left')),
          new Copy(source.right, new NamedTarget('right')),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  const error = await pipeline.run().then(
    () => assert.fail('run should report the unopened load'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof PipelineError, String(error));
  assert.deepEqual(
    error.results.map(({ copy, failures }) => [copy.from.name, failures]),
    [
      ['left', [{ partition: null, error: refusal, failureType: 'config' }]],
      ['right', [{ partition: null, error: refusal, failureType: 'config' }]],
    ],
  );
  assert.deepEqual(source.readers, []);
});

const incrementalPipeline = (
  source: ContextSource,
  destination: DrainingDestination,
) =>
  new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [source.left, source.right].map(
          (stream) =>
            new Copy(stream, new NamedTarget(stream.name), {
              id: stream.name,
              syncMode: 'incremental',
              destinationSyncMode: 'append',
            }),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

test('a stage that fails to commit fails only its stream: its later messages are ignored while the sibling commits and saves its checkpoint', async () => {
  const refusal = new Error('left target is read-only');
  const source = new ContextSource({
    left: [
      record('left', 'left-1'),
      checkpoint('left', 1),
      record('left', 'left-2'),
      checkpoint('left', 2),
    ],
    right: [record('right', 'right-1'), checkpoint('right', 1)],
  });
  const destination = new DrainingDestination();
  destination.refusing.set('left', refusal);
  const checkpoints = destination.store;
  const pipeline = incrementalPipeline(source, destination);

  const error = await pipeline.run().then(
    () => assert.fail('run should report the failed commit'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof PipelineError, String(error));
  assert.deepEqual(
    error.results.map(({ copy, count, failures }) => [
      copy.id,
      count,
      failures,
    ]),
    [
      ['left', 0, [{ partition: null, error: refusal, failureType: 'system' }]],
      ['right', 1, []],
    ],
  );
  assert.deepEqual(destination.log, [
    'open',
    'open',
    'apply {"id":"left-1"}',
    'commit',
    'close',
    'apply {"id":"right-1"}',
    'commit',
    'save {"at":1}',
    'close',
  ]);
  assert.deepEqual([...checkpoints.saved.keys()], ['right']);
});

test('a checkpoint that fails to save fails only its stream, which keeps what it committed, while the sibling loads', async () => {
  const refusal = new Error('checkpoint store is offline');
  const source = new ContextSource({
    left: [
      record('left', 'left-1'),
      checkpoint('left', 1),
      record('left', 'left-2'),
      checkpoint('left', 2),
    ],
    right: [record('right', 'right-1'), checkpoint('right', 1)],
  });
  const destination = new DrainingDestination();
  const checkpoints = destination.store;
  checkpoints.refusing.set('left', refusal);
  const pipeline = incrementalPipeline(source, destination);

  const error = await pipeline.run().then(
    () => assert.fail('run should report the unsaved checkpoint'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof PipelineError, String(error));
  const [left, right] = error.results;
  assert.equal(left?.count, 1);
  assert.equal(left.failures.length, 1);
  const failure = left.failures[0]?.error;
  assert.ok(Error.isError(failure), String(failure));
  assert.match(
    failure.message,
    /Checkpoint left was not saved after the destination committed/,
  );
  assert.equal(failure.cause, refusal);
  assert.deepEqual([right?.count, right?.failures], [1, []]);
  assert.deepEqual(destination.log, [
    'open',
    'open',
    'apply {"id":"left-1"}',
    'commit',
    'close',
    'apply {"id":"right-1"}',
    'commit',
    'save {"at":1}',
    'close',
  ]);
  assert.deepEqual([...checkpoints.saved.keys()], ['right']);
});

test('a checkpoint that fails to save after the destination committed its rows leaves the last saved checkpoint, so the next run replays the rows from it', async () => {
  class Resuming extends ContextSource {
    readonly resumed: unknown[] = [];

    protected override extract(
      configuration: CopyConfiguration,
      state: unknown,
      partition: null,
      context: ReadContext,
    ): AsyncIterable<SourceMessage> {
      if (configuration.stream === this.left) this.resumed.push(state);
      return super.extract(configuration, state, partition, context);
    }
  }
  const source = new Resuming({
    left: [record('left', 'left-1'), checkpoint('left', 1)],
    right: [],
  });
  const destination = new DrainingDestination();
  const refusal = new Error('store is offline');
  destination.store.refusing.set('left', refusal);
  const pipeline = incrementalPipeline(source, destination);
  const error = await pipeline.run().then(
    () => assert.fail('run should report the unsaved checkpoint'),
    (error: unknown) => error,
  );
  destination.store.refusing.delete('left');
  destination.log.length = 0;

  await pipeline.run();

  assert.ok(error instanceof PipelineError, String(error));
  const failure = error.results[0]?.failures[0]?.error;
  assert.ok(Error.isError(failure), String(failure));
  assert.match(
    failure.message,
    /Checkpoint left was not saved after the destination committed/,
  );
  assert.equal(failure.cause, refusal);
  assert.deepEqual(source.resumed, [null, null]);
  assert.deepEqual(destination.log, [
    'open',
    'open',
    'apply {"id":"left-1"}',
    'commit',
    'save {"at":1}',
    'close',
    'commit',
    'close',
  ]);
  assert.equal(destination.store.saved.get('left'), '{"at":1}');
});

test('under a watch, a copy that a newer run of its checkpoint fenced is yielded cancelled with CheckpointFencedError and not loaded again by the retry of a system failure', async () => {
  // The monotonic clock of the watch, which the test moves past any retry.
  let monotonic = 0;
  const clock = {
    Date: globalThis.Date,
    performance: { now: () => monotonic },
    setTimeout: globalThis.setTimeout,
    clearTimeout: globalThis.clearTimeout,
  };
  const destination = new DrainingDestination();
  // The first extract of left runs another pipeline of the same copy, whose
  // claim fences the watch's, before it emits its checkpoint.
  class Fencing extends ContextSource {
    extracts = 0;
    // The version of right, which the test moves; left never changes.
    version = 0;

    override changeSignals(streams: readonly Stream[]): Iterable<ChangeSignal> {
      return streams.map((stream) => ({
        gauge: new UpstreamGauge(() =>
          stream.name === this.right.name ? this.version : 0,
        ),
        streams: [stream],
        interval: 5,
        timeout: 60_000,
      }));
    }

    protected override async *extract(
      configuration: CopyConfiguration,
      state: unknown,
      partition: null,
      context: ReadContext,
    ): AsyncGenerator<SourceMessage> {
      if (configuration.stream === this.left && ++this.extracts === 1) {
        yield record('left', 'left-1');
        await incrementalPipeline(this, destination).run();
      }
      yield* super.extract(configuration, state, partition, context);
    }
  }
  const source = new Fencing({
    left: [checkpoint('left', 1)],
    right: [checkpoint('right', 1)],
  });
  const pipeline = new Pipeline({
    clock,
    history: new MemoryHistory(),
    connections: incrementalPipeline(source, destination).connections,
    admission: new SemaphoreSlim(1),
  });
  const controller = new AbortController();
  const watching = pipeline.watch({ signal: controller.signal });
  try {
    const first = await watching.next();
    monotonic += 3_600_000;
    // A retry of left would be due now, so the pass that loads right would
    // load left too, or come after a pass of left.
    source.version += 1;
    const second = await watching.next();

    assert.ok(!first.done);
    const pass = first.value;
    assert.strictEqual(pass.kind, 'pass');
    const [left] = pass.outcomes;
    assert.equal(left?.copy.from.name, source.left.name);
    assert.equal(left.cancelled, true);
    assert.ok(
      left.failures[0]?.error instanceof CheckpointFencedError,
      String(left.failures[0]?.error),
    );
    assert.ok(!second.done);
    const next = second.value;
    assert.strictEqual(next.kind, 'pass');
    const [right, ...others] = next.outcomes;
    assert.equal(right?.copy.from.name, source.right.name);
    assert.deepEqual(others, []);
    assert.equal(source.extracts, 2);
  } finally {
    controller.abort();
    await watching.return(undefined);
  }
});

test('the destination names the failure type of a save that its checkpoints refused, and the source names the failure type of what it raised', async () => {
  // Every error is config to the destination and system to the source, so
  // each failure type shows which of the two the pipeline asked.
  class Strict extends DrainingDestination {
    override failureType(): FailureType {
      return 'config';
    }
  }
  const refusal = new Error('the login may not write the checkpoints');
  const broken = new Error('right store broke');
  const source = new ContextSource({
    left: [record('left', 'left-1'), checkpoint('left', 1)],
    right: [broken],
  });
  const destination = new Strict();
  destination.store.refusing.set('left', refusal);

  const error = await incrementalPipeline(source, destination)
    .run()
    .then(
      () => assert.fail('run should report both failures'),
      (error: unknown) => error,
    );

  assert.ok(error instanceof PipelineError, String(error));
  assert.deepEqual(
    error.results.map(({ copy, failures }) => [
      copy.id,
      failures.map(({ failureType }) => failureType),
    ]),
    [
      ['left', ['config']],
      ['right', ['system']],
    ],
  );
  const unsaved = error.results[0]?.failures[0]?.error;
  assert.ok(Error.isError(unsaved), String(unsaved));
  assert.match(unsaved.message, /Checkpoint left was not saved/);
  assert.equal(unsaved.cause, refusal);
  assert.equal(error.results[1]?.failures[0]?.error, broken);
});

test('checkpoints that cannot be claimed fail every copy with the failure type that the destination names, before the source reads', async () => {
  const refusal = new Error('the login may not create the checkpoint table');
  class Unready extends DrainingDestination {
    override failureType(): FailureType {
      return 'config';
    }
  }
  const source = new ContextSource();
  const destination = new Unready();
  destination.store.claims = refusal;

  const error = await incrementalPipeline(source, destination)
    .run()
    .then(
      () => assert.fail('run should report the unopened checkpoints'),
      (error: unknown) => error,
    );

  assert.ok(error instanceof PipelineError, String(error));
  assert.deepEqual(
    error.results.map(({ copy, failures }) => [copy.id, failures]),
    [
      ['left', [{ partition: null, error: refusal, failureType: 'config' }]],
      ['right', [{ partition: null, error: refusal, failureType: 'config' }]],
    ],
  );
  assert.deepEqual(source.readers, []);
});

test('a checkpoint whose state has a lone surrogate fails its stream before anything since the last one commits', async () => {
  const source = new ContextSource({
    left: [
      record('left', 'left-1'),
      checkpoint('left', 1),
      record('left', 'left-2'),
      { type: 'STATE', stream: 'left', state: { cursor: 'cut \uD83D' } },
    ],
    right: [record('right', 'right-1'), checkpoint('right', 1)],
  });
  const destination = new DrainingDestination();
  const checkpoints = destination.store;
  const pipeline = incrementalPipeline(source, destination);

  const error = await pipeline.run().then(
    () => assert.fail('run should refuse the malformed state'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof PipelineError, String(error));
  assert.deepEqual(
    error.results.map(({ copy, count, failures }) => [
      copy.from.name,
      count,
      failures.map(({ error }) => String(error)),
    ]),
    [
      [
        'left',
        1,
        ['TypeError: Checkpoint state field cursor has a lone surrogate'],
      ],
      ['right', 1, []],
    ],
  );
  assert.deepEqual(
    [...checkpoints.saved],
    [
      ['left', '{"at":1}'],
      ['right', '{"at":1}'],
    ],
  );
});

test('a checkpoint whose state JSON would not carry exactly fails its stream before anything since the last one commits', async () => {
  const symbol = Symbol('cursor');
  // Each loses or changes something on its way through JSON.
  const states: Record<string, unknown> = {
    'an undefined field': { cursor: undefined },
    'a NaN': { cursor: Number.NaN },
    'a negative zero': { cursor: -0 },
    'a Date': { cursor: new Date(0) },
    'a Map': { cursor: new Map([['page', 1]]) },
    // Index 1 of two is never set.
    'a hole in an array': { pages: Object.assign(new Array(2), [1]) },
    'a named field on an array': { pages: Object.assign([1], { last: 1 }) },
    'an object with no prototype': { __proto__: null, cursor: 1 },
    'a symbol key': { cursor: 1, [symbol]: 1 },
  };

  for (const [kind, state] of Object.entries(states)) {
    const source = new ContextSource({
      left: [
        record('left', 'left-1'),
        checkpoint('left', 1),
        record('left', 'left-2'),
        { type: 'STATE', stream: 'left', state },
      ],
      right: [record('right', 'right-1'), checkpoint('right', 1)],
    });
    const destination = new DrainingDestination();
    const checkpoints = destination.store;
    const pipeline = incrementalPipeline(source, destination);

    const error = await pipeline.run().then(
      () => assert.fail(`run should refuse a state with ${kind}`),
      (error: unknown) => error,
    );

    assert.ok(error instanceof PipelineError, String(error));
    assert.deepEqual(
      error.results.map(({ copy, count, failures }) => [
        copy.from.name,
        count,
        failures.map(({ error }) => String(error)),
      ]),
      [
        [
          'left',
          1,
          ['TypeError: Checkpoint state must be losslessly JSON serializable'],
        ],
        ['right', 1, []],
      ],
      kind,
    );
    assert.deepEqual(
      [...checkpoints.saved],
      [
        ['left', '{"at":1}'],
        ['right', '{"at":1}'],
      ],
      kind,
    );
  }
});

test("an extract that emits another stream's message fails only its own stream, and the sibling's target never sees it", async () => {
  const source = new ContextSource({
    middle: [record('right', 'stray'), record('middle', 'middle-1')],
  });
  const destination = new DrainingDestination();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [source.left, source.middle, source.right].map(
          (stream) => new Copy(stream, new NamedTarget(stream.name)),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  const error = await pipeline.run().then(
    () => assert.fail('run should report the stray message'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof PipelineError, String(error));
  assert.deepEqual(
    error.results.map(({ copy, count, failures }) => [
      copy.from.name,
      count,
      failures.map(({ error }) => String(error)),
    ]),
    [
      ['left', 1, []],
      ['middle', 0, ['TypeError: Extract for middle emitted right']],
      ['right', 1, []],
    ],
  );
  assert.deepEqual(destination.log, [
    'open',
    'open',
    'open',
    'apply {"id":"left-1"}',
    'commit',
    'close',
    'discard',
    'close',
    'apply {"id":"right-1"}',
    'commit',
    'close',
  ]);
});

test('a read that breaks fails every stream it had not ended, while a stream that ended keeps its commit', async () => {
  // The read itself fails between streams, outside any one stream's extract.
  class BreakingSource extends ContextSource {
    override async *read(
      catalog: readonly CopyConfiguration[],
      states: ReadonlyMap<string, readonly ResumedPartition[]>,
      options: SourceReadOptions,
    ): AsyncGenerator<ReadMessage> {
      for await (const message of super.read(catalog, states, options)) {
        yield message;
        if (message instanceof StreamStatus && message.stream === 'middle')
          throw new Error('read broke');
      }
    }
  }
  const source = new BreakingSource();
  const destination = new DrainingDestination();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [source.left, source.middle, source.right].map(
          (stream) => new Copy(stream, new NamedTarget(stream.name)),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  const error = await pipeline.run().then(
    () => assert.fail('run should report the broken read'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof PipelineError, String(error));
  assert.deepEqual(
    error.results.map(({ copy, count, failures }) => [
      copy.from.name,
      count,
      failures.map(({ error }) => String(error)),
    ]),
    [
      ['left', 1, []],
      ['middle', 0, ['Error: read broke']],
      ['right', 0, ['Error: read broke']],
    ],
  );
  assert.deepEqual(source.readers, [{ stream: 'left', context: 1 }]);
  assert.deepEqual(source.closed, [1]);
  assert.deepEqual(destination.log, [
    'open',
    'open',
    'open',
    'apply {"id":"left-1"}',
    'commit',
    'close',
    'close',
    'close',
  ]);
});

test('a connector that reports its own stream status fails that stream, not its sibling', async () => {
  const source = new ContextSource({
    left: [record('left', 'left-1'), new StreamStatus('left', 'ENDED')],
  });
  const destination = new DrainingDestination();
  const pipeline = contextPipeline(source, destination);

  const error = await pipeline.run().then(
    () => assert.fail('run should report the misbehaving connector'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof PipelineError, String(error));
  const [left, right] = error.results;
  assert.equal(left?.count, 0);
  assert.equal(left.failures.length, 1);
  const failure = left.failures[0];
  assert.equal(failure?.partition, null);
  assert.ok(failure.error instanceof TypeError, String(failure.error));
  assert.match(
    failure.error.message,
    /Only Source\.read reports stream status/,
  );
  assert.deepEqual([right?.count, right?.failures], [1, []]);
  assert.deepEqual(destination.log, [
    'open',
    'open',
    'apply {"id":"left-1"}',
    'discard',
    'close',
    'apply {"id":"right-1"}',
    'commit',
    'close',
  ]);
});

// Keeps each pass as it is recorded, so tests see what readers of sync history would.
class MemoryHistory extends SyncHistory<NamedTarget> {
  readonly log: string[] = [];
  readonly #finished = new Map<string, Latch>();

  // The tests that use it read passes; checks and installs are the SQLite and
  // Postgres histories' tests.
  protected override async recordChecks(): Promise<void> {}

  override async install(): Promise<void> {}

  // It keeps its records in memory, which no outage takes away, so an error
  // of it is a refusal that a test wrote.
  override failureType(): FailureType {
    return 'config';
  }

  finished(connection: string): Promise<void> {
    return this.#pass(connection).wait();
  }

  override async begin(
    connection: Connection<NamedTarget>,
    copies: readonly DeclaredCopy<NamedTarget>[],
  ): Promise<RecordedPass<NamedTarget>> {
    this.log.push(
      `begin ${connection.name} ${copies.map((declared) => `${declared.copy.from.name}:${'coverage' in declared ? declared.coverage.description : 'undescribed'}`).join(',')}`,
    );
    return {
      finish: async (outcomes) => {
        this.log.push(`finish ${connection.name} ${passStatus(outcomes)}`);
        this.#pass(connection.name).open();
      },
      fail: async (error) => {
        this.log.push(
          `fail ${connection.name} ${Error.isError(error) ? error.message : String(error)}`,
        );
      },
      [Symbol.asyncDispose]: async () => {},
    };
  }

  #pass(connection: string): Latch {
    return this.#finished.getOrInsertComputed(connection, () => new Latch());
  }
}

const leftOnly = (name: string, source: ContextSource) =>
  new Connection({
    name,
    source,
    destination: new DrainingDestination(),
    steps: [new Copy(source.left, new NamedTarget(`${name}-left`))],
  });

// A source whose streams never change after the first check, so it keeps
// watching until the watch stops it.
class Watching extends ContextSource {
  override changeSignals(streams: readonly Stream[]): ChangeSignal[] {
    return [
      { gauge: new UpstreamGauge(() => 0), streams, interval: 5, timeout: 5 },
    ];
  }
}

// A source whose change signal fails once its first pass began, for a reason
// only the user can fix. Not the default, so a test sees what the source
// decided.
class Lost extends ContextSource {
  override changeSignals(streams: readonly Stream[]): ChangeSignal[] {
    const lost: UpstreamGauge = new UpstreamGauge(() => {
      if (lost.reads.length > 1) throw new Error('left store lost');
      return 0;
    });
    return [{ gauge: lost, streams, interval: 5, timeout: 5 }];
  }

  override failureType(): FailureType {
    return 'config';
  }
}

test('one connection failing leaves the others loaded, and every pass is recorded', async () => {
  const history = new MemoryHistory();
  const pipeline = new Pipeline({
    clock: globalThis,
    history,
    connections: [
      leftOnly('steady', new ContextSource()),
      leftOnly(
        'broken',
        new ContextSource({ left: [new Error('upstream down')] }),
      ),
    ],
    admission: new SemaphoreSlim(2),
  });

  const error = await pipeline.run().then(
    () => assert.fail('the broken connection must fail the run'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof PipelineError);
  assert.deepEqual(
    error.results.map(({ copy, count, failures }: CopyOutcome<NamedTarget>) => [
      copy.to.name,
      count,
      failures.length,
    ]),
    [
      ['steady-left', 1, 0],
      ['broken-left', 0, 1],
    ],
  );
  assert.match(error.message, /left: upstream down/);
  assert.deepEqual(history.log.toSorted(), [
    'begin broken left:test',
    'begin steady left:test',
    'finish broken failed',
    'finish steady succeeded',
  ]);
});

test('copies that failed with the same message name that message once, with each copy it failed, in the run error and the recorded pass', async () => {
  const denied =
    'Turn on node in System Settings › Privacy & Security › Full Disk Access.';
  const source = new ContextSource({
    left: [new Error(denied)],
    middle: [new Error('The store is corrupt.')],
    right: [new Error(denied)],
  });
  const recorded: (string | null)[] = [];
  class ErrorHistory extends MemoryHistory {
    override async begin(
      connection: Connection<NamedTarget>,
      copies: readonly DeclaredCopy<NamedTarget>[],
    ): Promise<RecordedPass<NamedTarget>> {
      const pass = await super.begin(connection, copies);
      return {
        ...pass,
        finish: async (outcomes, upstream, at) => {
          recorded.push(passError(outcomes));
          await pass.finish(outcomes, upstream, at);
        },
      };
    }
  }
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new ErrorHistory(),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination: new DrainingDestination(),
        steps: [source.left, source.middle, source.right].map(
          (stream) => new Copy(stream, new NamedTarget(stream.name)),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  const error = await pipeline.run().then(
    () => assert.fail('run should report the failed copies'),
    (error: unknown) => error,
  );

  const message = `The following copies did not load completely: left, right: ${denied}; middle: The store is corrupt.`;
  assert.ok(error instanceof PipelineError, String(error));
  assert.equal(error.message, message);
  assert.deepEqual(recorded, [message]);
  assert.deepEqual(
    error.results.map(({ copy, failures }) => [
      copy.from.name,
      failures.map((failure) => errorMessage(failure.error)),
    ]),
    [
      ['left', [denied]],
      ['middle', ['The store is corrupt.']],
      ['right', [denied]],
    ],
  );
});

test('a run its signal stops keeps each commit and checkpoint, drops what was staged, is recorded cancelled and rejects with the reason, which the extract sees', async () => {
  const waiting = new Latch();
  const seen: unknown[] = [];
  class Waiting extends ContextSource {
    protected override async *extract(
      configuration: CopyConfiguration,
      _state: unknown,
      _partition: null,
      _context: ReadContext,
      signal?: AbortSignal,
    ) {
      const stream = configuration.stream.name;
      yield record(stream, 'committed');
      yield checkpoint(stream, 1);
      yield record(stream, 'staged');
      waiting.open();
      await new Promise((resolve) =>
        signal?.addEventListener('abort', resolve, { once: true }),
      );
      seen.push(signal?.reason);
    }
  }
  const source = new Waiting();
  const destination = new DrainingDestination();
  const history = new MemoryHistory();
  const pipeline = new Pipeline({
    clock: globalThis,
    history,
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(source.left, new NamedTarget('left'), {
            id: 'left',
            syncMode: 'incremental',
            destinationSyncMode: 'append',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const controller = new AbortController();
  const reason = new Error('the user removed this connector');

  const run = pipeline.run({ signal: controller.signal });
  await waiting.wait();
  controller.abort(reason);
  const error = await run.then(
    () => assert.fail('a cancelled run must reject'),
    (error: unknown) => error,
  );

  assert.equal(error, reason);
  assert.deepEqual(seen, [reason]);
  assert.deepEqual(destination.log, [
    'open',
    'apply {"id":"committed"}',
    'commit',
    'save {"at":1}',
    'apply {"id":"staged"}',
    'close',
  ]);
  assert.deepEqual(history.log, [
    'begin test left:test',
    'finish test cancelled',
  ]);
  assert.deepEqual(source.closed, [1]);
});

test('a run its signal stops while it prepares a copy prepares no other copy, reads nothing, is recorded cancelled and rejects with the reason', async () => {
  const controller = new AbortController();
  const reason = new Error('the host stops');
  class Stopping extends DrainingDestination {
    override async load() {
      const load = await super.load();
      return {
        ...load,
        prepare: (...copy: Parameters<typeof load.prepare>) => {
          controller.abort(reason);
          return load.prepare(...copy);
        },
      };
    }
  }
  const source = new ContextSource();
  const destination = new Stopping();
  const history = new MemoryHistory();
  const pipeline = new Pipeline({
    clock: globalThis,
    history,
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [source.left, source.middle, source.right].map(
          (stream) => new Copy(stream, new NamedTarget(stream.name)),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  await assert.rejects(
    pipeline.run({ signal: controller.signal }),
    (error) => error === reason,
  );

  assert.deepEqual(destination.log, ['open', 'close']);
  assert.deepEqual(source.readers, []);
  assert.deepEqual(history.log, [
    'begin test left:test,middle:test,right:test',
    'finish test cancelled',
  ]);
});

test('a run its signal stops while it opens its load claims no copy and prepares none', async () => {
  const controller = new AbortController();
  const reason = new Error('the host stops');
  const pages = (name: string) =>
    new Stream({
      name,
      jsonSchema: { type: 'object', properties: { site: { type: 'string' } } },
      primaryKey: ['site'],
      partitionKey: ['site'],
      supportedSyncModes: ['full_refresh'],
    });
  // The pipeline asks for the partitions of a stream when it claims its copy.
  class Listing extends LiveSource<AsyncDisposableStack> {
    readonly identity = 'listing-test';
    readonly first = pages('first');
    readonly second = pages('second');
    protected readonly catalog = new Catalog([this.first, this.second]);

    override coverage() {
      return { description: 'test', selection: {} };
    }

    override changeSignals() {
      return [];
    }

    protected override async open() {
      return new AsyncDisposableStack();
    }

    protected override partitions(stream: Stream) {
      destination.log.push(`partitions ${stream.name}`);
      return [{ site: 'a' }];
    }

    protected override async *extract(): AsyncIterable<SourceMessage> {}
  }
  class Stopping extends DrainingDestination {
    override async load() {
      this.log.push('load');
      controller.abort(reason);
      return super.load();
    }
  }
  const source = new Listing();
  const destination = new Stopping();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [source.first, source.second].map(
          (stream) => new Copy(stream, new NamedTarget(stream.name)),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  await assert.rejects(
    pipeline.run({ signal: controller.signal }),
    (error) => error === reason,
  );

  assert.deepEqual(destination.log.slice(destination.log.indexOf('load')), [
    'load',
  ]);
});

test("connections read side by side, so one connection's pass never waits for another's", async (t) => {
  const history = new MemoryHistory();
  class Slow extends ContextSource {
    protected override async *extract(
      configuration: CopyConfiguration,
      state: unknown,
      partition: null,
      context: ReadContext,
    ) {
      await untilAborted(history.finished('fast'), t.signal);
      yield* super.extract(configuration, state, partition, context);
    }
  }
  const pipeline = new Pipeline({
    clock: globalThis,
    history,
    connections: [
      leftOnly('slow', new Slow()),
      leftOnly('fast', new ContextSource()),
    ],
    admission: new SemaphoreSlim(2),
  });

  const results = await pipeline.run();

  assert.deepEqual(
    results.map(({ copy, count }) => [copy.to.name, count]),
    [
      ['slow-left', 1],
      ['fast-left', 1],
    ],
  );
  assert.deepEqual(history.log.slice(-2), [
    'finish fast succeeded',
    'finish slow succeeded',
  ]);
});

// A source that counts the reads of every source that shares its count, as
// they run at the same time. Each read holds its place for a macrotask, so a
// read that could run beside it starts first. Its left stream changes at each
// check, so a watch loads it again and again.
class Counted extends ContextSource {
  readonly #reads: { now: number; most: number };

  constructor(reads: { now: number; most: number }) {
    super();
    this.#reads = reads;
  }

  override changeSignals(streams: readonly Stream[]): ChangeSignal[] {
    const changing: UpstreamGauge = new UpstreamGauge(
      () => changing.reads.length,
    );
    return [{ gauge: changing, streams, interval: 5, timeout: 5 }];
  }

  protected override async *extract(
    configuration: CopyConfiguration,
    state: unknown,
    partition: null,
    context: ReadContext,
  ) {
    this.#reads.now += 1;
    this.#reads.most = Math.max(this.#reads.most, this.#reads.now);
    try {
      await setImmediate();
      yield* super.extract(configuration, state, partition, context);
    } finally {
      this.#reads.now -= 1;
    }
  }
}

test('an admission of one permit runs the passes of three connections one at a time, in the order they came, and each loads', async () => {
  const reads = { now: 0, most: 0 };
  const history = new MemoryHistory();
  const pipeline = new Pipeline({
    clock: globalThis,
    history,
    connections: ['first', 'second', 'third'].map((name) =>
      leftOnly(name, new Counted(reads)),
    ),
    admission: new SemaphoreSlim(1),
  });

  const results = await pipeline.run();

  assert.equal(reads.most, 1);
  assert.deepEqual(history.log, [
    'begin first left:test',
    'finish first succeeded',
    'begin second left:test',
    'finish second succeeded',
    'begin third left:test',
    'finish third succeeded',
  ]);
  assert.deepEqual(
    results.map(({ copy, count }) => [copy.to.name, count]),
    [
      ['first-left', 1],
      ['second-left', 1],
      ['third-left', 1],
    ],
  );
});

test('two pipelines that share one admission of one permit never run their passes at the same time', async () => {
  const reads = { now: 0, most: 0 };
  const history = new MemoryHistory();
  const admission = new SemaphoreSlim(1);
  const pipelines = ['first', 'second'].map(
    (name) =>
      new Pipeline({
        clock: globalThis,
        history,
        connections: [leftOnly(name, new Counted(reads))],
        admission,
      }),
  );

  const results = await Promise.all(
    pipelines.map((pipeline) => pipeline.run()),
  );

  assert.equal(reads.most, 1);
  assert.deepEqual(history.log, [
    'begin first left:test',
    'finish first succeeded',
    'begin second left:test',
    'finish second succeeded',
  ]);
  assert.deepEqual(
    results.flat().map(({ copy, count }) => [copy.to.name, count]),
    [
      ['first-left', 1],
      ['second-left', 1],
    ],
  );
});

test('a run whose signal stops while a pass waits for its permit rejects with the reason, and the waiting pass begins no attempt and reads nothing', async () => {
  const reading = new Latch();
  class Holding extends ContextSource {
    protected override async *extract(
      configuration: CopyConfiguration,
      _state: unknown,
      _partition: null,
      _context: ReadContext,
      signal?: AbortSignal,
    ) {
      yield record(configuration.stream.name, 'held');
      reading.open();
      await new Promise((resolve) =>
        signal?.addEventListener('abort', resolve, { once: true }),
      );
    }
  }
  const waiting = new ContextSource();
  const history = new MemoryHistory();
  const pipeline = new Pipeline({
    clock: globalThis,
    history,
    connections: [
      leftOnly('holding', new Holding()),
      leftOnly('waiting', waiting),
    ],
    admission: new SemaphoreSlim(1),
  });
  const controller = new AbortController();
  const reason = new Error('the host stops');

  const run = pipeline.run({ signal: controller.signal });
  await reading.wait();
  controller.abort(reason);
  const error = await run.then(
    () => assert.fail('a stopped run must reject'),
    (error: unknown) => error,
  );

  assert.equal(error, reason);
  assert.deepEqual(history.log, [
    'begin holding left:test',
    'finish holding cancelled',
  ]);
  assert.deepEqual(waiting.opened, []);
});

test('an escalated failure of a pass ends the wait of a later pass for its permit: the run rejects with it, and the waiting pass begins no attempt', async () => {
  const escalated = new EscalatedFailure(new Error('a newer host runs'));
  const last = new ContextSource();
  const history = new MemoryHistory();
  const pipeline = new Pipeline({
    clock: globalThis,
    history,
    connections: [
      leftOnly('escalating', new ContextSource({ left: [escalated] })),
      // Takes the permit that the escalating pass gives back, and holds it
      // for a macrotask.
      leftOnly('next', new Counted({ now: 0, most: 0 })),
      leftOnly('last', last),
    ],
    admission: new SemaphoreSlim(1),
  });

  const error = await pipeline.run().then(
    () => assert.fail('an escalated failure must reject the run'),
    (error: unknown) => error,
  );

  assert.equal(error, escalated);
  assert.deepEqual(
    history.log.filter((entry) => entry.includes(' last ')),
    [],
  );
  assert.deepEqual(last.opened, []);
});

test('a watch that stops while a pass waits for its permit ends with no error, and the waiting pass begins no attempt and reads nothing', async () => {
  // An admission that says when a pass waits in its line.
  class Line extends SemaphoreSlim {
    readonly joined = new Latch();

    override acquire(options: AcquireOptions): Promise<Disposable> {
      const permit = super.acquire(options);
      this.joined.open();
      return permit;
    }
  }
  const waiting = new ContextSource();
  const history = new MemoryHistory();
  const admission = new Line(1);
  const pipeline = new Pipeline({
    clock: globalThis,
    history,
    connections: [leftOnly('waiting', waiting)],
    admission,
  });
  const controller = new AbortController();
  using _held = admission.tryAcquire();

  const watching = Array.fromAsync(
    pipeline.watch({ signal: controller.signal }),
  );
  await admission.joined.wait();
  // From a macrotask, so the stop comes while the pass waits.
  await setImmediate();
  controller.abort(new Error('the host stops'));
  const events = await watching;

  assert.deepEqual(events, []);
  assert.deepEqual(history.log, []);
  assert.deepEqual(waiting.opened, []);
});

test('a watch with an admission of one permit keeps loading both of its connections, one pass at a time', async (t) => {
  const reads = { now: 0, most: 0 };
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: ['first', 'second'].map((name) =>
      leftOnly(name, new Counted(reads)),
    ),
    admission: new SemaphoreSlim(1),
  });
  const controller = new AbortController();
  const passes = new Map<string, number>();

  for await (const event of pipeline.watch({
    // A connection that never loads again ends the watch here, so the
    // assertion fails.
    signal: AbortSignal.any([controller.signal, t.signal]),
  })) {
    if (event.kind !== 'pass') continue;
    const { name } = event.connection;
    passes.set(name, (passes.get(name) ?? 0) + 1);
    if ([...passes.values()].filter((count) => count >= 3).length === 2)
      controller.abort();
  }

  assert.equal(reads.most, 1);
  assert.ok((passes.get('first') ?? 0) >= 3, JSON.stringify([...passes]));
  assert.ok((passes.get('second') ?? 0) >= 3, JSON.stringify([...passes]));
});

// What the pass channels publish of connection while the returned object is in
// scope. The channels are process-wide and the tests of one file run at the
// same time, so a listener matches its own connection object, not a name.
function listen(connection: PassStarted['connection']) {
  const heard: (PassStarted | CopyProgress | PassFinished | PassFailed)[] = [];
  const hear = (message: unknown) => {
    if (
      (message instanceof PassStarted ||
        message instanceof CopyProgress ||
        message instanceof PassFinished ||
        message instanceof PassFailed) &&
      message.connection === connection
    )
      heard.push(message);
  };
  const channels = Object.values(passChannels);
  for (const channel of channels) channel.subscribe(hear);
  return {
    heard,
    [Symbol.dispose]() {
      for (const channel of channels) channel.unsubscribe(hear);
    },
  };
}

test("a pass publishes each copy's progress: what the source emitted, what committed, and how it ended", async () => {
  const source = new ContextSource({
    left: [record('left', 'a'), record('left', 'b')],
    right: [record('right', 'x'), new Error('right lost')],
  });
  const connection = new Connection({
    name: 'test',
    source,
    destination: new DrainingDestination(),
    steps: [
      new Copy(source.left, new NamedTarget('left')),
      new Copy(source.right, new NamedTarget('right')),
    ],
  });
  using listened = listen(connection);
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [connection],
    admission: new SemaphoreSlim(1),
  });

  await assert.rejects(pipeline.run(), PipelineError);

  const progress = listened.heard.flatMap((message) =>
    message instanceof CopyProgress
      ? [
          `${message.copy.from.name} ${message.status} emitted ${message.emitted.count} committed ${message.committed.count}`,
        ]
      : [],
  );
  assert.deepEqual(
    progress.filter((entry) => entry.startsWith('left')),
    [
      'left running emitted 0 committed 0',
      'left running emitted 1 committed 0',
      'left running emitted 2 committed 0',
      'left running emitted 2 committed 2',
      'left complete emitted 2 committed 2',
    ],
  );
  assert.deepEqual(
    progress.filter((entry) => entry.startsWith('right')),
    [
      'right running emitted 0 committed 0',
      'right running emitted 1 committed 0',
      'right running emitted 1 committed 0',
      'right incomplete emitted 1 committed 0',
    ],
  );
});

test("a store that a subscriber binds to a pass's start holds the pass while the pass publishes, such as each copy's progress", async () => {
  const pass = new AsyncLocalStorage<PassStarted>();
  const progressIn: (PassStarted | undefined)[] = [];
  const connection = leftOnly(
    'stored',
    new ContextSource({ left: [record('left', 'a'), record('left', 'b')] }),
  );
  const hear = (message: unknown) => {
    if (message instanceof CopyProgress && message.connection === connection)
      progressIn.push(pass.getStore());
  };
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [connection],
    admission: new SemaphoreSlim(1),
  });
  passChannels.start.bindStore(pass);
  passChannels.progress.subscribe(hear);

  try {
    await pipeline.run();
  } finally {
    passChannels.progress.unsubscribe(hear);
    passChannels.start.unbindStore(pass);
  }

  assert.ok(progressIn.length > 0);
  assert.ok(
    progressIn.every(
      (started) =>
        started instanceof PassStarted && started.connection === connection,
    ),
  );
  assert.equal(pass.getStore(), undefined);
});

test('a copy that fails before reading still reports how it ended', async () => {
  const connection = leftOnly(
    'locked',
    new LockedSource(new Error('store locked')),
  );
  using listened = listen(connection);
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [connection],
    admission: new SemaphoreSlim(1),
  });

  await assert.rejects(pipeline.run(), PipelineError);

  assert.deepEqual(
    listened.heard.flatMap((message) =>
      message instanceof CopyProgress
        ? [`${message.copy.from.name} ${message.status}`]
        : [],
    ),
    ['left incomplete'],
  );
});

test('a pass publishes its end once its history recorded it, and a failed change signal as a failed pass with whose failure it is', async (t) => {
  const history = new MemoryHistory();
  const controller = new AbortController();
  const connection = leftOnly('lost', new Lost());
  // Logged as the message arrives, so the log shows it after what the history recorded.
  const hear = (message: unknown) => {
    if (
      !(message instanceof PassFinished || message instanceof PassFailed) ||
      message.connection !== connection
    )
      return;
    if (message instanceof PassFinished)
      history.log.push(
        `observed finish ${message.connection.name} ${passStatus(message.outcomes)}`,
      );
    if (message instanceof PassFailed) {
      history.log.push(
        `observed fail ${message.connection.name} ${Error.isError(message.error) ? message.error.message : String(message.error)} ${message.failureType}`,
      );
      controller.abort();
    }
  };
  passChannels.finish.subscribe(hear);
  passChannels.failure.subscribe(hear);
  const pipeline = new Pipeline({
    clock: globalThis,
    history,
    connections: [connection],
    admission: new SemaphoreSlim(1),
  });

  try {
    for await (const _ of pipeline.watch({
      signal: AbortSignal.any([controller.signal, t.signal]),
    }));
  } finally {
    passChannels.finish.unsubscribe(hear);
    passChannels.failure.unsubscribe(hear);
  }

  assert.deepEqual(history.log, [
    'begin lost left:test',
    'finish lost succeeded',
    'observed finish lost succeeded',
    'begin lost left:test',
    'fail lost left store lost',
    'observed fail lost left store lost config',
  ]);
});

test('a failure is config when the source lists its class in configErrors, and system when it does not', async (t) => {
  class StoreDeniedError extends Error {}
  // Each change signal reads once, then fails with its own error.
  class Failing extends ContextSource {
    protected override readonly configErrors = [StoreDeniedError];
    readonly #error: Error;

    constructor(error: Error) {
      super();
      this.#error = error;
    }

    override changeSignals(streams: readonly Stream[]): ChangeSignal[] {
      const failing: UpstreamGauge = new UpstreamGauge(() => {
        if (failing.reads.length > 1) throw this.#error;
        return 0;
      });
      return [{ gauge: failing, streams, interval: 5, timeout: 5 }];
    }
  }
  const deniedConnection = leftOnly(
    'denied',
    new Failing(new StoreDeniedError('store denied')),
  );
  const lostConnection = leftOnly('lost', new Failing(new Error('store lost')));
  using denied = listen(deniedConnection);
  using lost = listen(lostConnection);
  // Watches until the failed pass that records the failure is published.
  const watchUntilFailed = async (
    connection: PassStarted['connection'],
    heard: readonly unknown[],
  ) => {
    const controller = new AbortController();
    const watching = (async () => {
      for await (const _ of new Pipeline({
        clock: globalThis,
        history: new MemoryHistory(),
        connections: [connection],
        admission: new SemaphoreSlim(1),
      }).watch({
        signal: AbortSignal.any([controller.signal, t.signal]),
      }));
    })();
    await waitFor(
      () => assert.ok(heard.some((message) => message instanceof PassFailed)),
      { signal: t.signal, interval: 1 },
    );
    controller.abort();
    await watching;
  };

  await watchUntilFailed(deniedConnection, denied.heard);
  await watchUntilFailed(lostConnection, lost.heard);

  assert.deepEqual(
    [...denied.heard, ...lost.heard].flatMap((message) =>
      message instanceof PassFailed
        ? [`${message.connection.name} ${message.failureType}`]
        : [],
    ),
    ['denied config', 'lost system'],
  );
});

test('a connection whose change signals break the contract stops alone and is recorded; the others keep watching', async (t) => {
  const history = new MemoryHistory();
  const steady = new ContextSource();
  const pipeline = new Pipeline({
    clock: globalThis,
    history,
    connections: [
      new Connection({
        name: 'steady',
        source: steady,
        destination: new DrainingDestination(),
        steps: [
          new Copy(steady.left, new NamedTarget('steady-left')),
          new Copy(steady.right, new NamedTarget('steady-right')),
        ],
      }),
      // Declares no change signal, so nothing tells about its stream.
      leftOnly('broken', new Signalled(() => [])),
    ],
    admission: new SemaphoreSlim(2),
  });
  const controller = new AbortController();
  const passes: string[] = [];

  const error = await (async () => {
    for await (const event of pipeline.watch({
      signal: AbortSignal.any([controller.signal, t.signal]),
    })) {
      if (event.kind !== 'pass') continue;
      const { connection, outcomes } = event;
      passes.push(
        `${connection.name}:${outcomes.map(({ copy }) => copy.from.name).join(',')}`,
      );
      if (passes.length === 2) controller.abort();
    }
  })().then(
    () => assert.fail('the broken connection must be reported'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof AggregateError);
  assert.equal(
    error.message,
    'Connection broken: No change signal tells about stream left',
  );
  assert.deepEqual(passes, ['steady:left,right', 'steady:right']);
  assert.ok(
    history.log.includes(
      'fail broken No change signal tells about stream left',
    ),
  );
  assert.equal(
    history.log.filter((entry) => entry === 'finish steady succeeded').length,
    2,
  );
});

// Watches its streams through the change signals that the test gives.
class Signalled extends ContextSource {
  readonly #signals: (source: Signalled) => ChangeSignal[];

  constructor(signals: (source: Signalled) => ChangeSignal[]) {
    super();
    this.#signals = signals;
  }

  override changeSignals(): ChangeSignal[] {
    return this.#signals(this);
  }
}

const leftAndRight = (name: string, source: ContextSource) =>
  new Connection({
    name,
    source,
    destination: new DrainingDestination(),
    steps: [
      new Copy(source.left, new NamedTarget(`${name}-left`)),
      new Copy(source.right, new NamedTarget(`${name}-right`)),
    ],
  });

test('a watch keeps loading the streams of its other change signals after one change signal fails', async (t) => {
  let leftFails = false;
  let rightVersion = 0;
  const left = new UpstreamGauge(() => {
    if (leftFails) throw new Error('left store cannot be read');
    return 0;
  });
  const right = new UpstreamGauge(() => rightVersion);
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [
      leftAndRight(
        'books',
        new Signalled((source) => [
          { gauge: left, streams: [source.left], interval: 5, timeout: 5 },
          { gauge: right, streams: [source.right], interval: 5, timeout: 5 },
        ]),
      ),
    ],
    admission: new SemaphoreSlim(1),
  });
  const controller = new AbortController();
  const passes: string[][] = [];

  for await (const event of pipeline.watch({
    signal: AbortSignal.any([controller.signal, t.signal]),
  })) {
    if (event.kind !== 'pass') continue;
    const { outcomes } = event;
    passes.push(outcomes.map(({ copy }) => copy.from.name));
    if (passes.length === 1) {
      leftFails = true;
      rightVersion = 1;
    } else controller.abort();
  }

  assert.deepEqual(passes, [['left', 'right'], ['right']]);
});

test('a change signal that fails for a system reason is recorded one time for each run of failures, as a failed pass of its stream, and its stream loads again once a check reads its store again, with the same version or with a new one', async (t) => {
  const history = new MemoryHistory();
  let failure: Error | undefined;
  let leftVersion = 0;
  const failedReads: number[] = [];
  let failedThrice = new Latch();
  const left = new UpstreamGauge(() => {
    if (failure === undefined) return leftVersion;
    failedReads.push(failedReads.length);
    if (failedReads.length === 3) failedThrice.open();
    throw failure;
  });
  const right = new UpstreamGauge(() => 0);
  const pipeline = new Pipeline({
    clock: globalThis,
    history,
    connections: [
      leftAndRight(
        'books',
        new Signalled((source) => [
          { gauge: left, streams: [source.left], interval: 5, timeout: 5 },
          { gauge: right, streams: [source.right], interval: 5, timeout: 5 },
        ]),
      ),
    ],
    admission: new SemaphoreSlim(1),
  });
  const controller = new AbortController();
  // A wait that never ends fails the test at this deadline.
  const deadline = t.signal;
  const passes: string[][] = [];

  for await (const event of pipeline.watch({
    signal: AbortSignal.any([controller.signal, deadline]),
  })) {
    if (event.kind !== 'pass') continue;
    const { outcomes } = event;
    passes.push(outcomes.map(({ copy }) => copy.from.name));
    // Two runs of failures: after the first the store answers again with the
    // same version, and after the second with a new version.
    if (passes.length < 3) {
      failedReads.length = 0;
      failedThrice = new Latch();
      failure = new Error('left store cannot be read');
      await untilAborted(failedThrice.wait(), deadline);
      failure = undefined;
      if (passes.length === 2) leftVersion = 1;
    } else controller.abort();
  }

  assert.deepEqual(passes, [['left', 'right'], ['left'], ['left']]);
  assert.deepEqual(
    history.log.filter((entry) => !entry.startsWith('finish')),
    [
      'begin books left:test,right:test',
      'begin books left:test',
      'fail books left store cannot be read',
      'begin books left:test',
      'begin books left:test',
      'fail books left store cannot be read',
      'begin books left:test',
    ],
  );
});

// A watch on a clock whose timers run a hundred times faster than its Date,
// as a timer runs after the wall clock was set back. It reports the failure
// types of its failed pass and of its retry, and whether the retry came
// before the Date of the retry. It waits for the retry only after a timer of
// the process fired. A watch that spins on its retry starves every timer of
// the process, node:test's own timeout too, so the scenario runs in a child
// process that the test kills.
// A watch whose stream fails once for a system reason, on a clock whose Date
// and performance the script moves, and whose timers end 100 times early.
// SCENARIO early-timers: the retry timer ends five times before performance
// reaches the retry, then performance moves 10 s. SCENARIO clock-set-back:
// the wall clock is set back an hour, and performance moves 10 s.
const retryWatch = `
const { SemaphoreSlim } = await import('@zukhruf/async');
const { CheckpointStore } = await import('@zukhruf/checkpoint');
const { SqliteDatabase } = await import('@zukhruf/database/sqlite');
const { open } = await import('@zukhruf/sqlite-open');
const { Catalog, Connection, Copy, Destination, Gauge, Pipeline, Source, Stream, SyncHistory, Target, Writer } = await import(process.env.ELT);
let now = Date.now();
let monotonic = 0;
const clock = {
  Date: { now: () => now },
  performance: { now: () => monotonic },
  setTimeout: (callback, ms) => setTimeout(callback, ms / 100),
  clearTimeout: (timer) => clearTimeout(timer),
};
class Unchanged extends Gauge {
  async read() { return 0; }
}
class Notes extends Source {
  identity = 'notes';
  stream = new Stream({ name: 'notes', jsonSchema: { type: 'object', properties: { id: { type: 'string' } } }, supportedSyncModes: ['full_refresh'] });
  catalog = new Catalog([this.stream]);
  failing = true;
  coverage() { return { description: 'test', selection: {} }; }
  async upstream() { return { kind: 'live' }; }
  async open() { return new AsyncDisposableStack(); }
  changeSignals(streams) {
    return [{ gauge: new Unchanged(), streams, interval: 1000, timeout: 1000 }];
  }
  async *extract() {
    if (this.failing) throw new Error('notes store is busy');
    yield { stream: 'notes', data: { id: '1' } };
  }
}
class Named extends Target {}
class Dropping extends Writer {
  async clear() {}
}
class Discarding extends Destination {
  supportedDestinationSyncModes = ['overwrite'];
  location() { return 'notes'; }
  createWriter(configuration) { return new Dropping(configuration.stream); }
  store = new CheckpointStore(new SqliteDatabase(open(':memory:')));
  async load() {
    return {
      checkpoints: this.store,
      prepare: async () => ({
        fresh: false,
        reloading: false,
        values: async function* () {},
        apply: async () => {},
        complete: async () => {},
        commit: async () => {},
        discard: async () => {},
        [Symbol.asyncDispose]: async () => {},
      }),
      [Symbol.asyncDispose]: async () => {},
    };
  }
  failureType() { return 'system'; }
}
class Forgetful extends SyncHistory {
  async install() {}
  async recordChecks() {}
  failureType() { return 'config'; }
  async begin() { return { finish: async () => {}, fail: async () => {}, [Symbol.asyncDispose]: async () => {} }; }
}
const source = new Notes();
const pipeline = new Pipeline({ admission: new SemaphoreSlim(1),
  clock,
  history: new Forgetful(),
  connections: [new Connection({ name: 'notes', source, destination: new Discarding(), steps: [new Copy(source.stream, new Named())] })],
});
const controller = new AbortController();
const watching = pipeline.watch({ signal: controller.signal });
const failures = (pass) => pass.value.outcomes.map(({ failures }) => failures.map(({ failureType }) => failureType));
const failed = await watching.next();
source.failing = false;
const retried = watching.next();
let early = false;
retried.then(() => { early = monotonic === 0; });
if (process.env.SCENARIO === 'early-timers')
  // A timer of the process, after five rounds of the retry timer, all before
  // performance reaches the retry.
  await new Promise((resolve) => setTimeout(resolve, 500));
else now -= 3_600_000;
monotonic += 10_000;
const loaded = await retried;
controller.abort();
await watching.return(undefined);
console.log(JSON.stringify({ failed: failures(failed), early, loaded: failures(loaded) }));
`;

// Runs retryWatch in a process of its own, as a loop that starves the
// timers of its process would starve the test's. The signal of the test ends
// the process at the test's limit.
async function watchRetry(
  scenario: 'early-timers' | 'clock-set-back',
  signal: AbortSignal,
): Promise<unknown> {
  const run = await new Command(
    process.execPath,
    ['--input-type=module', '-e', retryWatch],
    {
      env: {
        ...process.env,
        ELT: pathToFileURL(join(import.meta.dirname, 'index.ts')).href,
        SCENARIO: scenario,
      },
      clock: globalThis,
    },
  ).run({ signal });
  assert.equal(run.exitCode, 0, run.stderr);
  return JSON.parse(run.stdout);
}

test('a watch whose stream failed for a system reason keeps yielding to the process while its timers fire before the retry is due, and loads the stream again once it is', async (t) => {
  assert.deepEqual(await watchRetry('early-timers', t.signal), {
    failed: [['system']],
    early: false,
    loaded: [[]],
  });
});

test('a wall clock set back an hour while a stream waits for its retry does not delay the retry: it is due on the monotonic clock', async (t) => {
  assert.deepEqual(await watchRetry('clock-set-back', t.signal), {
    failed: [['system']],
    early: false,
    loaded: [[]],
  });
});

test('streams whose copies failed for a system reason in one pass share one retry: the watch loads them again in one pass', async (t) => {
  // The monotonic clock and the timers of the watch. The test moves the clock
  // to the end of the retry timer, the one timer shorter than the checks'
  // hour, and runs it.
  const hour = 3_600_000;
  let monotonic = 0;
  const timers = new Map<
    unknown,
    { readonly at: number; readonly callback: () => void }
  >();
  const clock = {
    Date: globalThis.Date,
    performance: { now: () => monotonic },
    setTimeout: (callback: () => void, ms: number) => {
      const timer = Symbol('timer');
      timers.set(timer, { at: monotonic + ms, callback });
      return timer;
    },
    clearTimeout: (timer: unknown) => {
      timers.delete(timer);
    },
  };
  // Both streams fail while the store is busy, as a lost link to the
  // warehouse fails every copy of a pass.
  class Busy extends ContextSource {
    busy = true;

    override changeSignals(streams: readonly Stream[]): Iterable<ChangeSignal> {
      return [
        {
          gauge: new UpstreamGauge(() => 0),
          streams,
          interval: hour,
          timeout: hour,
        },
      ];
    }

    protected override async *extract(
      configuration: CopyConfiguration,
      state: unknown,
      partition: null,
      context: ReadContext,
    ): AsyncIterable<SourceMessage> {
      if (this.busy)
        throw new Error(`${configuration.stream.name} store is busy`);
      yield* super.extract(configuration, state, partition, context);
    }
  }
  const source = new Busy();
  const pipeline = new Pipeline({
    clock,
    history: new MemoryHistory(),
    connections: [leftAndRight('books', source)],
    admission: new SemaphoreSlim(1),
  });
  const controller = new AbortController();
  const watching = pipeline.watch({
    signal: AbortSignal.any([controller.signal, t.signal]),
  });
  const outcomes = (event: WatchEvent<NamedTarget>) =>
    event.kind === 'pass'
      ? event.outcomes.map(({ copy, failures }) => [
          copy.from.name,
          failures.map(({ failureType }) => failureType),
        ])
      : event;
  try {
    const failed = await watching.next();
    source.busy = false;
    const retried = watching.next();
    const retry = await waitFor(
      () => {
        const [timer] = [...timers.values()].filter(
          ({ at }) => at - monotonic < hour,
        );
        assert.ok(timer, 'no retry timer');
        return timer;
      },
      { signal: t.signal, interval: 1 },
    );
    monotonic = retry.at;
    retry.callback();
    const loaded = await retried;

    assert.ok(!failed.done);
    assert.deepEqual(outcomes(failed.value), [
      ['left', ['system']],
      ['right', ['system']],
    ]);
    assert.ok(!loaded.done);
    assert.deepEqual(outcomes(loaded.value), [
      ['left', []],
      ['right', []],
    ]);
  } finally {
    controller.abort();
    await watching.return(undefined);
  }
});

test('a change signal that fails for a config reason is not read again in that watch, while the streams of the other change signals keep loading', async (t) => {
  class StoreLockedError extends Error {}
  class Locking extends Signalled {
    protected override readonly configErrors = [StoreLockedError];
  }
  let locked = false;
  // The count of reads of right when left locked.
  let lockedAt = Number.POSITIVE_INFINITY;
  let rightVersion = 0;
  const lockedReads: number[] = [];
  const checkedOn = new Latch();
  const left = new UpstreamGauge(() => {
    if (!locked) return 0;
    lockedReads.push(lockedReads.length);
    throw new StoreLockedError('left store refused the login');
  });
  // Ten more checks after left locked.
  const right = new UpstreamGauge(() => {
    if (right.reads.length >= lockedAt + 10) checkedOn.open();
    return rightVersion;
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [
      leftAndRight(
        'warehouse',
        new Locking((source) => [
          { gauge: left, streams: [source.left], interval: 5, timeout: 5 },
          { gauge: right, streams: [source.right], interval: 5, timeout: 5 },
        ]),
      ),
    ],
    admission: new SemaphoreSlim(1),
  });
  const controller = new AbortController();
  // A wait that never ends fails the test at this deadline.
  const deadline = t.signal;
  const passes: string[][] = [];

  for await (const event of pipeline.watch({
    signal: AbortSignal.any([controller.signal, deadline]),
  })) {
    if (event.kind !== 'pass') continue;
    const { outcomes } = event;
    passes.push(outcomes.map(({ copy }) => copy.from.name));
    if (passes.length === 1) {
      locked = true;
      lockedAt = right.reads.length;
      await untilAborted(checkedOn.wait(), deadline);
      rightVersion = 1;
    } else controller.abort();
  }

  assert.deepEqual(passes, [['left', 'right'], ['right']]);
  assert.deepEqual(lockedReads, [0]);
});

test('a change signal that fails for a transient reason and then for a config reason gives both failures, and is not read again in that watch', async (t) => {
  class SessionLostError extends Error {}
  class LoginRefusedError extends Error {}
  class Refusing extends Signalled {
    protected override readonly configErrors = [LoginRefusedError];

    override failureType(error: unknown): FailureType {
      return error instanceof SessionLostError
        ? 'transient'
        : super.failureType(error);
    }
  }
  let refusing = false;
  // The count of reads of right when left began to fail.
  let refusedAt = Number.POSITIVE_INFINITY;
  const failedReads: string[] = [];
  const checkedOn = new Latch();
  // The first read that fails meets a session that the server ended; the
  // next one logs in again, and the server refuses the login.
  const left = new UpstreamGauge(() => {
    if (!refusing) return 0;
    if (failedReads.length === 0) {
      failedReads.push('session lost');
      throw new SessionLostError('the server ended the session');
    }
    failedReads.push('login refused');
    throw new LoginRefusedError('the server refused the login');
  });
  // Ten more checks after left began to fail.
  const right = new UpstreamGauge(() => {
    if (right.reads.length >= refusedAt + 10) checkedOn.open();
    return 0;
  });
  const source = new Refusing((source) => [
    { gauge: left, streams: [source.left], interval: 5, timeout: 5 },
    { gauge: right, streams: [source.right], interval: 5, timeout: 5 },
  ]);
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [leftAndRight('warehouse', source)],
    admission: new SemaphoreSlim(1),
  });
  const published: FailureType[] = [];
  const failed = (message: unknown) => {
    if (message instanceof PassFailed && message.connection.source === source)
      published.push(message.failureType);
  };
  passChannels.failure.subscribe(failed);
  const controller = new AbortController();
  // A wait that never ends fails the test at this deadline.
  const deadline = t.signal;
  const passes: string[][] = [];

  try {
    for await (const event of pipeline.watch({
      signal: AbortSignal.any([controller.signal, deadline]),
    })) {
      if (event.kind !== 'pass') continue;
      passes.push(event.outcomes.map(({ copy }) => copy.from.name));
      refusing = true;
      refusedAt = right.reads.length;
      await untilAborted(checkedOn.wait(), deadline);
      controller.abort();
    }
  } finally {
    passChannels.failure.unsubscribe(failed);
  }

  assert.deepEqual(passes, [['left', 'right']]);
  assert.deepEqual(published, ['transient', 'config']);
  assert.deepEqual(failedReads, ['session lost', 'login refused']);
});

test('a stream whose change signals fail in one check for a transient and a config reason fails for the config reason, and is not loaded again in that watch', async (t) => {
  class SessionLostError extends Error {}
  class LoginRefusedError extends Error {}
  class Refusing extends Signalled {
    protected override readonly configErrors = [LoginRefusedError];

    override failureType(error: unknown): FailureType {
      return error instanceof SessionLostError
        ? 'transient'
        : super.failureType(error);
    }
  }
  let failing = false;
  // The count of reads of right when both gauges of left began to fail.
  let failedAt = Number.POSITIVE_INFINITY;
  const checkedOn = new Latch();
  const lost = new UpstreamGauge(() => {
    if (failing) throw new SessionLostError('the server ended the session');
    return 0;
  });
  const refusals: number[] = [];
  const refused = new UpstreamGauge(() => {
    if (!failing) return 0;
    refusals.push(refusals.length);
    throw new LoginRefusedError('the server refused the login');
  });
  // Ten more checks after left began to fail.
  const right = new UpstreamGauge(() => {
    if (right.reads.length >= failedAt + 10) checkedOn.open();
    return 0;
  });
  const source = new Refusing((source) => [
    { gauge: lost, streams: [source.left], interval: 5, timeout: 5 },
    { gauge: refused, streams: [source.left], interval: 5, timeout: 5 },
    { gauge: right, streams: [source.right], interval: 5, timeout: 5 },
  ]);
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [leftAndRight('warehouse', source)],
    admission: new SemaphoreSlim(1),
  });
  const published: FailureType[] = [];
  const failed = (message: unknown) => {
    if (message instanceof PassFailed && message.connection.source === source)
      published.push(message.failureType);
  };
  passChannels.failure.subscribe(failed);
  const controller = new AbortController();
  // A wait that never ends fails the test at this deadline.
  const deadline = t.signal;
  const passes: string[][] = [];

  try {
    for await (const event of pipeline.watch({
      signal: AbortSignal.any([controller.signal, deadline]),
    })) {
      if (event.kind !== 'pass') continue;
      passes.push(event.outcomes.map(({ copy }) => copy.from.name));
      failing = true;
      failedAt = right.reads.length;
      await untilAborted(checkedOn.wait(), deadline);
      controller.abort();
    }
  } finally {
    passChannels.failure.unsubscribe(failed);
  }

  assert.deepEqual(passes, [['left', 'right']]);
  assert.deepEqual(published, ['config']);
  assert.deepEqual(refusals, [0]);
});

test('each interval has its own checks: a change signal with a long interval is not read at each check of one with a short interval', async (t) => {
  const quickChecks = new Latch();
  const quick = new UpstreamGauge(() => {
    if (quick.reads.length >= 6) quickChecks.open();
    return 0;
  });
  const slow = new UpstreamGauge(() => 0);
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [
      leftAndRight(
        'search',
        new Signalled((source) => [
          { gauge: quick, streams: [source.left], interval: 5, timeout: 5 },
          {
            gauge: slow,
            streams: [source.right],
            interval: 60_000,
            timeout: 60_000,
          },
        ]),
      ),
    ],
    admission: new SemaphoreSlim(1),
  });
  const controller = new AbortController();
  // A wait that never ends fails the test at this deadline.
  const deadline = t.signal;

  for await (const event of pipeline.watch({
    signal: AbortSignal.any([controller.signal, deadline]),
  })) {
    if (event.kind !== 'pass') continue;
    await untilAborted(quickChecks.wait(), deadline);
    controller.abort();
  }

  assert.equal(slow.reads.length, 1);
});

test('the first pass of a watch waits for the first check of every change signal, so it reads every stream, also when one interval answers first', async (t) => {
  const quickChecked = new Latch();
  const quick = new UpstreamGauge(() => {
    if (quick.reads.length >= 2) quickChecked.open();
    return 0;
  });
  // Its first read ends only after the quick change signal was checked two
  // times, as a network probe answers after a memory read.
  class Slow extends Gauge<number> {
    protected async read({ signal }: Check): Promise<number> {
      await untilAborted(quickChecked.wait(), signal);
      return 0;
    }
  }
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [
      leftAndRight(
        'search',
        new Signalled((source) => [
          { gauge: quick, streams: [source.left], interval: 5, timeout: 5 },
          {
            gauge: new Slow(),
            streams: [source.right],
            interval: 60_000,
            timeout: 5000,
          },
        ]),
      ),
    ],
    admission: new SemaphoreSlim(1),
  });
  const passes: string[][] = [];

  for await (const event of pipeline.watch({
    signal: t.signal,
  })) {
    if (event.kind !== 'pass') continue;
    const { outcomes } = event;
    passes.push(outcomes.map(({ copy }) => copy.from.name));
    break;
  }

  assert.deepEqual(passes, [['left', 'right']]);
});

test('the pipeline disposes each gauge of the change signals one time when the watch stops', async (t) => {
  const shared = new UpstreamGauge(() => 0);
  const own = new UpstreamGauge(() => 0);
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [
      leftAndRight(
        'books',
        new Signalled((source) => [
          { gauge: shared, streams: [source.left], interval: 5, timeout: 5 },
          { gauge: shared, streams: [source.right], interval: 5, timeout: 5 },
          { gauge: own, streams: [source.right], interval: 5, timeout: 5 },
        ]),
      ),
    ],
    admission: new SemaphoreSlim(1),
  });
  const controller = new AbortController();

  for await (const event of pipeline.watch({
    signal: AbortSignal.any([controller.signal, t.signal]),
  })) {
    if (event.kind !== 'pass') continue;
    controller.abort();
  }

  assert.deepEqual(
    { shared: shared.disposals, own: own.disposals },
    { shared: [0], own: [0] },
  );
});

test('a source whose change signals throw after it gave a gauge stops its connection, records the failure and leaves that gauge disposed', async (t) => {
  const given = new UpstreamGauge(() => 0);
  class Breaking extends ContextSource {
    override *changeSignals(
      streams: readonly Stream[],
    ): Generator<ChangeSignal> {
      yield { gauge: given, streams, interval: 5, timeout: 5 };
      throw new Error('the second store has no path');
    }
  }
  const history = new MemoryHistory();
  const pipeline = new Pipeline({
    clock: globalThis,
    history,
    connections: [leftOnly('broken', new Breaking())],
    admission: new SemaphoreSlim(1),
  });

  const error = await (async () => {
    for await (const _ of pipeline.watch({
      signal: t.signal,
    }));
  })().then(
    () => assert.fail('the broken connection must be reported'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof AggregateError);
  assert.equal(
    error.message,
    'Connection broken: the second store has no path',
  );
  assert.deepEqual(given.disposals, [0]);
  assert.ok(history.log.includes('fail broken the second store has no path'));
});

test('change signals that name an unselected stream, miss a selected stream or give one stream two intervals stop their connection before any pass, as a broken contract', async (t) => {
  const constant = () => new UpstreamGauge(() => 0);
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [
      leftOnly(
        'unselected',
        new Signalled((source) => [
          {
            gauge: constant(),
            streams: [source.left, source.right],
            interval: 5,
            timeout: 5,
          },
        ]),
      ),
      leftAndRight(
        'missing',
        new Signalled((source) => [
          {
            gauge: constant(),
            streams: [source.left],
            interval: 5,
            timeout: 5,
          },
        ]),
      ),
      leftOnly(
        'intervals',
        new Signalled((source) => [
          {
            gauge: constant(),
            streams: [source.left],
            interval: 5,
            timeout: 5,
          },
          {
            gauge: constant(),
            streams: [source.left],
            interval: 6,
            timeout: 5,
          },
        ]),
      ),
    ],
    admission: new SemaphoreSlim(3),
  });
  const passes: string[] = [];

  const error = await (async () => {
    for await (const event of pipeline.watch({
      signal: t.signal,
    })) {
      if (event.kind !== 'pass') continue;
      const { connection } = event;
      passes.push(connection.name);
    }
  })().then(
    () => assert.fail('the broken declarations must be reported'),
    (error: unknown) => error,
  );

  assert.deepEqual(passes, []);
  assert.ok(error instanceof AggregateError);
  assert.deepEqual(error.message.split('; ').toSorted(), [
    'Connection intervals: The change signals of stream left have two intervals',
    'Connection missing: No change signal tells about stream right',
    'Connection unselected: A change signal names an unselected stream: right',
  ]);
});

test('a watch whose sync history cannot record a check rejects with that error', async (t) => {
  const refused = new Error('the history refused the check');
  // Records passes, but no check.
  class Refusing extends MemoryHistory {
    protected override async recordChecks(): Promise<void> {
      throw refused;
    }
  }
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new Refusing(),
    connections: [leftOnly('watched', new Watching())],
    admission: new SemaphoreSlim(1),
  });

  const outcome = await untilAborted(
    (async () => {
      // Stops a watch that hangs, after the deadline below failed the test.
      for await (const _ of pipeline.watch({
        signal: t.signal,
      }));
    })().then(
      () => 'ended without the failure',
      (error: unknown) => error,
    ),
    t.signal,
  );

  assert.equal(outcome, refused);
});

// The test's own timeout fails a watch that outlives its abort.
test('a watch ends when its signal aborts, also while the read of a gauge ignores the signal', async () => {
  // A gauge that answers one time, then never settles and never looks at
  // the signal of its check, as a read of a stuck store can.
  class Stuck extends Gauge<number> {
    readonly #reads: number[] = [];

    protected read(): Promise<number> {
      this.#reads.push(this.#reads.length);
      return this.#reads.length === 1
        ? Promise.resolve(0)
        : new Promise<never>(() => {});
    }
  }
  class Deaf extends ContextSource {
    override changeSignals(streams: readonly Stream[]): ChangeSignal[] {
      return [{ gauge: new Stuck(), streams, interval: 5, timeout: 60_000 }];
    }
  }
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [leftOnly('deaf', new Deaf())],
    admission: new SemaphoreSlim(1),
  });
  const controller = new AbortController();
  const passes: string[] = [];

  for await (const event of pipeline.watch({
    signal: controller.signal,
  })) {
    if (event.kind !== 'pass') continue;
    const { connection } = event;
    passes.push(connection.name);
    controller.abort();
  }

  assert.deepEqual(passes, ['deaf']);
});

test('a stopping watch waits for the gauges of its change signals to finish stopping', async () => {
  const stopping = new Latch();
  const released = new Latch();
  const events: string[] = [];
  // A gauge whose stop lasts until the test releases it, as ending a helper
  // process takes a moment.
  class Helper extends Gauge<number> implements AsyncDisposable {
    protected async read(): Promise<number> {
      return 0;
    }

    async [Symbol.asyncDispose](): Promise<void> {
      stopping.open();
      await released.wait();
      events.push('gauge stopped');
    }
  }
  class Slow extends ContextSource {
    override changeSignals(streams: readonly Stream[]): ChangeSignal[] {
      return [{ gauge: new Helper(), streams, interval: 5, timeout: 5 }];
    }
  }
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [leftOnly('slow', new Slow())],
    admission: new SemaphoreSlim(1),
  });
  const controller = new AbortController();

  const watched = (async () => {
    for await (const event of pipeline.watch({ signal: controller.signal })) {
      if (event.kind !== 'pass') continue;
      controller.abort();
    }
    events.push('watch ended');
  })();
  await stopping.wait();
  // A watch that did not wait for its gauge would end in this turn.
  await setImmediate();
  released.open();
  await watched;

  assert.deepEqual(events, ['gauge stopped', 'watch ended']);
});

test('under a watch, a dataset that fails while the watch waits for a change is yielded with no pass after it, and the watch goes on to the pass of the next change', async (t) => {
  const refused = new Error('the store refused the derived SQL');
  class Refused extends DerivedDataset<NamedTarget> {
    readonly name = 'refused';
    readonly into = new DrainingDestination();
    readonly relations: readonly string[] = [];
    override async definition(): Promise<string> {
      return this.name;
    }
    override async reads(): Promise<Reads<NamedTarget>> {
      return { kind: 'known', names: [], datasets: [] };
    }
    override async skip(): Promise<void> {}
    override failureType(): FailureType {
      return 'system';
    }
    override async refresh(): Promise<void> {
      throw refused;
    }
  }
  let version = 0;
  // A store that changes only when the test changes it, so no pass comes
  // after the first one until then.
  class Changing extends ContextSource {
    override changeSignals(streams: readonly Stream[]): ChangeSignal[] {
      return [
        {
          gauge: new UpstreamGauge(() => version),
          streams,
          interval: 5,
          timeout: 5,
        },
      ];
    }
  }
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [leftOnly('watching', new Changing())],
    derived: [new Refused()],
    admission: new SemaphoreSlim(1),
  });
  const controller = new AbortController();
  const events: string[] = [];

  const ended = await untilAborted(
    (async () => {
      for await (const event of pipeline.watch({
        signal: controller.signal,
      })) {
        events.push(
          event.kind === 'pass'
            ? `pass ${event.connection.name}`
            : `refresh ${event.dataset}: ${event.error === refused ? 'refused' : String(event.error)}`,
        );
        if (events.length === 2) version = 1;
        if (events.length === 3) controller.abort();
      }
    })().then(
      () => 'ended',
      (error: unknown) => error,
    ),
    t.signal,
  );

  assert.equal(ended, 'ended');
  assert.deepEqual(
    { first: events.slice(0, 2).toSorted(), then: events.slice(2) },
    {
      first: ['pass watching', 'refresh refused: refused'],
      then: ['pass watching'],
    },
  );
});

test('a stop that ends a refresh is no dataset failure: a watch yields none and ends, and a run resolves as its passes did', async (t) => {
  // The refresh after a pass reads until its signal aborts, as a store read
  // does, and then throws the reason; a refresh for a commit ends at once.
  class Reading extends DerivedDataset<NamedTarget> {
    readonly name = 'reading';
    readonly into = new DrainingDestination();
    readonly relations: readonly string[] = [];
    override async definition(): Promise<string> {
      return this.name;
    }
    override async reads(): Promise<Reads<NamedTarget>> {
      return { kind: 'known', names: [], datasets: [] };
    }
    override async skip(): Promise<void> {}
    override failureType(): FailureType {
      return 'system';
    }
    started = new Latch();
    override async refresh({
      signal,
      trigger,
    }: {
      readonly signal?: AbortSignal;
      readonly trigger: RefreshTrigger;
    }): Promise<void> {
      if (trigger.kind === 'commit') return;
      this.started.open();
      await untilAborted(new Promise(() => {}), signal);
    }
  }
  const reading = new Reading();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [leftOnly('reading', new Watching())],
    derived: [reading],
    admission: new SemaphoreSlim(1),
  });
  const watched = new AbortController();
  const kinds: string[] = [];

  const watch = untilAborted(
    (async () => {
      for await (const event of pipeline.watch({ signal: watched.signal })) {
        kinds.push(event.kind);
        await reading.started.wait();
        watched.abort();
      }
    })(),
    t.signal,
  );
  await watch;
  reading.started = new Latch();
  const stopped = new AbortController();
  const run = pipeline.run({ signal: stopped.signal });
  await untilAborted(reading.started.wait(), t.signal);
  stopped.abort();

  assert.deepEqual(kinds, ['pass']);
  assert.deepEqual(
    (await run).map(({ count }) => count),
    [1],
  );
});

void test.each(
  [
    ['the reason of the stop', (reason: unknown) => reason],
    // As a timer of node:timers/promises, which rejects with an AbortError.
    [
      'an error of its own',
      (cause: unknown) => new Error('the wait ended', { cause }),
    ],
  ] as const,
  ([rejection, rejected]) =>
    test(`a stop while a dataset tells what it reads is no dataset failure, also when the dataset rejects with ${rejection}: the run resolves as its passes did`, async (t) => {
      // It asks its store what it reads until its signal aborts.
      class Asking extends DerivedDataset<NamedTarget> {
        readonly name = 'asking';
        readonly into = new DrainingDestination();
        readonly relations: readonly string[] = [];
        readonly started = new Latch();
        override async definition(): Promise<string> {
          return this.name;
        }
        override async reads({
          signal,
        }: {
          readonly signal?: AbortSignal;
        }): Promise<Reads<NamedTarget>> {
          this.started.open();
          return untilAborted(new Promise<never>(() => {}), signal).catch(
            (error: unknown) => {
              throw rejected(error);
            },
          );
        }
        override async skip(): Promise<void> {}
        override failureType(): FailureType {
          return 'system';
        }
        override async refresh(): Promise<void> {
          assert.fail('a dataset that never told what it reads refreshed');
        }
      }
      const asking = new Asking();
      const pipeline = new Pipeline({
        clock: globalThis,
        history: new MemoryHistory(),
        connections: [leftOnly('asking', new ContextSource())],
        derived: [asking],
        admission: new SemaphoreSlim(1),
      });
      const stopped = new AbortController();

      const run = pipeline.run({ signal: stopped.signal });
      await untilAborted(asking.started.wait(), t.signal);
      stopped.abort();

      assert.deepEqual(
        (await run).map(({ count }) => count),
        [1],
      );
    }),
);

test('an error that a dataset throws while it tells what it reads rejects the run as itself', async () => {
  const broken = new Error('reads has a bug');
  class Broken extends DerivedDataset<NamedTarget> {
    readonly name = 'broken';
    readonly into = new DrainingDestination();
    readonly relations: readonly string[] = [];
    override async definition(): Promise<string> {
      return this.name;
    }
    override async reads(): Promise<Reads<NamedTarget>> {
      throw broken;
    }
    override async skip(): Promise<void> {}
    override failureType(): FailureType {
      return 'system';
    }
    override async refresh(): Promise<void> {
      assert.fail('a dataset that never told what it reads refreshed');
    }
  }
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [leftOnly('test', new ContextSource())],
    derived: [new Broken()],
    admission: new SemaphoreSlim(1),
  });

  await assert.rejects(pipeline.run(), (error) => error === broken);
});

// A dataset that answers what it reads with reads, and notes each refresh.
class Told extends DerivedDataset<NamedTarget> {
  readonly name: string;
  readonly into = new DrainingDestination();
  readonly relations: readonly string[] = [];
  readonly #refreshed: string[];
  readonly #reads: () => Reads<NamedTarget>;
  constructor(
    name: string,
    refreshed: string[],
    reads: () => Reads<NamedTarget>,
  ) {
    super();
    this.name = name;
    this.#refreshed = refreshed;
    this.#reads = reads;
  }
  override async definition(): Promise<string> {
    return this.name;
  }
  override async reads(): Promise<Reads<NamedTarget>> {
    return this.#reads();
  }
  override async skip(): Promise<void> {}
  override failureType(): FailureType {
    return 'system';
  }
  override async refresh(): Promise<void> {
    this.#refreshed.push(this.name);
  }
}

test('a dataset that cannot tell what it reads is asked again once no other one is ready, and refreshes after the ones it then tells', async () => {
  const refreshed: string[] = [];
  let asked = 0;
  const base = new Told('base', refreshed, () => ({
    kind: 'known',
    names: [],
    datasets: [],
  }));
  const middle = new Told('middle', refreshed, () => ({
    kind: 'known',
    names: [],
    datasets: [base],
  }));
  const top = new Told('top', refreshed, () => ({
    kind: 'known',
    names: [],
    datasets: [middle],
  }));
  // As a view over a column that the refresh of middle makes.
  const last = new Told('last', refreshed, () => {
    asked += 1;
    return refreshed.includes('middle')
      ? { kind: 'known', names: [], datasets: [top] }
      : { kind: 'unknown' };
  });

  await new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [leftOnly('told', new ContextSource())],
    derived: [last, top, middle, base],
    admission: new SemaphoreSlim(1),
  }).run();

  assert.deepEqual(refreshed.slice(0, 4), ['base', 'middle', 'top', 'last']);
  // At the start of the first refresh, and once no other dataset is ready.
  assert.equal(asked, 2);
});

test('datasets that never can tell what they read are asked again once each, after the ready ones refreshed', async () => {
  const refreshed: string[] = [];
  let questions = 0;
  // As views over a column that no refresh makes.
  const never = Array.from(
    { length: 5 },
    (_, index) =>
      new Told(`never-${index}`, refreshed, () => {
        questions += 1;
        return { kind: 'unknown' };
      }),
  );
  const ready = new Told('ready', refreshed, () => ({
    kind: 'known',
    names: [],
    datasets: [],
  }));
  const last = new Told('last', refreshed, () => ({
    kind: 'known',
    names: [],
    datasets: never,
  }));

  await new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [leftOnly('told', new ContextSource())],
    derived: [...never, ready, last],
    admission: new SemaphoreSlim(1),
  }).run();

  const refreshes = refreshed.filter((name) => name === 'last').length;
  assert.deepEqual(refreshed.slice(0, 7), [
    'ready',
    ...never.map(({ name }) => name),
    'last',
  ]);
  // In each refresh: at its start, once nothing else is ready, and, but for the
  // first one, which no refresh follows then, at its own turn.
  assert.equal(questions, refreshes * 14);
});

// Numbers below a bound, the same ones for the same seed: a linear congruential
// generator.
function seeded(seed: number): (below: number) => number {
  let state = seed;
  return (below) => {
    state = (Math.imul(state, 1_664_525) + 1_013_904_223) >>> 0;
    return Math.floor((state / 2 ** 32) * below);
  };
}

// Runs a pipeline over a random graph and checks that each refresh takes each
// dataset once, after the ones that it really reads. right is a right order,
// since a dataset really reads only ones before it. Some datasets tell one
// read at a time, as a view does while a relation is not there. Every one
// also tells the links that tooMany gives, which can make circles, except the
// ones of which never is true: those never can tell.
async function refreshesAfterReads(
  seed: number,
  {
    tooMany,
    never,
    listed,
  }: {
    tooMany: (
      right: readonly Told[],
      pick: (below: number) => number,
    ) => Told[];
    never: (pick: (below: number) => number) => boolean;
    listed: (right: readonly Told[], pick: (below: number) => number) => Told[];
  },
): Promise<void> {
  const pick = seeded(seed);
  const refreshed: string[] = [];
  const right: Told[] = [];
  const really = new Map<string, readonly Told[]>();
  const wrongly = new Map<string, readonly Told[]>();
  const size = 1 + pick(8);
  for (let index = 0; index < size; index += 1) {
    const name = `d${index}`;
    const real = right.filter(() => pick(3) === 0);
    const late = pick(3) === 0;
    const silent = never(pick);
    really.set(name, real);
    right.push(
      new Told(name, refreshed, () => {
        if (silent) return { kind: 'unknown' };
        const maker = late
          ? real.find((read) => !refreshed.includes(read.name))
          : undefined;
        return maker === undefined
          ? {
              kind: 'known',
              names: [],
              datasets: [...real, ...(wrongly.get(name) ?? [])],
            }
          : { kind: 'missing', maker };
      }),
    );
  }
  for (const { name } of right) wrongly.set(name, tooMany(right, pick));
  const derived = listed(right, pick);

  await new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [leftOnly('told', new ContextSource())],
    derived,
    admission: new SemaphoreSlim(1),
  }).run();

  const shown = `seed ${seed}: listed ${derived.map(({ name }) => name).join(' ')}, refreshed ${refreshed.join(' ')}`;
  assert.ok(refreshed.length > 0, shown);
  for (let start = 0; start < refreshed.length; start += size) {
    const order = refreshed.slice(start, start + size);
    assert.deepEqual(
      order.toSorted(),
      right.map(({ name }) => name),
      shown,
    );
    for (const [index, name] of order.entries())
      for (const read of really.get(name) ?? [])
        assert.ok(
          order.indexOf(read.name) < index,
          `${shown}: ${name} really reads ${read.name}`,
        );
  }
}

test('a list in a right order refreshes no dataset before one that it really reads, whatever links too many the datasets tell, circles among them, and whichever of them never can tell', async () => {
  for (let seed = 0; seed < 500; seed += 1)
    await refreshesAfterReads(seed, {
      tooMany: (right, pick) => right.filter(() => pick(4) === 0),
      never: (pick) => pick(4) === 0,
      listed: (right) => [...right],
    });
});

test('datasets that tell exactly what they read refresh each after the ones it reads, in whatever order the list gives them', async () => {
  for (let seed = 0; seed < 500; seed += 1)
    await refreshesAfterReads(seed, {
      tooMany: () => [],
      never: () => false,
      listed: (right, pick) =>
        right
          .map((dataset) => ({ dataset, at: pick(1_000_000) }))
          .toSorted((one, other) => one.at - other.at)
          .map(({ dataset }) => dataset),
    });
});

void test.each(
  [
    // Each reads a table that nothing loads.
    [
      'that all miss a relation that no dataset makes',
      (told: (name: string, reads: () => Reads<NamedTarget>) => Told) =>
        Array.from({ length: 40 }, (_, index) =>
          told(`missing-${index}`, () => ({
            kind: 'missing',
            maker: undefined,
          })),
        ),
      [40, 40],
    ],
    // Each but the first is asked again before it refreshes.
    [
      'that all cannot tell',
      (told) =>
        Array.from({ length: 40 }, (_, index) =>
          told(`never-${index}`, () => ({ kind: 'unknown' })),
        ),
      [117, 117],
    ],
    // The 20 readers are asked only in the first order.
    [
      'of which every other one cannot tell and the next one reads it',
      (told) =>
        Array.from({ length: 20 }, (_, index) => {
          const never = told(`never-${index}`, () => ({ kind: 'unknown' }));
          return [
            never,
            told(`reader-${index}`, () => ({
              kind: 'known',
              names: [],
              datasets: [never],
            })),
          ];
        }).flat(),
      [77, 57],
    ],
    [
      'of which one cannot tell and the others read each the next one',
      (told) => {
        const chain: Told[] = [];
        for (let index = 0; index < 39; index += 1) {
          const datasets = chain.slice(0, 1);
          chain.unshift(
            told(`link-${index}`, () => ({
              kind: 'known',
              names: [],
              datasets,
            })),
          );
        }
        return [told('never', () => ({ kind: 'unknown' })), ...chain];
      },
      [41, 2],
    ],
  ] as const satisfies readonly (readonly [
    string,
    (
      told: (name: string, reads: () => Reads<NamedTarget>) => Told,
    ) => readonly Told[],
    readonly [number, number],
  ])[],
  ([shape, make, expected]) =>
    test(`the questions of an order grow with the datasets and not with their square: 40 ${shape}`, async () => {
      const refreshed: string[] = [];
      // The questions of each order, which ends once all have refreshed.
      const questions = [0, 0];
      const derived = make(
        (name, reads) =>
          new Told(name, refreshed, () => {
            const order = Math.floor(refreshed.length / 40);
            questions[order] = (questions[order] ?? 0) + 1;
            return reads();
          }),
      );

      await new Pipeline({
        clock: globalThis,
        history: new MemoryHistory(),
        connections: [leftOnly('told', new ContextSource())],
        derived,
        admission: new SemaphoreSlim(1),
      }).run();

      assert.equal(refreshed.length, 80);
      assert.deepEqual(questions, expected);
    }),
);

// A dataset that notes in events each refresh, with its kind, and each skip, with
// its cause. It cannot tell what it reads when reads gives undefined. It fails
// its first refreshes as outcomes says, and none after them.
class Noted extends DerivedDataset<NamedTarget> {
  readonly name: string;
  readonly into = new DrainingDestination();
  readonly relations: readonly string[] = [];
  readonly #events: string[];
  readonly #reads: () => Reads<NamedTarget>;
  readonly #outcomes: (FailureType | 'refreshed')[];
  constructor(
    name: string,
    {
      events,
      reads = () => [],
      outcomes = [],
    }: {
      events: string[];
      reads?: () => readonly DerivedDataset<NamedTarget>[] | undefined;
      outcomes?: readonly (FailureType | 'refreshed')[];
    },
  ) {
    super();
    this.name = name;
    this.#events = events;
    this.#reads = () => {
      const datasets = reads();
      return datasets === undefined
        ? { kind: 'unknown' }
        : { kind: 'known', names: [], datasets };
    };
    this.#outcomes = [...outcomes];
  }
  override async definition(): Promise<string> {
    return this.name;
  }
  override async reads(): Promise<Reads<NamedTarget>> {
    return this.#reads();
  }
  override async skip({ by }: { readonly by: string }): Promise<void> {
    this.#events.push(`${this.name} skipped by ${by}`);
  }
  override failureType(error: unknown): FailureType {
    assert.ok(Error.isError(error));
    return error.cause === 'transient' ? 'transient' : 'system';
  }
  override async refresh({
    trigger,
  }: {
    readonly trigger: RefreshTrigger;
  }): Promise<void> {
    const outcome = this.#outcomes.shift() ?? 'refreshed';
    if (outcome === 'refreshed') {
      this.#events.push(`${this.name} ${trigger.kind}`);
      return;
    }
    this.#events.push(`${this.name} failed`);
    throw new Error('the store refused it', { cause: outcome });
  }
}

// Many datasets that the pipeline refreshes as one.
class NotedTogether extends CompositeDataset<NamedTarget> {
  readonly name: string;
  readonly members: CompositeDataset<NamedTarget>['members'];
  constructor(name: string, members: CompositeDataset<NamedTarget>['members']) {
    super();
    this.name = name;
    this.members = members;
  }
}

test('a clear asks each derived dataset once, in the order they read each other, to remove what it made, skips none below one that fails, and rejects with that one', async () => {
  const events: string[] = [];
  const base = new Noted('base', { events, outcomes: ['transient'] });
  const top = new Noted('top', { events, reads: () => [base] });
  const connection = leftOnly('noted', new ContextSource());
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [connection],
    derived: [top, base],
    admission: new SemaphoreSlim(1),
  });

  await pipeline.clear([]);
  await assert.rejects(
    pipeline.clear(connection.steps),
    (error) => error instanceof DerivedDatasetError && error.dataset === 'base',
  );
  await pipeline.clear(connection.steps);

  assert.deepEqual(events, [
    'base failed',
    'top clear',
    'base clear',
    'top clear',
  ]);
});

// A clock that is at the time of a retry as soon as something waits for it, so a
// run goes through its retries with no wait.
function leapingClock() {
  let leaps = 0;
  return {
    Date: globalThis.Date,
    performance: { now: () => globalThis.performance.now() + leaps },
    setTimeout: (callback: () => void, ms: number) => {
      // The limit of each discovery is no wait of a retry (ADR 0048).
      if (ms === 10 * 60_000)
        return globalThis.setTimeout(callback, ms).unref();
      if (ms < 1_000) return globalThis.setTimeout(callback, ms);
      leaps += ms;
      return globalThis.setTimeout(callback, 0);
    },
    clearTimeout: globalThis.clearTimeout,
  };
}

// A run over one commit, so its derived datasets refresh for the commit, then
// after the pass, and then for each retry.
const runOnce = (derived: readonly DeclaredDataset<NamedTarget>[]) =>
  new Pipeline({
    clock: leapingClock(),
    history: new MemoryHistory(),
    connections: [leftOnly('noted', new ContextSource())],
    derived,
    admission: new SemaphoreSlim(1),
  }).run();

test('each dataset of a chain below one that fails is skipped once by the failed one, and refreshes in the retry that recovers it, as the refresh after the pass that it missed', async () => {
  const events: string[] = [];
  const base = new Noted('base', {
    events,
    outcomes: ['transient', 'transient'],
  });
  const first = new Noted('first', { events, reads: () => [base] });
  const second = new Noted('second', { events, reads: () => [first] });
  const third = new Noted('third', { events, reads: () => [second] });

  await runOnce([third, second, first, base]);

  assert.deepEqual(events, [
    'base failed',
    'first skipped by base',
    'second skipped by base',
    'third skipped by base',
    'base failed',
    'base pass',
    'first pass',
    'second pass',
    'third pass',
  ]);
});

test('a dataset with two failed inputs is skipped by the other one once the first recovers', async () => {
  const events: string[] = [];
  const one = new Noted('one', { events, outcomes: ['system'] });
  const other = new Noted('other', { events, outcomes: ['system', 'system'] });
  const reader = new Noted('reader', { events, reads: () => [one, other] });

  await assert.rejects(runOnce([one, other, reader]), { dataset: 'other' });

  assert.deepEqual(events, [
    'one failed',
    'other failed',
    'reader skipped by one',
    'one pass',
    'other failed',
    'reader skipped by other',
  ]);
});

test('of datasets that tell a circle, the first one of the list is tried again after it failed, and the others then refresh, so none is skipped for ever', async () => {
  const events: string[] = [];
  const list: Noted[] = [];
  const a = new Noted('a', {
    events,
    reads: () => list,
    outcomes: ['system'],
  });
  const b = new Noted('b', { events, reads: () => [a] });
  list.push(b);

  await runOnce([a, b]);

  assert.deepEqual(events, ['a failed', 'b skipped by a', 'a pass', 'b pass']);
});

test('the members after the failed one of a composite are skipped by it, so is a dataset that reads one of them, and a dataset that reads only the member before it refreshes', async () => {
  const events: string[] = [];
  const before = new Noted('before', { events });
  const failing = new Noted('failing', {
    events,
    outcomes: ['system', 'system'],
  });
  const after = new Noted('after', { events });
  const readsBefore = new Noted('reads_before', {
    events,
    reads: () => [before],
  });
  const readsAfter = new Noted('reads_after', { events, reads: () => [after] });

  await assert.rejects(
    runOnce([
      new NotedTogether('together', [before, failing, after]),
      readsBefore,
      readsAfter,
    ]),
    { name: 'DerivedDatasetError', dataset: 'together' },
  );

  assert.deepEqual(events, [
    'before commit',
    'failing failed',
    'after skipped by failing',
    'reads_before commit',
    'reads_after skipped by failing',
    'before pass',
    'failing failed',
    'reads_before pass',
  ]);
});

test('of a composite below a failed dataset, the members that read it are skipped by it, also through each other, and a member that reads none of them refreshes', async () => {
  const events: string[] = [];
  const base = new Noted('base', { events, outcomes: ['system'] });
  const reader = new Noted('reader', { events, reads: () => [base] });
  const below = new Noted('below', { events, reads: () => [reader] });
  const beside = new Noted('beside', { events });

  await runOnce([base, new NotedTogether('together', [reader, below, beside])]);

  assert.deepEqual(events, [
    'base failed',
    'reader skipped by base',
    'below skipped by base',
    'beside commit',
    'base pass',
    'reader pass',
    'below pass',
    'beside pass',
  ]);
});

test('a dataset that failed is skipped once one that it reads fails too, and the run rejects with that one alone', async () => {
  const events: string[] = [];
  const base = new Noted('base', { events, outcomes: ['refreshed', 'system'] });
  const reader = new Noted('reader', {
    events,
    reads: () => [base],
    outcomes: ['transient'],
  });

  await assert.rejects(runOnce([base, reader]), {
    name: 'DerivedDatasetError',
    dataset: 'base',
  });

  assert.deepEqual(events, [
    'base commit',
    'reader failed',
    'base failed',
    'reader skipped by base',
  ]);
});

test('a dataset that failed and waits for the next pass stays failed when one that it reads fails in a retry, and the run rejects with both', async () => {
  const events: string[] = [];
  const base = new Noted('base', {
    events,
    outcomes: ['refreshed', 'refreshed', 'system'],
  });
  const reader = new Noted('reader', {
    events,
    reads: () => [base],
    outcomes: ['refreshed', 'system'],
  });
  const retried = new Noted('retried', {
    events,
    outcomes: ['refreshed', 'transient'],
  });

  await assert.rejects(
    runOnce([base, reader, retried]),
    (error) =>
      error instanceof DerivedDatasetsError &&
      error.errors.map(({ dataset }) => dataset).join() === 'base,reader',
  );

  assert.deepEqual(events.slice(3), [
    'base pass',
    'reader failed',
    'retried failed',
    'base failed',
    'retried pass',
  ]);
});

test('once a dataset recovers while a composite below it waits for the next pass, a member before the failed one refreshes, and a member after it is skipped by the failed one', async () => {
  const events: string[] = [];
  const base = new Noted('base', {
    events,
    outcomes: ['refreshed', 'transient'],
  });
  const early = new Noted('early', { events, reads: () => [base] });
  const broken = new Noted('broken', {
    events,
    outcomes: ['refreshed', 'system'],
  });
  const late = new Noted('late', { events, reads: () => [base] });

  await assert.rejects(
    runOnce([base, new NotedTogether('together', [early, broken, late])]),
    { name: 'DerivedDatasetError', dataset: 'together' },
  );

  assert.deepEqual(events.slice(4), [
    'base failed',
    'early skipped by base',
    'broken failed',
    'late skipped by base',
    'base pass',
    'early pass',
    'late skipped by broken',
  ]);
});

test('a dataset that always fails is tried as often as the limit allows, also when one that it reads fails every second time', async () => {
  const always = Array.from({ length: 100 }, () => 'transient' as const);
  const alone: string[] = [];
  const below: string[] = [];
  const base = new Noted('base', {
    events: below,
    outcomes: always.map((failed, at) => (at % 2 === 0 ? failed : 'refreshed')),
  });

  await assert.rejects(
    runOnce([new Noted('reader', { events: alone, outcomes: always })]),
    { name: 'DerivedDatasetError', dataset: 'reader' },
  );
  await assert.rejects(
    runOnce([
      base,
      new Noted('reader', {
        events: below,
        reads: () => [base],
        outcomes: always,
      }),
    ]),
    { name: /^DerivedDatasets?Error$/ },
  );

  const tries = (events: readonly string[]) =>
    events.filter((event) => event === 'reader failed').length;
  assert.ok(
    tries(below) <= tries(alone),
    `${tries(below)} tries, ${tries(alone)} alone`,
  );
});

test('a skip that the store refuses to record is tried again after the pass, and not in each refresh before the next one', async () => {
  const events: string[] = [];
  class Unrecorded extends Noted {
    override async skip(options: { readonly by: string }): Promise<void> {
      await super.skip(options);
      throw new Error('the store gives no answer');
    }
  }
  const base = new Noted('base', { events, outcomes: ['system', 'system'] });
  const reader = new Unrecorded('reader', { events, reads: () => [base] });
  const retried = new Noted('retried', {
    events,
    outcomes: ['refreshed', 'transient', 'transient', 'transient'],
  });

  await assert.rejects(runOnce([base, reader, retried]), { dataset: 'base' });

  assert.deepEqual(events, [
    'base failed',
    'reader skipped by base',
    'retried commit',
    'base failed',
    'reader skipped by base',
    'retried failed',
    'retried failed',
    'retried failed',
    'retried pass',
  ]);
});

test('the error of a dataset in a circle has one full stop after the text of its store, whether that text ends with one or not', () => {
  const messages = ['no such table: b', "Invalid object name 'b'."].map(
    (text) =>
      new DerivedDatasetError('a', new Error(text), ['a', 'b', 'a']).message,
  );

  assert.deepEqual(messages, [
    'Derived dataset a failed: no such table: b. The datasets read each other in a circle: a -> b -> a',
    "Derived dataset a failed: Invalid object name 'b'. The datasets read each other in a circle: a -> b -> a",
  ]);
});

test('the text of the failed copies ends as a sentence before that of the dataset, however it ends itself', () => {
  const copies = [
    'notes: down',
    'notes: down.',
    'notes: down?',
    'notes: down\n',
  ];

  assert.deepEqual(
    copies.map(
      (text) =>
        new DerivedDatasetError('a', new Error('no'), undefined, text).message,
    ),
    [
      'notes: down. Derived dataset a failed: no',
      'notes: down. Derived dataset a failed: no',
      'notes: down? Derived dataset a failed: no',
      'notes: down. Derived dataset a failed: no',
    ],
  );
});

test('over a list in a right order whose datasets fail and recover, no dataset refreshes after a failed or skipped one that it told it reads, each skip names one that is failed, and at the end each refreshed after all that it really reads', async () => {
  for (let seed = 0; seed < 500; seed += 1) {
    const pick = seeded(seed);
    const events: string[] = [];
    const right: Noted[] = [];
    const really = new Map<string, readonly Noted[]>();
    const wrongly = new Map<string, readonly Noted[]>();
    const silent = new Set<string>();
    const size = 2 + pick(7);
    for (let index = 0; index < size; index += 1) {
      const name = `d${index}`;
      const real = right.filter(() => pick(3) === 0);
      really.set(name, real);
      if (pick(5) === 0) silent.add(name);
      right.push(
        new Noted(name, {
          events,
          reads: () =>
            silent.has(name)
              ? undefined
              : [...real, ...(wrongly.get(name) ?? [])],
          outcomes: Array.from({ length: pick(4) }, () =>
            pick(2) === 0 ? 'transient' : 'refreshed',
          ),
        }),
      );
    }
    for (const { name } of right)
      wrongly.set(
        name,
        right.filter(() => pick(6) === 0),
      );

    await runOnce(right);

    const shown = `seed ${seed}: ${events.join(', ')}`;
    // What each event left of its dataset, and when each last refreshed.
    const left = new Map<string, 'refreshed' | 'failed' | 'skipped'>();
    const last = new Map<string, number>();
    for (const [at, event] of events.entries()) {
      const [name = '', what, , by = ''] = event.split(' ');
      if (what === 'failed') left.set(name, 'failed');
      else if (what === 'skipped') {
        assert.equal(left.get(by), 'failed', `${shown}: at ${at}`);
        left.set(name, 'skipped');
      } else {
        left.set(name, 'refreshed');
        last.set(name, at);
        if (!silent.has(name))
          for (const read of really.get(name) ?? [])
            assert.equal(
              left.get(read.name),
              'refreshed',
              `${shown}: ${name} at ${at} really reads ${read.name}`,
            );
      }
    }
    for (const [name, reads] of really)
      for (const read of reads)
        assert.ok(
          Number(last.get(read.name)) < Number(last.get(name)),
          `${shown}: ${name} is older than ${read.name}, which it really reads`,
        );
  }
});

test('however datasets and members of composites fail, a run ends, and each one that is skipped at its end names one that is failed', async () => {
  for (let seed = 0; seed < 500; seed += 1) {
    const pick = seeded(seed);
    const events: string[] = [];
    const noted: Noted[] = [];
    const declared: DeclaredDataset<NamedTarget>[] = [];
    const size = 2 + pick(4);
    for (let index = 0; index < size; index += 1) {
      const member = (at: number) => {
        const reads = noted.filter(() => pick(3) === 0);
        const one = new Noted(`d${index}m${at}`, {
          events,
          reads: () => reads,
          outcomes: Array.from({ length: pick(6) }, () => {
            const outcome = pick(4);
            if (outcome === 0) return 'system';
            return outcome === 1 ? 'transient' : 'refreshed';
          }),
        });
        noted.push(one);
        return one;
      };
      const first = member(0);
      const others = Array.from({ length: pick(3) }, (_, at) => member(at + 1));
      declared.push(
        others.length === 0
          ? first
          : new NotedTogether(`d${index}`, [first, ...others]),
      );
    }

    await runOnce(declared).catch((error: unknown) => {
      assert.ok(
        error instanceof DerivedDatasetError ||
          error instanceof DerivedDatasetsError,
        `seed ${seed}: ${String(error)}`,
      );
    });

    const left = new Map(
      events.map((event) => {
        const [name = '', what, , by] = event.split(' ');
        return [name, { what, by }];
      }),
    );
    for (const [name, { what, by }] of left)
      if (what === 'skipped')
        assert.equal(
          left.get(String(by))?.what,
          'failed',
          `seed ${seed}: ${name} in ${events.join(', ')}`,
        );
  }
});

test('a refresh for a commit passes over a dataset that failed, and skips the one that reads it, listed before it, once for all commits', async (t) => {
  const refreshed: string[] = [];
  class Refused extends DerivedDataset<NamedTarget> {
    readonly name = 'refused';
    readonly into = new DrainingDestination();
    readonly relations: readonly string[] = [];
    override async definition(): Promise<string> {
      return this.name;
    }
    override async reads(): Promise<Reads<NamedTarget>> {
      return { kind: 'known', names: [], datasets: [] };
    }
    override async skip(): Promise<void> {}
    override failureType(): FailureType {
      return 'system';
    }
    override async refresh(): Promise<void> {
      refreshed.push(this.name);
      throw new Error('the store refused the derived SQL');
    }
  }
  const refused = new Refused();
  const reader = new Noted('reader', {
    events: refreshed,
    reads: () => [refused],
  });
  const beside = new Told('beside', refreshed, () => ({
    kind: 'known',
    names: [],
    datasets: [],
  }));
  // Two commits, each held until the refresh that it asked for reached the
  // dataset beside the failed one.
  class Committing extends ContextSource {
    protected override async *extract(
      configuration: CopyConfiguration,
    ): AsyncIterable<SourceMessage> {
      const stream = configuration.stream.name;
      for (const at of [1, 2]) {
        yield record(stream, `${stream}-${at}`);
        yield checkpoint(stream, at);
        await waitFor(
          () =>
            assert.ok(
              refreshed.filter((name) => name === 'beside').length >= at,
            ),
          { signal: t.signal, interval: 1 },
        );
      }
    }
  }
  const source = new Committing();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [
      new Connection({
        name: 'committing',
        source,
        destination: new DrainingDestination(),
        steps: [
          new Copy(source.left, new NamedTarget('left'), {
            id: 'left',
            syncMode: 'incremental',
            destinationSyncMode: 'append',
          }),
        ],
      }),
    ],
    derived: [reader, refused, beside],
    admission: new SemaphoreSlim(1),
  });

  await assert.rejects(pipeline.run(), {
    name: 'DerivedDatasetError',
    dataset: 'refused',
  });

  assert.deepEqual(refreshed, [
    'refused',
    'reader skipped by refused',
    'beside',
    'beside',
    'refused',
    'beside',
  ]);
});

test('under a watch, a dataset that keeps failing is tried again by the refresh after the pass, not at each commit, and is yielded once', async (t) => {
  const tries: string[] = [];
  class Refused extends DerivedDataset<NamedTarget> {
    readonly name = 'refused';
    readonly into = new DrainingDestination();
    readonly relations: readonly string[] = [];
    override async definition(): Promise<string> {
      return this.name;
    }
    override async reads(): Promise<Reads<NamedTarget>> {
      return { kind: 'known', names: [], datasets: [] };
    }
    override async skip(): Promise<void> {}
    override failureType(): FailureType {
      return 'system';
    }
    override async refresh({
      trigger,
    }: {
      readonly trigger: RefreshTrigger;
    }): Promise<void> {
      tries.push(trigger.kind);
      throw new Error('the store refused the derived SQL');
    }
  }
  class After extends DerivedDataset<NamedTarget> {
    readonly name = 'after';
    readonly into = new DrainingDestination();
    readonly relations: readonly string[] = [];
    override async definition(): Promise<string> {
      return this.name;
    }
    override async reads(): Promise<Reads<NamedTarget>> {
      return { kind: 'known', names: [], datasets: [] };
    }
    override async skip(): Promise<void> {}
    override failureType(): FailureType {
      return 'system';
    }
    refreshes = 0;
    override async refresh(): Promise<void> {
      this.refreshes += 1;
    }
  }
  const after = new After();
  // One pass of three commits, each held until the refresh that it asked
  // for reached the dataset after the failed one, as a long crawl commits.
  class Committing extends Watching {
    protected override async *extract(
      configuration: CopyConfiguration,
    ): AsyncIterable<SourceMessage> {
      const stream = configuration.stream.name;
      for (const at of [1, 2, 3]) {
        yield record(stream, `${stream}-${at}`);
        yield checkpoint(stream, at);
        await waitFor(() => assert.ok(after.refreshes >= at), {
          signal: t.signal,
          interval: 1,
        });
      }
    }
  }
  const source = new Committing();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [
      new Connection({
        name: 'committing',
        source,
        destination: new DrainingDestination(),
        steps: [
          new Copy(source.left, new NamedTarget('left'), {
            id: 'left',
            syncMode: 'incremental',
            destinationSyncMode: 'append',
          }),
        ],
      }),
    ],
    derived: [new Refused(), after],
    admission: new SemaphoreSlim(1),
  });
  const controller = new AbortController();

  const watch = untilAborted(
    Array.fromAsync(
      pipeline.watch({ signal: controller.signal }),
      ({ kind }) => kind,
    ),
    t.signal,
  );
  await waitFor(() => assert.ok(tries.includes('pass')), {
    signal: t.signal,
    interval: 1,
  });
  controller.abort();
  const events = await watch;

  assert.deepEqual(tries, ['commit', 'pass']);
  assert.deepEqual(events.toSorted(), ['pass', 'refresh']);
});

test('a run whose copy failed and whose dataset failed rejects with the dataset failure, after every dataset refreshed', async () => {
  const refused = new Error('the store refused the derived SQL');
  const refreshed: string[] = [];
  class Refused extends DerivedDataset<NamedTarget> {
    readonly name = 'refused';
    readonly into = new DrainingDestination();
    readonly relations: readonly string[] = [];
    override async definition(): Promise<string> {
      return this.name;
    }
    override async reads(): Promise<Reads<NamedTarget>> {
      return { kind: 'known', names: [], datasets: [] };
    }
    override async skip(): Promise<void> {}
    override failureType(): FailureType {
      return 'system';
    }
    override async refresh(): Promise<void> {
      refreshed.push(this.name);
      throw refused;
    }
  }
  class After extends DerivedDataset<NamedTarget> {
    readonly name = 'after';
    readonly into = new DrainingDestination();
    readonly relations: readonly string[] = [];
    override async definition(): Promise<string> {
      return this.name;
    }
    override async reads(): Promise<Reads<NamedTarget>> {
      return { kind: 'known', names: [], datasets: [] };
    }
    override async skip(): Promise<void> {}
    override failureType(): FailureType {
      return 'system';
    }
    override async refresh(): Promise<void> {
      refreshed.push(this.name);
    }
  }
  const history = new MemoryHistory();
  const pipeline = new Pipeline({
    clock: globalThis,
    history,
    connections: [
      leftOnly(
        'failing',
        new ContextSource({ left: [new Error('the store is gone')] }),
      ),
    ],
    derived: [new Refused(), new After()],
    admission: new SemaphoreSlim(1),
  });

  const error = await pipeline.run().then(
    () => assert.fail('the run reported nothing'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof DerivedDatasetError, String(error));
  assert.deepEqual(
    {
      dataset: error.dataset,
      cause: error.cause,
      refreshed,
      recorded: history.log.at(-1),
    },
    {
      dataset: 'refused',
      cause: refused,
      refreshed: ['refused', 'after'],
      recorded: 'finish failing failed',
    },
  );
});

test("a run whose dataset's failureType throws rejects with that error, and leaves no rejection unhandled", async () => {
  const broken = new Error('failureType has a bug');
  class Misclassifying extends DerivedDataset<NamedTarget> {
    readonly name = 'misclassifying';
    readonly into = new DrainingDestination();
    readonly relations: readonly string[] = [];
    override async definition(): Promise<string> {
      return this.name;
    }
    override async reads(): Promise<Reads<NamedTarget>> {
      return { kind: 'known', names: [], datasets: [] };
    }
    override async skip(): Promise<void> {}
    override failureType(): FailureType {
      throw broken;
    }
    override async refresh(): Promise<void> {
      throw new Error('the store refused the derived SQL');
    }
  }
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [leftOnly('test', new ContextSource())],
    derived: [new Misclassifying()],
    admission: new SemaphoreSlim(1),
  });
  const unhandled: unknown[] = [];
  const listener = (reason: unknown) => {
    unhandled.push(reason);
  };
  process.on('unhandledRejection', listener);
  try {
    const error = await pipeline.run().then(
      () => assert.fail('the run resolved'),
      (error: unknown) => error,
    );
    // Node.js reports an unhandled rejection once the microtasks ran.
    await setImmediate();

    assert.equal(error, broken);
    assert.deepEqual(unhandled, []);
  } finally {
    process.off('unhandledRejection', listener);
  }
});

// A source whose left stream commits one record and then loses its store, a
// failure that it calls transient, on each of its first reads up to failing,
// and loads on each read after them.
class Dropping extends ContextSource {
  readonly dropped = new Error('the store dropped the connection');
  readonly failing: number;
  reads = 0;

  constructor(failing: number) {
    super();
    this.failing = failing;
  }

  override failureType(error: unknown): FailureType {
    return error === this.dropped ? 'transient' : 'system';
  }

  protected override async *extract(
    configuration: CopyConfiguration,
    state: unknown,
    partition: null,
    context: ReadContext,
  ): AsyncGenerator<SourceMessage> {
    if (configuration.stream !== this.left) {
      yield* super.extract(configuration, state, partition, context);
      return;
    }
    this.reads += 1;
    yield record('left', `left-${this.reads}`);
    yield checkpoint('left', this.reads);
    if (this.reads <= this.failing) throw this.dropped;
  }
}

// One incremental copy of the left stream of source, so that each checkpoint
// commits the record before it.
const leftIncremental = (name: string, source: ContextSource) =>
  new Connection({
    name,
    source,
    destination: new DrainingDestination(),
    steps: [
      new Copy(source.left, new NamedTarget(`${name}-left`), {
        id: `${name}-left`,
        syncMode: 'incremental',
        destinationSyncMode: 'append',
      }),
    ],
  });

// The clock of a run whose waits for a retry, its timers of 5 s or more, the
// test sees: the length of each goes into waits, and started opens at the
// first. Such a timer fires at once, or never when held, until a stop clears
// it. Each other timer runs on globalThis.
function retryClock({ held }: { held: boolean }) {
  const waits: number[] = [];
  const started = new Latch();
  const clock = {
    Date: globalThis.Date,
    performance: globalThis.performance,
    setTimeout: (callback: () => void, ms: number) => {
      if (ms < 5_000) return globalThis.setTimeout(callback, ms);
      // The limit of each discovery at the start of a run or a watch, which
      // these sources end at once, is no wait of a retry (ADR 0048).
      if (ms === 10 * 60_000)
        return globalThis.setTimeout(callback, ms).unref();
      waits.push(ms);
      started.open();
      return held
        ? globalThis.setTimeout(callback, 2 ** 31 - 1).unref()
        : globalThis.setTimeout(callback, 0);
    },
    clearTimeout: globalThis.clearTimeout,
  };
  return { clock, waits, started };
}

test('a run whose copy fails for a transient reason at each attempt rejects after 5 attempts, which the history records each, with one wait of the back-off before each next attempt', async () => {
  const { clock, waits } = retryClock({ held: false });
  const source = new Dropping(Number.POSITIVE_INFINITY);
  const history = new MemoryHistory();
  const pipeline = new Pipeline({
    clock,
    history,
    connections: [leftIncremental('dropping', source)],
    admission: new SemaphoreSlim(1),
  });

  const error = await pipeline.run().then(
    () => assert.fail('the run resolved'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof PipelineError, String(error));
  assert.deepEqual(
    {
      failures: error.results.map(({ failures }) =>
        failures.map(({ error, failureType }) => [error, failureType]),
      ),
      reads: source.reads,
      finished: history.log.filter((line) => line.startsWith('finish')).length,
      // Each wait is drawn from the second half of 10 s, 30 s, 90 s and 270 s.
      waits: waits.map(
        (ms, index) => ms >= 5_000 * 3 ** index && ms <= 10_000 * 3 ** index,
      ),
    },
    {
      failures: [[[source.dropped, 'transient']]],
      reads: 5,
      finished: 5,
      waits: [true, true, true, true],
    },
  );
});

test("a run whose signal aborts while a copy waits for its retry rejects with the signal's reason, and begins no further attempt", async (t) => {
  const { clock, started } = retryClock({ held: true });
  const source = new Dropping(Number.POSITIVE_INFINITY);
  const pipeline = new Pipeline({
    clock,
    history: new MemoryHistory(),
    connections: [leftIncremental('dropping', source)],
    admission: new SemaphoreSlim(1),
  });
  const controller = new AbortController();
  const reason = new Error('the host stops');

  // A wait that the abort does not end holds the run until the test's limit.
  const run = untilAborted(
    pipeline.run({ signal: controller.signal }),
    t.signal,
  ).then(
    () => assert.fail('the run resolved'),
    (error: unknown) => error,
  );
  await started.wait();
  controller.abort(reason);
  const error = await run;

  assert.equal(error, reason);
  assert.equal(source.reads, 1);
});

test('a run whose other connection escalates a failure while a copy waits for its retry rejects with the escalated failure, and the copy begins no further attempt', async (t) => {
  const { clock, started } = retryClock({ held: true });
  const escalated = new EscalatedFailure(new Error('a newer host runs'));
  // A source whose read opens once the copy of the other connection waits
  // for its retry, and whose left stream then escalates.
  class Escalating extends ContextSource {
    protected override async open(
      streams: readonly Stream[],
      signal: AbortSignal | undefined,
      states: { get(stream: string): unknown },
    ): Promise<ReadContext> {
      await started.wait();
      return super.open(streams, signal, states);
    }
  }
  const source = new Dropping(Number.POSITIVE_INFINITY);
  const pipeline = new Pipeline({
    clock,
    history: new MemoryHistory(),
    connections: [
      leftIncremental('dropping', source),
      leftOnly('escalating', new Escalating({ left: [escalated] })),
    ],
    admission: new SemaphoreSlim(2),
  });

  // A wait that the escalation does not end holds the run until the test's
  // limit.
  const error = await untilAborted(pipeline.run(), t.signal).then(
    () => assert.fail('the run resolved'),
    (error: unknown) => error,
  );

  assert.equal(error, escalated);
  assert.equal(source.reads, 1);
});

test('a run gives a copy that loaded at its second attempt with the records that both attempts committed', async () => {
  const { clock } = retryClock({ held: false });
  const source = new Dropping(1);
  const pipeline = new Pipeline({
    clock,
    history: new MemoryHistory(),
    connections: [leftIncremental('dropping', source)],
    admission: new SemaphoreSlim(1),
  });

  const results = await pipeline.run();

  assert.deepEqual(
    {
      reads: source.reads,
      results: results.map(({ copy, count, deleted }) => [
        copy.id,
        count,
        deleted,
      ]),
    },
    { reads: 2, results: [['dropping-left', 2, 0]] },
  );
});

// A sync history whose first failing installs reject with failure, and which
// types each error as failureType.
class Uninstallable extends MemoryHistory {
  installs = 0;
  readonly #failure: unknown;
  readonly #failing: number;
  readonly #failureType: FailureType;

  constructor(failure: unknown, failing: number, failureType: FailureType) {
    super();
    this.#failure = failure;
    this.#failing = failing;
    this.#failureType = failureType;
  }

  override async install(): Promise<void> {
    this.installs += 1;
    if (this.installs <= this.#failing) throw this.#failure;
  }

  override failureType(): FailureType {
    return this.#failureType;
  }
}

test('a watch whose sync history fails to install for a transient reason installs it again on the back-off of its retries, and runs its first pass once it installed', async (t) => {
  const { clock, waits } = retryClock({ held: false });
  const history = new Uninstallable(
    new Error('write CONNECT_TIMEOUT'),
    2,
    'transient',
  );
  const pipeline = new Pipeline({
    clock,
    history,
    connections: [leftOnly('notes', new Watching())],
    admission: new SemaphoreSlim(1),
  });
  const controller = new AbortController();
  const watch = pipeline.watch({ signal: controller.signal });

  try {
    // A watch that installs no more holds the test until its limit.
    const first = await untilAborted(watch.next(), t.signal);

    assert.deepEqual(
      {
        event: first.done ? undefined : first.value.kind,
        installs: history.installs,
        // Each wait is drawn from the second half of 10 s and of 30 s.
        waits: waits.map(
          (ms, index) => ms >= 5_000 * 3 ** index && ms <= 10_000 * 3 ** index,
        ),
      },
      { event: 'pass', installs: 3, waits: [true, true] },
    );
  } finally {
    controller.abort();
    await watch.return(undefined);
  }
});

void test.each(['config', 'system'] as const, (failureType) =>
  test(`a watch whose sync history fails to install for a ${failureType} reason rejects with that failure, and installs it no more`, async () => {
    const { clock, waits } = retryClock({ held: false });
    const failure = new Error('permission denied for schema elt');
    // A second install succeeds, so a watch that installs again goes on.
    const history = new Uninstallable(failure, 1, failureType);
    const pipeline = new Pipeline({
      clock,
      history,
      connections: [leftOnly('notes', new Watching())],
      admission: new SemaphoreSlim(1),
    });
    const controller = new AbortController();
    const watch = pipeline.watch({ signal: controller.signal });

    try {
      const error = await watch.next().then(
        () => assert.fail('the watch went on'),
        (error: unknown) => error,
      );

      assert.deepEqual(
        { error, installs: history.installs, waits },
        { error: failure, installs: 1, waits: [] },
      );
    } finally {
      controller.abort();
      await watch.return(undefined);
    }
  }),
);

test('a watch whose sync history escalates a failure at its install rejects with it, also when the history types it transient', async () => {
  const { clock, waits } = retryClock({ held: false });
  const escalated = new EscalatedFailure(new Error('a newer host runs'));
  // A second install succeeds, so a watch that installs again goes on.
  const history = new Uninstallable(escalated, 1, 'transient');
  const pipeline = new Pipeline({
    clock,
    history,
    connections: [leftOnly('notes', new Watching())],
    admission: new SemaphoreSlim(1),
  });
  const controller = new AbortController();
  const watch = pipeline.watch({ signal: controller.signal });

  try {
    const error = await watch.next().then(
      () => assert.fail('the watch went on'),
      (error: unknown) => error,
    );

    assert.deepEqual(
      { error, installs: history.installs, waits },
      { error: escalated, installs: 1, waits: [] },
    );
  } finally {
    controller.abort();
    await watch.return(undefined);
  }
});

test('a watch whose signal aborts while its sync history waits to install again ends with no error, and installs it no more', async (t) => {
  const { clock, started } = retryClock({ held: true });
  // A second install succeeds, so a watch that installs again after the
  // abort shows it in installs.
  const history = new Uninstallable(
    new Error('write CONNECT_TIMEOUT'),
    1,
    'transient',
  );
  const pipeline = new Pipeline({
    clock,
    history,
    connections: [leftOnly('notes', new Watching())],
    admission: new SemaphoreSlim(1),
  });
  const controller = new AbortController();
  const watch = pipeline.watch({ signal: controller.signal });

  try {
    // A wait that the abort does not end holds the watch until the test's
    // limit.
    const next = untilAborted(watch.next(), t.signal);
    await started.wait();
    controller.abort();
    const ended = await next;

    assert.deepEqual(
      { ended, installs: history.installs },
      { ended: { done: true, value: undefined }, installs: 1 },
    );
  } finally {
    await watch.return(undefined);
  }
});

// A clock on which each wait of 5 s or more, as each wait for a retry is, takes
// no real time: its timer fires at once and moves performance.now() by its
// length, which goes into waits. Each shorter timer runs on globalThis and
// does not move performance.now().
function skippingClock() {
  const waits: number[] = [];
  let monotonic = 0;
  const clock = {
    Date: globalThis.Date,
    performance: { now: () => monotonic },
    setTimeout: (callback: () => void, ms: number) => {
      if (ms < 5_000) return globalThis.setTimeout(callback, ms);
      // The limit of a discovery, as in retryClock.
      if (ms === 10 * 60_000)
        return globalThis.setTimeout(callback, ms).unref();
      waits.push(ms);
      return globalThis.setTimeout(() => {
        monotonic += ms;
        callback();
      }, 0);
    },
    clearTimeout: globalThis.clearTimeout,
  };
  return { clock, waits };
}

// Whether each wait is drawn from the second half of its delay: 10 s after the
// first failure in a row, then 30, 90 and 270 s, and 5 minutes after each
// further one.
const onBackoff = (waits: readonly number[]) =>
  waits.map((ms, index) => {
    const delay = Math.min(10_000 * 3 ** index, 5 * 60_000);
    return ms >= delay / 2 && ms <= delay;
  });

// The failure types of each copy of the next count passes of a watch.
async function watchedTypes(
  watch: AsyncGenerator<WatchEvent<NamedTarget>>,
  count: number,
  signal: AbortSignal,
): Promise<(readonly FailureType[])[]> {
  const types: (readonly FailureType[])[] = [];
  while (types.length < count) {
    // A watch that loads the stream no more holds the test until its limit.
    const next = await untilAborted(watch.next(), signal);
    assert.ok(!next.done, 'the watch ended');
    if (next.value.kind !== 'pass') continue;
    types.push(
      ...next.value.outcomes.map(({ failures }) =>
        failures.map(({ failureType }) => failureType),
      ),
    );
  }
  return types;
}

test('a watch whose warehouse is away for more than 5 tries keeps trying a stream that does not change, waits at most 5 minutes before each try, reads nothing of the source meanwhile, and loads it once the warehouse answers', async (t) => {
  const { clock, waits } = skippingClock();
  // A history in a warehouse that no pass can reach at its first tries.
  class Away extends MemoryHistory {
    tries = 0;

    override failureType(): FailureType {
      return 'transient';
    }

    override async begin(
      connection: Connection<NamedTarget>,
      copies: readonly DeclaredCopy<NamedTarget>[],
    ): Promise<RecordedPass<NamedTarget>> {
      this.tries += 1;
      if (this.tries <= 8) throw new Error('write CONNECT_TIMEOUT');
      return super.begin(connection, copies);
    }
  }
  const history = new Away();
  const source = new Watching();
  const pipeline = new Pipeline({
    clock,
    history,
    connections: [leftOnly('calendar', source)],
    admission: new SemaphoreSlim(1),
  });
  const controller = new AbortController();
  const watch = pipeline.watch({ signal: controller.signal });

  try {
    const types = await watchedTypes(watch, 9, t.signal);

    assert.deepEqual(
      {
        types,
        waits: onBackoff(waits),
        opened: source.opened.length,
        log: history.log,
      },
      {
        types: [...Array.from({ length: 8 }, () => ['transient']), []],
        waits: Array.from({ length: 8 }, () => true),
        opened: 1,
        log: ['begin calendar left:test', 'finish calendar succeeded'],
      },
    );
  } finally {
    controller.abort();
    await watch.return(undefined);
  }
});

// A source of one gauge whose left stream fails at each read, for the reasons
// that types names in turn, and for a system one from then on.
class Failing extends ContextSource {
  readonly gauge = new UpstreamGauge(() => 0);
  readonly #types: readonly FailureType[];

  constructor(types: readonly FailureType[]) {
    super();
    this.#types = types;
  }

  override changeSignals(streams: readonly Stream[]): ChangeSignal[] {
    return [{ gauge: this.gauge, streams, interval: 5, timeout: 5 }];
  }

  override failureType(): FailureType {
    return this.#types[this.opened.length - 1] ?? 'system';
  }

  protected override async *extract(): AsyncIterable<SourceMessage> {
    yield record('left', 'left-1');
    throw new Error('the left store failed');
  }
}

const system: readonly FailureType[] = Array.from(
  { length: 5 },
  () => 'system',
);

void test.each(
  [
    ['5 times in a row for a system reason', system],
    [
      '4 times for a system reason, then for a transient one, which ends the row, then 5 times for a system reason',
      [...system.slice(1), 'transient', ...system],
    ],
  ] as const,
  ([reasons, types]) =>
    test(`a watch loads a stream that does not change no more once its copy failed ${reasons}`, async (t) => {
      const { clock, waits } = skippingClock();
      const source = new Failing(types);
      const pipeline = new Pipeline({
        clock,
        history: new MemoryHistory(),
        connections: [leftOnly('notes', source)],
        admission: new SemaphoreSlim(1),
      });
      const controller = new AbortController();
      const watch = pipeline.watch({ signal: controller.signal });

      try {
        const passes = await watchedTypes(watch, types.length, t.signal);
        // The watch sets the timer of a retry as soon as it goes on, and that
        // timer fires at once, so a retry would come before these checks.
        const next = watch.next();
        const checks = source.gauge.reads.length;
        await waitFor(() => assert.ok(source.gauge.reads.length > checks + 5), {
          signal: t.signal,
          interval: 1,
        });
        const opened = source.opened.length;
        controller.abort();
        const ended = await next;

        assert.deepEqual(
          { passes, opened, waits: onBackoff(waits), ended: ended.done },
          {
            passes: types.map((type) => [type]),
            opened: types.length,
            waits: types.slice(1).map(() => true),
            ended: true,
          },
        );
      } finally {
        controller.abort();
        await watch.return(undefined);
      }
    }),
);

test('a watch keeps trying a dataset whose store is away for more than 5 tries, with no pass meanwhile, and waits at most 5 minutes before each try', async (t) => {
  const { clock, waits } = skippingClock();
  const made = new Latch();
  class Away extends DerivedDataset<NamedTarget> {
    readonly name = 'away';
    readonly into = new DrainingDestination();
    readonly relations: readonly string[] = [];
    passes = 0;
    override async definition(): Promise<string> {
      return this.name;
    }
    override async reads(): Promise<Reads<NamedTarget>> {
      return { kind: 'known', names: [], datasets: [] };
    }
    override async skip(): Promise<void> {}
    override failureType(): FailureType {
      return 'transient';
    }
    override async refresh({
      trigger,
    }: {
      readonly trigger: RefreshTrigger;
    }): Promise<void> {
      if (trigger.kind !== 'pass') return;
      this.passes += 1;
      if (this.passes <= 8) throw new Error('write CONNECT_TIMEOUT');
      made.open();
    }
  }
  const away = new Away();
  const source = new Watching();
  const pipeline = new Pipeline({
    clock,
    history: new MemoryHistory(),
    connections: [leftOnly('calendar', source)],
    derived: [away],
    admission: new SemaphoreSlim(1),
  });
  const controller = new AbortController();
  const events = Array.fromAsync(
    pipeline.watch({ signal: controller.signal }),
    ({ kind }) => kind,
  );

  try {
    // A watch that tries the dataset no more holds the test until its limit.
    await untilAborted(made.wait(), t.signal);
    controller.abort();
    const kinds = await events;

    assert.deepEqual(
      {
        kinds: kinds.toSorted(),
        passes: away.passes,
        waits: onBackoff(waits),
        opened: source.opened.length,
      },
      {
        kinds: ['pass', 'refresh'],
        passes: 9,
        waits: Array.from({ length: 8 }, () => true),
        opened: 1,
      },
    );
  } finally {
    controller.abort();
    await events;
  }
});

test('a dataset whose retry came due while the refresh after the pass still ran is tried again at once when that refresh ends, with a wait of 0 and no TimeoutNegativeWarning', async () => {
  // The clock moves on by an hour while the dataset after the failed one
  // refreshes, as a long refresh or a Mac sleep moves it, so the retry is
  // due before the refresh ends.
  let skew = 0;
  let retried = false;
  const waits: number[] = [];
  const clock = {
    Date: globalThis.Date,
    performance: { now: () => globalThis.performance.now() + skew },
    setTimeout: (callback: () => void, ms: number) => {
      if (skew > 0 && !retried) waits.push(ms);
      return globalThis.setTimeout(callback, ms);
    },
    clearTimeout: globalThis.clearTimeout,
  };
  const tries: string[] = [];
  class Dropped extends DerivedDataset<NamedTarget> {
    readonly name = 'dropped';
    readonly into = new DrainingDestination();
    readonly relations: readonly string[] = [];
    override async definition(): Promise<string> {
      return this.name;
    }
    override async reads(): Promise<Reads<NamedTarget>> {
      return { kind: 'known', names: [], datasets: [] };
    }
    override async skip(): Promise<void> {}
    override failureType(): FailureType {
      return 'transient';
    }
    override async refresh({
      trigger,
    }: {
      readonly trigger: RefreshTrigger;
    }): Promise<void> {
      if (trigger.kind !== 'pass') return;
      tries.push(trigger.kind);
      if (tries.length === 1)
        throw new Error('the store dropped the connection');
      retried = true;
    }
  }
  class Long extends DerivedDataset<NamedTarget> {
    readonly name = 'long';
    readonly into = new DrainingDestination();
    readonly relations: readonly string[] = [];
    override async definition(): Promise<string> {
      return this.name;
    }
    override async reads(): Promise<Reads<NamedTarget>> {
      return { kind: 'known', names: [], datasets: [] };
    }
    override async skip(): Promise<void> {}
    override failureType(): FailureType {
      return 'system';
    }
    override async refresh({
      trigger,
    }: {
      readonly trigger: RefreshTrigger;
    }): Promise<void> {
      if (trigger.kind === 'pass' && skew === 0) skew = 60 * 60_000;
    }
  }
  const pipeline = new Pipeline({
    clock,
    history: new MemoryHistory(),
    connections: [leftOnly('long', new ContextSource())],
    derived: [new Dropped(), new Long()],
    admission: new SemaphoreSlim(1),
  });
  // The tests of a file share the process, so another one can warn meanwhile.
  let warned = false;
  const listener = (warning: Error) => {
    warned ||= warning.name === 'TimeoutNegativeWarning';
  };
  process.on('warning', listener);

  try {
    await pipeline.run();
    // A warning is emitted on the next tick after its timer was set.
    await setImmediate();

    assert.deepEqual(
      { tries, waits, warned },
      { tries: ['pass', 'pass'], waits: [0], warned: false },
    );
  } finally {
    process.off('warning', listener);
  }
});

test('a stopped watch ends only once the derived refresh it started has ended', async () => {
  const started = new Latch();
  const aborted = new Latch();
  const released = new Latch();
  const events: string[] = [];
  class Held extends DerivedDataset<NamedTarget> {
    readonly name = 'held';
    readonly into = new DrainingDestination();
    readonly relations: readonly string[] = [];
    override async definition(): Promise<string> {
      return this.name;
    }
    override async reads(): Promise<Reads<NamedTarget>> {
      return { kind: 'known', names: [], datasets: [] };
    }
    override async skip(): Promise<void> {}
    override failureType(): FailureType {
      return 'system';
    }
    override async refresh(): Promise<void> {
      started.open();
      await released.wait();
      events.push('refresh ended');
    }
  }
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [leftOnly('reading', new Watching())],
    derived: [new Held()],
    admission: new SemaphoreSlim(1),
  });
  const controller = new AbortController();

  const watched = (async () => {
    for await (const event of pipeline.watch({ signal: controller.signal })) {
      if (event.kind !== 'pass') continue;
      await started.wait();
      controller.abort();
      aborted.open();
    }
    events.push('watch ended');
  })();
  await aborted.wait();
  // A watch that did not wait for its refresh would end in this turn.
  await setImmediate();
  released.open();
  await watched;

  assert.deepEqual(events, ['refresh ended', 'watch ended']);
});

test('a stopping watch ends the pass it is running, which the extract sees and the history records cancelled', async () => {
  const reading = new Latch();
  const seen: unknown[] = [];
  class Reading extends Watching {
    protected override async *extract(
      configuration: CopyConfiguration,
      _state: unknown,
      _partition: null,
      _context: ReadContext,
      signal?: AbortSignal,
    ) {
      reading.open();
      // A long read, as a scan of a large store is: it ends when the run's
      // signal stops it, or after 5 s.
      await new Promise<void>((resolve) => {
        const timer = setTimeout(resolve, 5_000);
        signal?.addEventListener(
          'abort',
          () => {
            clearTimeout(timer);
            resolve();
          },
          { once: true },
        );
      });
      seen.push(signal?.reason);
      yield record(configuration.stream.name, 'late');
    }
  }
  const history = new MemoryHistory();
  const pipeline = new Pipeline({
    clock: globalThis,
    history,
    connections: [leftOnly('reading', new Reading())],
    admission: new SemaphoreSlim(1),
  });
  const controller = new AbortController();
  const removed = new Error('the user removed this connector');

  const watching = Array.fromAsync(
    pipeline.watch({ signal: controller.signal }),
  );
  await reading.wait();
  controller.abort(removed);
  const outcome = await watching.then(
    () => 'ended',
    (error: unknown) => error,
  );

  assert.equal(outcome, 'ended');
  assert.deepEqual(seen, [removed]);
  assert.ok(
    history.log.includes('finish reading cancelled'),
    history.log.join('\n'),
  );
});

test("breaking a watch's loop ends the pass another connection is running, recorded cancelled", async () => {
  const reading = new Latch();
  class Quick extends Watching {}
  class Reading extends Quick {
    protected override async *extract(
      configuration: CopyConfiguration,
      _state: unknown,
      _partition: null,
      _context: ReadContext,
      signal?: AbortSignal,
    ) {
      reading.open();
      // A long read: it ends when the run's signal stops it, or after 5 s.
      await new Promise<void>((resolve) => {
        const timer = setTimeout(resolve, 5_000);
        signal?.addEventListener(
          'abort',
          () => {
            clearTimeout(timer);
            resolve();
          },
          { once: true },
        );
      });
      yield record(configuration.stream.name, 'late');
    }
  }
  const history = new MemoryHistory();
  const pipeline = new Pipeline({
    clock: globalThis,
    history,
    connections: [
      leftOnly('quick', new Quick()),
      leftOnly('reading', new Reading()),
    ],
    admission: new SemaphoreSlim(2),
  });

  const consumed = (async () => {
    for await (const event of pipeline.watch({
      signal: new AbortController().signal,
    })) {
      if (event.kind !== 'pass') continue;
      await reading.wait();
      break;
    }
  })();
  const outcome = await consumed.then(() => 'ended');

  assert.equal(outcome, 'ended');
  assert.ok(
    history.log.includes('finish reading cancelled'),
    history.log.join('\n'),
  );
});

test('an invalid connection stops the whole pipeline before any read, and is recorded against that connection', async () => {
  const history = new MemoryHistory();
  const valid = new ContextSource();
  const invalid = new ContextSource();
  const pipeline = new Pipeline({
    clock: globalThis,
    history,
    connections: [
      leftOnly('valid', valid),
      new Connection({
        name: 'invalid',
        source: invalid,
        destination: new DrainingDestination(),
        steps: [
          new Copy(invalid.left, new NamedTarget('invalid-left'), {
            syncMode: 'incremental',
            destinationSyncMode: 'append',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(2),
  });

  await assert.rejects(pipeline.run(), {
    message: 'Incremental copies require a stable id',
  });

  assert.deepEqual(valid.opened, []);
  assert.deepEqual(invalid.opened, []);
  assert.deepEqual(history.log, [
    'begin invalid left:test',
    'fail invalid Incremental copies require a stable id',
  ]);
});

test('a partitioned stream that lists no partitions reads nothing, and a later read reads a partition that its source lists by then from its start', async () => {
  const source = new Sites();
  source.sites.splice(0);
  const destination = new DrainingDestination();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new MemoryHistory(),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(source.pages, new NamedTarget('pages'), {
            id: 'pages',
            syncMode: 'incremental',
            destinationSyncMode: 'append',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  await pipeline.run();
  const empty = source.received.splice(0);
  source.sites.push('a');
  await pipeline.run();

  assert.deepEqual(empty, []);
  assert.deepEqual(source.received, [['a', null]]);
});

test('a reading reads the asked position when the store reads it exactly, else the newest one, and a store with no position or a position past its newest commit gives the reason', () => {
  const file = { engine: 'SQLite', noun: 'file' };
  const loaded = numbering({
    epoch: 'e',
    minValid: 0,
    expiredBy: null,
    settled: 4,
    spans: [
      { first: 1, last: 2 },
      { first: 3, last: 4 },
    ],
  });
  const opening = numbering({
    epoch: 'e',
    minValid: 0,
    expiredBy: null,
    settled: 1,
    spans: [{ first: 1, last: null }],
  });

  const newest = readingNumber(loaded, undefined, file, 'the file');
  const asked = readingNumber(
    loaded,
    parsePosition('e:2', file),
    file,
    'the file',
  );
  const past = readingNumber(
    loaded,
    parsePosition('e:9', file),
    file,
    'the file',
  );
  const unloaded = readingNumber(null, undefined, file, 'the file');
  const open = readingNumber(opening, undefined, file, 'the file');

  assert.deepEqual(
    'expired' in newest ? newest : [newest.epoch, newest.number],
    ['e', 4],
  );
  assert.deepEqual('expired' in asked ? asked : [asked.epoch, asked.number], [
    'e',
    2,
  ]);
  assert.deepEqual(past, {
    expired: 'Position e:9 is past the newest commit of this file, 4',
  });
  assert.deepEqual(unloaded, {
    expired: 'There is no position of the file yet',
  });
  assert.deepEqual(open, { expired: 'There is no position of the file yet' });
});

test('a stream with a source-defined cursor refuses a defaultCursorField', () => {
  assert.throws(
    () =>
      new Stream({
        name: 'tasks',
        jsonSchema: {
          type: 'object',
          properties: {
            name: { type: 'string', description: 'Name of the task.' },
            version: { type: 'integer', description: 'Version of the task.' },
          },
        },
        primaryKey: ['name'],
        supportedSyncModes: ['incremental'],
        sourceDefinedCursor: true,
        defaultCursorField: ['version'],
      }),
    {
      name: 'TypeError',
      message: 'A stream with sourceDefinedCursor has no defaultCursorField',
    },
  );
});
