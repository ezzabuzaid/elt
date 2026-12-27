import assert from 'node:assert/strict';
import { hash, randomBytes } from 'node:crypto';
import {
  mkdir,
  readFile,
  readdir,
  rm,
  stat,
  writeFile,
} from 'node:fs/promises';
import { dirname, extname, join } from 'node:path';
import { test } from 'node:test';
import { setImmediate } from 'node:timers/promises';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { SchemaDriftError } from '@zukhruf/schema-drift';
import { open } from '@zukhruf/sqlite-open';

import {
  Catalog,
  Connection,
  Copy,
  type DocumentFile,
  DocumentParser,
  DocumentText,
  FileContent,
  Pipeline,
  Source,
  type SourceMessage,
  StoredFileMissingError,
  Stream,
  type Upstream,
} from '@eltjs/elt';

import {
  ComputedDataset,
  SQLiteDestination,
  SQLiteSyncHistory,
} from './index.ts';
import { withWarehouse } from './testing/warehouse.ts';

// More than two chunks of 4 MiB, so a file spans three chunks.
const large = 9 * 1024 * 1024 + 5;

const documents = new Stream({
  name: 'documents',
  jsonSchema: {
    type: 'object',
    description: 'A document with a file.',
    properties: { id: { type: 'string', description: 'Document id.' } },
    required: ['id'],
  },
  primaryKey: ['id'],
  supportedSyncModes: ['full_refresh'],
  supportsFileTransfer: true,
});

// Rows that name a ref as text, with no file.
const links = new Stream({
  name: 'links',
  jsonSchema: {
    type: 'object',
    description: 'A row that names a stored file by its ref.',
    properties: {
      id: { type: 'string', description: 'Row id.' },
      ref: { type: 'string', description: 'The ref.' },
    },
    required: ['id', 'ref'],
  },
  primaryKey: ['id'],
  supportedSyncModes: ['full_refresh'],
});

// Gives the messages that a test sets for each stream.
class Documents extends Source {
  readonly identity = 'documents';
  protected readonly catalog = new Catalog([documents, links]);
  messages: Record<string, readonly SourceMessage[]> = {};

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

  protected override async *extract({ stream }: { stream: Stream }) {
    yield* this.messages[stream.name] ?? [];
  }
}

// Gives the extension of the path it parses and the SHA-256 of its bytes,
// and records each path and each head that identityFor read.
class HashParser extends DocumentParser {
  readonly paths: string[] = [];
  readonly heads: Uint8Array[] = [];
  readonly #head: number | undefined;

  constructor(identity: string, head?: number) {
    super(identity);
    this.#head = head;
  }

  async parse(path: string): Promise<string> {
    this.paths.push(path);
    return `${extname(path)} ${hash('sha256', await readFile(path))}`;
  }

  override async identityFor(file: DocumentFile): Promise<string> {
    if (this.#head !== undefined) this.heads.push(await file.head(this.#head));
    return this.identity;
  }
}

// A copy of documents that stores each file in the SQLite file, and a
// computed dataset of the text of each stored file, read through the same
// storage, which its dispose closes. The clock is the test's, so a test can
// outwait the retention.
function documentsImport(
  path: string,
  parser: HashParser,
  source: Documents,
  options: {
    mode?: 'append' | 'overwrite';
    retention?: Temporal.Duration;
    now?: () => number;
  } = {},
) {
  const destination = withWarehouse(
    new SQLiteDestination({
      path,
      ...(options.retention === undefined
        ? {}
        : { retention: options.retention }),
    }),
  );
  const files = destination.files();
  const target = destination.table('documents', (c) => [
    c.text('id'),
    c.text('ref').from(documents.file.store(files)),
  ]);
  const linked = destination.table('links');
  const now = options.now;
  return {
    destination,
    files,
    [Symbol.asyncDispose]: () => files[Symbol.asyncDispose](),
    pipeline: new Pipeline({
      clock:
        now === undefined
          ? globalThis
          : { Date: { now }, performance, setTimeout, clearTimeout },
      history: new SQLiteSyncHistory(),
      connections: [
        new Connection({
          name: 'documents',
          source,
          destination,
          steps: [
            new Copy(documents, target, {
              syncMode: 'full_refresh',
              destinationSyncMode: options.mode ?? 'overwrite',
            }),
            new Copy(links, linked),
          ],
        }),
      ],
      derived: [
        new ComputedDataset({
          into: destination,
          name: 'document_text',
          description: 'The text of each stored document.',
          from: [target],
          compute: new DocumentText({
            parser: () => parser,
            files,
            column: 'ref',
          }),
        }),
        new ComputedDataset({
          into: destination,
          name: 'link_text',
          description: 'The text of each file a link names.',
          from: [linked],
          compute: new DocumentText({
            parser: () => parser,
            files,
            column: 'ref',
          }),
        }),
      ],
      admission: new SemaphoreSlim(1),
    }),
  };
}

const read = (path: string, sql: string) => {
  using database = open(path, { readOnly: true });
  return database
    .prepare(sql)
    .all()
    .map((row) => ({ ...row }));
};

const joined =
  'SELECT d.id, t.status, t.content, t.error FROM documents d JOIN document_text t ON t.ref = d.ref ORDER BY d.id';

test('a copy stores each file in the SQLite file, an empty one too, and the text of each stored file is computed from a temporary copy that keeps the extension and the bytes of the source and is gone after the run', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-db-files-');
  const big = randomBytes(large);
  await writeFile(join(scratch.path, 'big.bin'), big);
  await writeFile(join(scratch.path, 'note.txt'), 'note');
  await writeFile(join(scratch.path, 'empty.txt'), '');
  const source = new Documents();
  source.messages = {
    documents: [
      {
        stream: 'documents',
        data: { id: 'empty' },
        file: join(scratch.path, 'empty.txt'),
      },
      {
        stream: 'documents',
        data: { id: 'big' },
        file: join(scratch.path, 'big.bin'),
      },
      {
        stream: 'documents',
        data: { id: 'note' },
        file: join(scratch.path, 'note.txt'),
      },
    ],
  };
  const parser = new HashParser('hash-v1');
  await using imported = documentsImport(
    join(scratch.path, 'data.sqlite'),
    parser,
    source,
  );

  await imported.pipeline.run();

  assert.deepEqual(read(join(scratch.path, 'data.sqlite'), joined), [
    {
      id: 'big',
      status: 'computed',
      content: `.bin ${hash('sha256', big)}`,
      error: null,
    },
    {
      id: 'empty',
      status: 'computed',
      content: `.txt ${hash('sha256', '')}`,
      error: null,
    },
    {
      id: 'note',
      status: 'computed',
      content: `.txt ${hash('sha256', 'note')}`,
      error: null,
    },
  ]);
  assert.deepEqual(
    await Promise.all(
      parser.paths.map((path) =>
        stat(dirname(path)).then(
          () => `${path} is still there`,
          (error: unknown) =>
            Error.isError(error) && 'code' in error ? error.code : error,
        ),
      ),
    ),
    ['ENOENT', 'ENOENT', 'ENOENT'],
  );
});

test('a second pipeline with no files folder and a parser of a new identity parses each file again from the SQLite file', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-db-files-');
  const sources = join(scratch.path, 'sources');
  await mkdir(sources);
  await writeFile(join(sources, 'note.txt'), 'note');
  const source = new Documents();
  source.messages = {
    documents: [
      {
        stream: 'documents',
        data: { id: 'note' },
        file: join(sources, 'note.txt'),
      },
    ],
  };
  const path = join(scratch.path, 'data.sqlite');
  {
    await using first = documentsImport(
      path,
      new HashParser('hash-v1'),
      source,
      { mode: 'append' },
    );
    await first.pipeline.run();
  }
  // The source file is gone too, and the append reads no row: only the
  // SQLite file holds the bytes.
  await rm(sources, { recursive: true });
  source.messages = {};
  const parser = new HashParser('hash-v2');

  await using second = documentsImport(path, parser, source, {
    mode: 'append',
  });
  await second.pipeline.run();

  assert.deepEqual(
    {
      parsed: parser.paths.length,
      folder: (await readdir(scratch.path)).filter(
        (name) => !name.startsWith('data.sqlite'),
      ),
      rows: read(path, 'SELECT rule, status, content FROM document_text'),
    },
    {
      parsed: 1,
      folder: [],
      rows: [
        {
          rule: 'hash-v2',
          status: 'computed',
          content: `.txt ${hash('sha256', 'note')}`,
        },
      ],
    },
  );
});

test('the storage removes a file that no row names once the retention forgets the history rows that named it, and keeps it until then', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-db-files-');
  for (const name of ['a1.txt', 'a2.txt', 'b.txt'])
    await writeFile(join(scratch.path, name), name);
  const file = (id: string, name: string): SourceMessage => ({
    stream: 'documents',
    data: { id },
    file: join(scratch.path, name),
  });
  let now = Date.UTC(2026, 0, 1);
  const source = new Documents();
  await using imported = documentsImport(
    join(scratch.path, 'data.sqlite'),
    new HashParser('hash-v1'),
    source,
    { retention: Temporal.Duration.from({ milliseconds: 20 }), now: () => now },
  );
  const { destination, files, pipeline } = imported;
  const refs = () =>
    Object.fromEntries(
      read(destination.path, 'SELECT id, ref FROM documents').map(
        ({ id, ref }) => [String(id), String(ref)],
      ),
    );
  const bytes = async (ref: string) => {
    try {
      await using opened = await files.open(ref);
      return await readFile(opened.path, 'utf8');
    } catch (error) {
      if (error instanceof StoredFileMissingError) return 'missing';
      throw error;
    }
  };
  source.messages = { documents: [file('a', 'a1.txt'), file('b', 'b.txt')] };
  await pipeline.run();
  const first = refs();
  // The overwrite replaces a and deletes b; the history keeps both rows.
  source.messages = { documents: [file('a', 'a2.txt')] };
  await pipeline.run();
  const second = refs();
  const kept = [
    await bytes(String(first.a)),
    await bytes(String(first.b)),
    await bytes(String(second.a)),
  ];
  now += 60;

  // The next commit forgets the history rows older than the retention.
  await pipeline.run();

  assert.deepEqual(
    {
      kept,
      after: [
        await bytes(String(first.a)),
        await bytes(String(first.b)),
        await bytes(String(second.a)),
      ],
    },
    {
      kept: ['a1.txt', 'b.txt', 'a2.txt'],
      after: ['missing', 'missing', 'a2.txt'],
    },
  );
});

test('head reads the first bytes of a stored file across its chunks, and no more', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-db-files-');
  const big = randomBytes(large);
  await writeFile(join(scratch.path, 'big.bin'), big);
  const source = new Documents();
  source.messages = {
    documents: [
      {
        stream: 'documents',
        data: { id: 'big' },
        file: join(scratch.path, 'big.bin'),
      },
    ],
  };
  // Past the end of the first chunk.
  const length = 4 * 1024 * 1024 + 16;
  const parser = new HashParser('hash-v1', length);
  await using imported = documentsImport(
    join(scratch.path, 'data.sqlite'),
    parser,
    source,
  );

  await imported.pipeline.run();

  // Every head that the parser got, of which there is at least one.
  assert.deepEqual(
    new Set(
      parser.heads.map((head) =>
        Buffer.from(head).equals(big.subarray(0, length)),
      ),
    ),
    new Set([true]),
  );
});

test('a ref that the SQLite file does not hold fails only its row, with a message that says to reload the copy that stored it', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-db-files-');
  await writeFile(join(scratch.path, 'note.txt'), 'note');
  const ref = `${'0'.repeat(64)}/gone.txt`;
  const source = new Documents();
  source.messages = {
    documents: [
      {
        stream: 'documents',
        data: { id: 'note' },
        file: join(scratch.path, 'note.txt'),
      },
    ],
    links: [{ stream: 'links', data: { id: 'gone', ref } }],
  };
  await using imported = documentsImport(
    join(scratch.path, 'data.sqlite'),
    new HashParser('hash-v1'),
    source,
  );

  await imported.pipeline.run();

  assert.deepEqual(
    read(
      join(scratch.path, 'data.sqlite'),
      'SELECT ref, status, error FROM link_text',
    ),
    [
      {
        ref,
        status: 'failed',
        error: `Table _elt_files has no stored file ${ref}. Reload the copy that stored it to store the file again.`,
      },
    ],
  );
});

test('a save of bytes the scope holds gives the ref of the stored file and stores no second copy, for a file of one chunk and of three', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-db-files-');
  const path = join(scratch.path, 'data.sqlite');
  const big = randomBytes(large);
  await writeFile(join(scratch.path, 'note.txt'), 'note');
  await writeFile(join(scratch.path, 'copy.txt'), 'note');
  await writeFile(join(scratch.path, 'big.bin'), big);
  await writeFile(join(scratch.path, 'copy.bin'), big);
  await using files = withWarehouse(new SQLiteDestination({ path })).files();
  const save = (name: string) =>
    files.save('notes', new FileContent(join(scratch.path, name)), t.signal);

  const refs = {
    note: [await save('note.txt'), await save('copy.txt')],
    big: [await save('big.bin'), await save('copy.bin')],
  };

  const key = hash('sha256', 'notes');
  assert.deepEqual(
    {
      refs,
      rows: read(
        path,
        'SELECT "name", count(*) AS "chunks" FROM _elt_files GROUP BY "name" ORDER BY "chunks"',
      ),
    },
    {
      refs: {
        note: Array(2).fill(`${key}/${hash('sha256', 'note')}.txt`),
        big: Array(2).fill(`${key}/${hash('sha256', big)}.bin`),
      },
      rows: [
        { name: `${hash('sha256', 'note')}.txt`, chunks: 1 },
        { name: `${hash('sha256', big)}.bin`, chunks: 3 },
      ],
    },
  );
});

test('a storage whose first save failed on a file where the host applied nothing connects again at its next save, once the host applied the warehouse', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-db-files-');
  await writeFile(join(scratch.path, 'note.txt'), 'note');
  const destination = new SQLiteDestination({
    path: join(scratch.path, 'data.sqlite'),
  });
  await using files = destination.files();
  const save = () =>
    files.save(
      'notes',
      new FileContent(join(scratch.path, 'note.txt')),
      t.signal,
    );
  await assert.rejects(save(), SchemaDriftError);
  withWarehouse(destination);

  const ref = await save();

  assert.equal(ref, `${hash('sha256', 'notes')}/${hash('sha256', 'note')}.txt`);
});

test('a dispose while a save of three chunks runs waits for the save, which stores the whole file', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-db-files-');
  const big = randomBytes(large);
  await writeFile(join(scratch.path, 'big.bin'), big);
  const destination = withWarehouse(
    new SQLiteDestination({ path: join(scratch.path, 'data.sqlite') }),
  );
  const files = destination.files();
  const saved = files.save(
    'notes',
    new FileContent(join(scratch.path, 'big.bin')),
    t.signal,
  );

  await files[Symbol.asyncDispose]();

  const ref = await saved;
  await using reader = destination.files();
  assert.ok(Buffer.from(await reader.head(ref, large)).equals(big));
});

// A file that calls midway once it gave its second chunk, before its third.
class Interrupted extends FileContent {
  readonly #midway: () => void;

  constructor(path: string, midway: () => void) {
    super(path);
    this.#midway = midway;
  }

  override async *chunks(size: number): AsyncGenerator<Uint8Array> {
    let given = 0;
    for await (const chunk of super.chunks(size)) {
      given += 1;
      if (given === 3) {
        await setImmediate();
        this.#midway();
      }
      yield chunk;
    }
  }
}

test('a save stopped between two chunks rejects with the reason and stores no more of the file, and once the next save stored it whole, a retain removes what the stopped one left', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-db-files-');
  const path = join(scratch.path, 'data.sqlite');
  const big = randomBytes(large);
  const file = join(scratch.path, 'big.bin');
  await writeFile(file, big);
  await using files = withWarehouse(new SQLiteDestination({ path })).files();
  const stop = new AbortController();
  const reason = new Error('The host stops.');
  const chunks = () =>
    read(path, 'SELECT count(*) AS "chunks" FROM _elt_files');

  const [stopped] = await Promise.allSettled([
    files.save(
      'notes',
      new Interrupted(file, () => stop.abort(reason)),
      stop.signal,
    ),
  ]);
  const left = chunks();
  const ref = await files.save('notes', new FileContent(file), t.signal);
  await files.retain('notes', new Set([ref]), t.signal);

  assert.deepEqual(stopped, { status: 'rejected', reason });
  assert.deepEqual(left, [{ chunks: 2 }]);
  assert.deepEqual(chunks(), [{ chunks: 3 }]);
  assert.ok(Buffer.from(await files.head(ref, large)).equals(big));
});

test('a retain removes a pending chunk that has no chunk 0, and keeps the file that a row names', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-db-files-');
  const path = join(scratch.path, 'data.sqlite');
  const file = join(scratch.path, 'note.txt');
  await writeFile(file, 'note');
  await using files = withWarehouse(new SQLiteDestination({ path })).files();
  const ref = await files.save('notes', new FileContent(file), t.signal);
  // The test inserts the row itself: a stopped save leaves its chunks from
  // chunk 0 on, so no save leaves a later chunk alone.
  {
    using database = open(path);
    database.exec(
      `INSERT INTO _elt_files (scope, name, n, bytes) SELECT scope, '.pending-late', 2, bytes FROM _elt_files`,
    );
  }

  await files.retain('notes', new Set([ref]), t.signal);

  assert.deepEqual(read(path, 'SELECT name, n FROM _elt_files'), [
    { name: `${hash('sha256', 'note')}.txt`, n: 0 },
  ]);
  assert.equal(Buffer.from(await files.head(ref, 64)).toString(), 'note');
});
