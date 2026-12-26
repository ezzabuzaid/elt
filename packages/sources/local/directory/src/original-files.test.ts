import assert from 'node:assert/strict';
import {
  chmod,
  readFile,
  readdir,
  rename,
  rm,
  stat,
  utimes,
  writeFile,
} from 'node:fs/promises';
import { basename, join } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { open } from '@zukhruf/sqlite-open';

import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  type DocumentFile,
  DocumentParser,
  DocumentText,
  Gauge,
  Pipeline,
  PipelineError,
  Source,
  Stream,
  type Upstream,
} from '@eltjs/elt';
import {
  ComputedDataset,
  SQLiteDestination,
  SQLiteSyncHistory,
  type SQLiteTable,
  warehouse,
} from '@eltjs/elt-sqlite';

import { DirectorySource, UnreadEntriesError } from './directory-source.ts';

// Reads a file as text, and records the name of each file that it parsed.
class TextParser extends DocumentParser {
  readonly parsed: string[] = [];

  constructor() {
    super('test:text');
  }

  async parse(path: string): Promise<string> {
    this.parsed.push(basename(path));
    return readFile(path, 'utf8');
  }
}

function newDestination(directory: string): SQLiteDestination {
  const destination = new SQLiteDestination({
    path: join(directory, 'out.sqlite'),
  });
  using database = open(destination.path);
  warehouse.apply(database, { rows: 'keep' });
  return destination;
}

// The database of a host, with the refs of the files that a source gives and
// the text of each file.
class Host {
  readonly parser: TextParser;
  readonly #destination: SQLiteDestination;

  constructor(directory: string, parser = new TextParser()) {
    this.parser = parser;
    this.#destination = newDestination(directory);
  }

  pipeline(source: DirectorySource): Pipeline<SQLiteTable> {
    const files = this.#destination.table('files', (c) => [
      c.text('directory'),
      c.text('path'),
      c.text('ref').from(source.files.file.store(source.originals)),
    ]);
    return new Pipeline({
      history: new SQLiteSyncHistory(),
      clock: globalThis,
      admission: new SemaphoreSlim(1),
      connections: [
        new Connection({
          name: 'folders',
          source,
          destination: this.#destination,
          steps: [
            new Copy(source.files, files, {
              id: 'files',
              syncMode: 'incremental',
              destinationSyncMode: 'append_dedup',
            }),
          ],
        }),
      ],
      derived: [
        new ComputedDataset({
          into: this.#destination,
          name: 'file_text',
          description: 'The text of each file.',
          from: [files],
          compute: new DocumentText({
            parser: () => this.parser,
            files: source.originals,
            column: 'ref',
          }),
        }),
      ],
    });
  }

  // The text, or the error, of each loaded file by its path in its folder.
  texts(): Record<string, unknown> {
    using database = open(this.#destination.path, { readOnly: true });
    return Object.fromEntries(
      database
        .prepare(
          `SELECT f."path", coalesce(t."content", t."error") AS "text"
           FROM "files" f JOIN "file_text" t ON t."ref" = f."ref"`,
        )
        .all()
        .map(({ path, text }) => [String(path), text]),
    );
  }

  // How many texts are stored, with or without a loaded file.
  storedTexts(): unknown {
    using database = open(this.#destination.path, { readOnly: true });
    return database.prepare('SELECT count(*) AS "n" FROM "file_text"').get()?.n;
  }
}

test('a first run gives each file its text, and stores no copy of a file', async () => {
  await using folder = await new TemporaryFiles().directory('folder-', {
    files: { 'a.md': 'one', 'x/b c.md': 'two', 'x/: é.md': 'three' },
  });
  await using scratch = await new TemporaryFiles().directory('host-');
  const host = new Host(scratch.path);

  await host
    .pipeline(new DirectorySource({ directories: [folder.path] }))
    .run();

  assert.deepEqual(host.texts(), {
    'a.md': 'one',
    'x/b c.md': 'two',
    'x/: é.md': 'three',
  });
  const stored = await readdir(scratch.path, { recursive: true });
  assert.deepEqual(
    stored.filter((name) => !name.startsWith('out.sqlite')),
    [],
  );
});

test('a run with no change parses nothing, also from a new source', async () => {
  await using folder = await new TemporaryFiles().directory('folder-', {
    files: { 'a.md': 'one', 'x/b.md': 'two' },
  });
  await using scratch = await new TemporaryFiles().directory('host-');
  const host = new Host(scratch.path);
  const run = () =>
    host.pipeline(new DirectorySource({ directories: [folder.path] })).run();
  await run();
  host.parser.parsed.length = 0;

  await run();

  assert.deepEqual(host.parser.parsed, []);
  assert.deepEqual(host.texts(), { 'a.md': 'one', 'x/b.md': 'two' });
});

test('an edit parses only that file, also one that keeps the size and sets the write time back', async () => {
  await using folder = await new TemporaryFiles().directory('folder-', {
    files: { 'a.md': 'old', 'b.md': 'old', 'c.md': 'old' },
  });
  await using scratch = await new TemporaryFiles().directory('host-');
  const sameSize = join(folder.path, 'b.md');
  await utimes(sameSize, 1_700_000_000, 1_700_000_000);
  const host = new Host(scratch.path);
  const pipeline = host.pipeline(
    new DirectorySource({ directories: [folder.path] }),
  );
  await pipeline.run();
  host.parser.parsed.length = 0;
  await writeFile(join(folder.path, 'a.md'), 'longer');

  await pipeline.run();
  const first = host.parser.parsed.splice(0);
  await writeFile(sameSize, 'new');
  await utimes(sameSize, 1_700_000_000, 1_700_000_000);
  await pipeline.run();

  assert.deepEqual(first, ['a.md']);
  assert.deepEqual(host.parser.parsed, ['b.md']);
  assert.deepEqual(host.texts(), {
    'a.md': 'longer',
    'b.md': 'new',
    'c.md': 'old',
  });
  assert.equal(host.storedTexts(), 3);
});

test('a moved file has its text at the new path, and the texts of its old path and of a deleted file go', async () => {
  await using folder = await new TemporaryFiles().directory('folder-', {
    files: { 'gone.md': 'gone', 'keep.md': 'keep', 'old/m.md': 'moved' },
  });
  await using scratch = await new TemporaryFiles().directory('host-');
  const host = new Host(scratch.path);
  const pipeline = host.pipeline(
    new DirectorySource({ directories: [folder.path] }),
  );
  await pipeline.run();
  await rm(join(folder.path, 'gone.md'));
  await rename(join(folder.path, 'old'), join(folder.path, 'new'));

  await pipeline.run();

  assert.deepEqual(host.texts(), { 'keep.md': 'keep', 'new/m.md': 'moved' });
  assert.equal(host.storedTexts(), 2);
});

void test.each(
  [
    {
      name: 'an edit',
      change: (path: string) => writeFile(path, 'new'),
      error: /b\.md changed after it was loaded/,
      next: { 'a.md': 'one', 'b.md': 'new', 'c.md': 'three' },
    },
    {
      name: 'a deletion',
      change: (path: string) => rm(path),
      error: /b\.md was deleted or moved/,
      next: { 'a.md': 'one', 'c.md': 'three' },
    },
  ],
  ({ name, change, error, next }) =>
    test(`${name} of a file after its save fails only its own row, and the next run is right again`, async () => {
      await using folder = await new TemporaryFiles().directory('folder-', {
        files: { 'a.md': 'one', 'b.md': 'two', 'c.md': 'three' },
      });
      await using scratch = await new TemporaryFiles().directory('host-');
      // A refresh identifies every file before it parses one, so this changes
      // the file after its save and before its parse.
      class ChangingParser extends TextParser {
        override async identityFor(file: DocumentFile): Promise<string | null> {
          const head = new TextDecoder().decode(await file.head(3));
          if (head === 'two') {
            await change(join(folder.path, 'b.md'));
            await file.head(3);
          }
          return super.identityFor(file);
        }
      }
      const host = new Host(scratch.path, new ChangingParser());
      const pipeline = host.pipeline(
        new DirectorySource({ directories: [folder.path] }),
      );

      await pipeline.run();
      const { 'b.md': failed, ...others } = host.texts();
      const parsed = host.parser.parsed.toSorted();
      await pipeline.run();

      assert.match(String(failed), error);
      assert.deepEqual(others, { 'a.md': 'one', 'c.md': 'three' });
      assert.deepEqual(parsed, ['a.md', 'c.md']);
      assert.deepEqual(host.texts(), next);
      assert.equal(host.storedTexts(), Object.keys(next).length);
    }),
);

test('a folder that becomes unreadable keeps the texts of its files, while other files go on', async () => {
  await using folder = await new TemporaryFiles().directory('folder-', {
    files: { 'beside.md': 'old', 'x/a.md': 'one', 'x/deep/b.md': 'two' },
  });
  await using scratch = await new TemporaryFiles().directory('host-');
  // Reads the first bytes of each file, so a refresh meets the refused ones.
  class ReadingParser extends TextParser {
    override async identityFor(file: DocumentFile): Promise<string | null> {
      await file.head(1);
      return super.identityFor(file);
    }
  }
  const host = new Host(scratch.path, new ReadingParser());
  const pipeline = host.pipeline(
    new DirectorySource({ directories: [folder.path] }),
  );
  await pipeline.run();
  host.parser.parsed.length = 0;
  const texts = { 'beside.md': 'new', 'x/a.md': 'one', 'x/deep/b.md': 'two' };
  await chmod(join(folder.path, 'x'), 0o000);
  try {
    await writeFile(join(folder.path, 'beside.md'), 'new');

    await assert.rejects(pipeline.run(), (error) => {
      assert.ok(error instanceof PipelineError);
      const failures = error.results.flatMap((result) => result.failures);
      assert.equal(failures.length, 1);
      assert.ok(failures[0]?.error instanceof UnreadEntriesError);
      return true;
    });

    assert.deepEqual(host.texts(), texts);
  } finally {
    await chmod(join(folder.path, 'x'), 0o755);
  }

  await pipeline.run();

  assert.deepEqual(host.texts(), texts);
  assert.deepEqual(host.parser.parsed, ['beside.md']);
});

test('a parser identifies a file by its name and its first bytes', async () => {
  await using folder = await new TemporaryFiles().directory('folder-', {
    files: { 'long.md': '%PDF-1.7', 'x/short.md': '%P' },
  });
  await using scratch = await new TemporaryFiles().directory('host-');
  const heads: Record<string, string> = {};
  class HeadParser extends TextParser {
    override async identityFor(file: DocumentFile): Promise<string | null> {
      heads[file.name] = new TextDecoder().decode(await file.head(4));
      return super.identityFor(file);
    }
  }

  await new Host(scratch.path, new HeadParser())
    .pipeline(new DirectorySource({ directories: [folder.path] }))
    .run();

  assert.deepEqual(heads, { 'long.md': '%PDF', 'short.md': '%P' });
});

test('a run, a deletion of rows and a clear leave every original as it was', async () => {
  await using folder = await new TemporaryFiles().directory('folder-', {
    files: { 'a.md': 'one', 'x/b.md': 'two' },
  });
  await using scratch = await new TemporaryFiles().directory('host-');
  const originals = () =>
    Promise.all(
      ['a.md', 'x/b.md'].map(async (name) => {
        const path = join(folder.path, name);
        const { ino, mode, nlink, size, mtimeNs, ctimeNs } = await stat(path, {
          bigint: true,
        });
        const content = await readFile(path, 'utf8');
        return { content, ino, mode, nlink, size, mtimeNs, ctimeNs };
      }),
    );
  const before = await originals();
  const host = new Host(scratch.path);
  await host
    .pipeline(new DirectorySource({ directories: [folder.path] }))
    .run();
  const loaded = host.texts();
  const narrower = host.pipeline(
    new DirectorySource({ directories: [folder.path], exclude: ['x'] }),
  );

  await narrower.run();
  const narrowed = host.texts();
  await narrower.clear();

  assert.deepEqual(loaded, { 'a.md': 'one', 'x/b.md': 'two' });
  assert.deepEqual(narrowed, { 'a.md': 'one' });
  assert.deepEqual(host.texts(), {});
  assert.deepEqual(await originals(), before);
  const names = await readdir(folder.path, { recursive: true });
  assert.deepEqual(names.toSorted(), ['a.md', 'x', 'x/b.md']);
});

void test.each(
  [
    {
      name: 'a file that went away before its save heals at the next listing',
      obstruct: (folder: string) => rm(join(folder, 'x/a.md')),
      failureType: 'transient',
    },
    {
      name: 'a folder that refuses this process needs a person',
      obstruct: (folder: string) => chmod(join(folder, 'x'), 0o000),
      failureType: 'config',
    },
  ],
  ({ name, obstruct, failureType }) =>
    test(`${name}, so its save fails as ${failureType}`, async (t) => {
      await using folder = await new TemporaryFiles().directory('folder-', {
        files: { 'x/a.md': 'one' },
      });
      await using scratch = await new TemporaryFiles().directory('host-');
      // The source parses a file before the storage saves it.
      class ObstructingParser extends TextParser {
        override async parse(path: string): Promise<string> {
          const text = await super.parse(path);
          await obstruct(folder.path);
          return text;
        }
      }
      const source = new DirectorySource({ directories: [folder.path] });
      const destination = newDestination(scratch.path);
      const files = destination.table('files', (c) => [
        c.text('directory'),
        c.text('path'),
        c
          .text('content')
          .from(source.files.file)
          .parse(new ObstructingParser()),
        c.text('ref').from(source.files.file.store(source.originals)),
      ]);
      const stop = new AbortController();
      // A watch reports a pass before it tries a transient failure again.
      const passes = new Pipeline({
        history: new SQLiteSyncHistory(),
        clock: globalThis,
        admission: new SemaphoreSlim(1),
        connections: [
          new Connection({
            name: 'folders',
            source,
            destination,
            steps: [
              new Copy(source.files, files, {
                id: 'files',
                syncMode: 'incremental',
                destinationSyncMode: 'append_dedup',
              }),
            ],
          }),
        ],
      }).watch({ signal: AbortSignal.any([stop.signal, t.signal]) });
      try {
        const pass = await passes.next();

        assert.ok(!pass.done);
        assert.strictEqual(pass.value.kind, 'pass');
        assert.deepEqual(
          pass.value.outcomes.flatMap(({ failures }) =>
            failures.map((failure) => failure.failureType),
          ),
          [failureType],
        );
      } finally {
        stop.abort();
        await passes.return(undefined);
        await chmod(join(folder.path, 'x'), 0o755);
      }
    }),
);

// Gives one file that is in no folder of a DirectorySource, such as a file
// that an API source downloads and removes.
class StagedFileSource extends Source {
  readonly identity = 'staged-file';
  readonly documents = new Stream({
    name: 'documents',
    jsonSchema: {
      type: 'object',
      description: 'A downloaded file.',
      properties: { name: { type: 'string', description: 'File name.' } },
      required: ['name'],
    },
    primaryKey: ['name'],
    supportedSyncModes: ['full_refresh'],
    supportsFileTransfer: true,
  });
  protected readonly catalog = new Catalog([this.documents]);
  readonly #path: string;

  constructor(path: string) {
    super();
    this.#path = path;
  }

  override coverage() {
    return { description: 'One file.', selection: {} };
  }

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  override changeSignals(streams: readonly Stream[]) {
    const gauge = new (class extends Gauge<number> {
      protected async read() {
        return 0;
      }
    })();
    return [{ gauge, streams, interval: 1000, timeout: 1000 }];
  }

  protected override async *extract(configuration: CopyConfiguration) {
    yield {
      stream: configuration.stream.name,
      data: { name: basename(this.#path) },
      file: this.#path,
    };
  }
}

test('a file of another source is refused, also one in a folder whose name begins alike', async () => {
  await using scratch = await new TemporaryFiles().directory('host-', {
    files: { 'notes/a.md': 'one', 'notes-staged/b.md': 'two' },
  });
  const staged = join(scratch.path, 'notes-staged/b.md');
  const source = new StagedFileSource(staged);
  const { originals } = new DirectorySource({
    directories: [join(scratch.path, 'notes')],
  });
  const destination = newDestination(scratch.path);
  const pipeline = new Pipeline({
    history: new SQLiteSyncHistory(),
    clock: globalThis,
    admission: new SemaphoreSlim(1),
    connections: [
      new Connection({
        name: 'staged',
        source,
        destination,
        steps: [
          new Copy(
            source.documents,
            destination.table('documents', (c) => [
              c.text('name').primaryKey(),
              c.text('ref').from(source.documents.file.store(originals)),
            ]),
          ),
        ],
      }),
    ],
  });

  await assert.rejects(pipeline.run(), (error) => {
    assert.ok(error instanceof PipelineError);
    const [failure] = error.results.flatMap((result) => result.failures);
    assert.ok(failure?.error instanceof TypeError);
    assert.equal(
      failure.error.message,
      `${staged} is in no folder of the source, so it is not an original`,
    );
    return true;
  });
});
