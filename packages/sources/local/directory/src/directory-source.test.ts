import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { writeFileSync } from 'node:fs';
import {
  chmod,
  mkdir,
  readFile,
  rename,
  rm,
  stat,
  symlink,
  utimes,
  writeFile,
} from 'node:fs/promises';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

import { createClock } from '@sinonjs/fake-timers';
import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { open } from '@zukhruf/sqlite-open';
import { waitFor } from '@zukhruf/testing/async';

import {
  Connection,
  Copy,
  DocumentParser,
  Pipeline,
  type PipelineClock,
  PipelineError,
  TextDocumentParser,
} from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  type SQLiteTable,
  warehouse,
} from '@eltjs/elt-sqlite';

import {
  DirectorySource,
  DirectoryUnavailableError,
  UnreadEntriesError,
} from './directory-source.ts';

const snapshot = {
  syncMode: 'incremental',
  destinationSyncMode: 'append_dedup',
} as const;
const fullRefresh = {
  syncMode: 'full_refresh',
  destinationSyncMode: 'overwrite',
} as const;

// A folder of the host beside the folders that the source reads, with the
// database that the files stream loads into.
class Host {
  readonly destination: SQLiteDestination;

  constructor(directory: string) {
    this.destination = new SQLiteDestination({
      path: join(directory, 'out.sqlite'),
    });
    using database = open(this.destination.path);
    warehouse.apply(database, { rows: 'keep' });
  }

  pipeline(
    source: DirectorySource,
    {
      clock = globalThis,
      modes = snapshot,
      target = this.destination.table('files'),
    }: {
      readonly clock?: PipelineClock;
      readonly modes?: typeof snapshot | typeof fullRefresh;
      readonly target?: SQLiteTable;
    } = {},
  ): Pipeline<SQLiteTable> {
    return new Pipeline({
      history: new SQLiteSyncHistory(),
      clock,
      admission: new SemaphoreSlim(1),
      connections: [
        new Connection({
          name: 'folders',
          source,
          destination: this.destination,
          steps: [new Copy(source.files, target, { id: 'files', ...modes })],
        }),
      ],
    });
  }

  // A copy that also reads each file as text.
  textPipeline(
    source: DirectorySource,
    parser = new TextDocumentParser(),
  ): Pipeline<SQLiteTable> {
    return this.pipeline(source, {
      target: this.destination.table('files', (c) => [
        c.text('directory'),
        c.text('path'),
        c.text('content').from(source.files.file).parse(parser),
      ]),
    });
  }

  // The text of each loaded file, by its path in its folder.
  texts(): Record<string, unknown> {
    using database = open(this.destination.path, { readOnly: true });
    return Object.fromEntries(
      database
        .prepare('SELECT "path", "content" FROM "files"')
        .all()
        .map(({ path, content }) => [String(path), content]),
    );
  }

  // The loaded files, each by its path on the machine.
  files(): string[] {
    using database = open(this.destination.path, { readOnly: true });
    return database
      .prepare(`SELECT "directory" || '/' || "path" AS "file" FROM "files"`)
      .all()
      .map(({ file }) => String(file))
      .toSorted();
  }
}

// What a run committed, and the failures that it names.
async function load(pipeline: Pipeline<SQLiteTable>) {
  const [result] = await pipeline.run().then(
    (results) => results.map((copied) => ({ ...copied, failures: [] })),
    (error: unknown) => {
      if (error instanceof PipelineError) return error.results;
      throw error;
    },
  );
  assert.ok(result);
  const { count, deleted, failures } = result;
  return { count, deleted, failures };
}

test('a first run loads one row for each file, and a run with no change writes nothing', async () => {
  await using folder = await new TemporaryFiles().directory('folder-', {
    files: { 'a.md': 'four', 'x/y/b.md': '' },
  });
  await using scratch = await new TemporaryFiles().directory('host-');
  await utimes(join(folder.path, 'a.md'), 1_700_000_000, 1_700_000_000);
  await utimes(join(folder.path, 'x/y/b.md'), new Date(0), new Date(-1250));
  const host = new Host(scratch.path);
  const pipeline = host.pipeline(
    new DirectorySource({ directories: [folder.path] }),
  );

  const first = await load(pipeline);
  const second = await load(pipeline);

  assert.deepEqual(first, { count: 2, deleted: 0, failures: [] });
  assert.deepEqual(second, { count: 0, deleted: 0, failures: [] });
  using database = open(host.destination.path, { readOnly: true });
  assert.deepEqual(
    database
      .prepare(
        'SELECT "directory", "path", "size", "mtime", "availableLocally" FROM "files" ORDER BY "path"',
      )
      .all()
      .map((row) => ({ ...row })),
    [
      {
        directory: folder.path,
        path: 'a.md',
        size: 4,
        mtime: '2023-11-14T22:13:20.000000000Z',
        availableLocally: 1,
      },
      {
        directory: folder.path,
        path: 'x/y/b.md',
        size: 0,
        mtime: '1969-12-31T23:59:58.750000000Z',
        availableLocally: 1,
      },
    ],
  );
});

test('a run loads an edited and a new file, deletes a file that is gone, and moves the files of a renamed folder', async () => {
  await using folder = await new TemporaryFiles().directory('folder-', {
    files: { 'edit.md': '1', 'gone.md': '1', 'keep.md': '1', 'old/m.md': '1' },
  });
  await using scratch = await new TemporaryFiles().directory('host-');
  const host = new Host(scratch.path);
  const pipeline = host.pipeline(
    new DirectorySource({ directories: [folder.path] }),
  );
  await load(pipeline);
  await writeFile(join(folder.path, 'edit.md'), 'longer');
  await writeFile(join(folder.path, 'new.md'), '1');
  await rm(join(folder.path, 'gone.md'));
  await rename(join(folder.path, 'old'), join(folder.path, 'moved'));

  const result = await load(pipeline);

  assert.deepEqual(result, { count: 3, deleted: 2, failures: [] });
  assert.deepEqual(
    host.files(),
    ['edit.md', 'keep.md', 'moved/m.md', 'new.md'].map((path) =>
      join(folder.path, path),
    ),
  );
  using database = open(host.destination.path, { readOnly: true });
  assert.equal(
    database
      .prepare(`SELECT "size" FROM "files" WHERE "path" = 'edit.md'`)
      .get()?.size,
    6,
  );
});

test('an edit that keeps the size and sets the write time back loads', async () => {
  await using folder = await new TemporaryFiles().directory('folder-', {
    files: { 'a.md': 'old', 'b.md': 'old' },
  });
  await using scratch = await new TemporaryFiles().directory('host-');
  const path = join(folder.path, 'a.md');
  await utimes(path, 1_700_000_000, 1_700_000_000);
  const pipeline = new Host(scratch.path).pipeline(
    new DirectorySource({ directories: [folder.path] }),
  );
  await load(pipeline);
  await writeFile(path, 'new');
  await utimes(path, 1_700_000_000, 1_700_000_000);

  const result = await load(pipeline);

  assert.deepEqual(result, { count: 1, deleted: 0, failures: [] });
});

test('an unreadable folder keeps its rows and is named, while every other change loads, and a run with access deletes what is gone from it', async () => {
  await using folder = await new TemporaryFiles().directory('folder-', {
    files: { 'beside.md': '1', 'x/1.md': '1', 'x/deep/2.md': '1' },
  });
  await using other = await new TemporaryFiles().directory('other-');
  await using scratch = await new TemporaryFiles().directory('host-');
  const host = new Host(scratch.path);
  const pipeline = host.pipeline(
    new DirectorySource({ directories: [folder.path, other.path] }),
  );
  await load(pipeline);
  const unreadable = join(folder.path, 'x');
  await chmod(unreadable, 0o000);
  try {
    await rm(join(folder.path, 'beside.md'));
    await writeFile(join(other.path, 'new.md'), '1');

    const refused = await load(pipeline);

    assert.deepEqual(
      { count: refused.count, deleted: refused.deleted },
      { count: 1, deleted: 1 },
    );
    assert.equal(refused.failures.length, 1);
    const [failure] = refused.failures;
    assert.equal(failure?.failureType, 'config');
    assert.ok(failure.error instanceof UnreadEntriesError);
    assert.equal(failure.error.directory, folder.path);
    assert.deepEqual(failure.error.paths, ['x']);
    assert.match(failure.error.message, /could not read: x$/);
    assert.deepEqual(
      host.files(),
      [
        join(folder.path, 'x/1.md'),
        join(folder.path, 'x/deep/2.md'),
        join(other.path, 'new.md'),
      ].toSorted(),
    );
  } finally {
    await chmod(unreadable, 0o755);
  }
  await rm(join(unreadable, '1.md'));

  const readable = await load(pipeline);

  assert.deepEqual(readable, { count: 0, deleted: 1, failures: [] });
});

test('a folder that gives its names and refuses its files keeps their rows', async () => {
  await using folder = await new TemporaryFiles().directory('folder-', {
    files: { 'beside.md': '1', 'x/1.md': '1', 'x/2.md': '1' },
  });
  await using scratch = await new TemporaryFiles().directory('host-');
  const host = new Host(scratch.path);
  const pipeline = host.pipeline(
    new DirectorySource({ directories: [folder.path] }),
  );
  await load(pipeline);
  await chmod(join(folder.path, 'x'), 0o400);
  try {
    const { deleted, failures } = await load(pipeline);

    assert.equal(deleted, 0);
    const error = failures[0]?.error;
    assert.ok(error instanceof UnreadEntriesError);
    assert.deepEqual(error.paths, ['x']);
    assert.equal(host.files().length, 3);
  } finally {
    await chmod(join(folder.path, 'x'), 0o755);
  }
});

test('a file that is refused from the start has no row and is named by each run, while the others load, and it loads with access', async () => {
  await using folder = await new TemporaryFiles().directory('folder-', {
    files: { 'a.md': 'one', 'secret.md': 'two', 'x/b.md': 'three' },
  });
  await using scratch = await new TemporaryFiles().directory('host-');
  const host = new Host(scratch.path);
  const pipeline = host.textPipeline(
    new DirectorySource({ directories: [folder.path] }),
  );
  const secret = join(folder.path, 'secret.md');
  await chmod(secret, 0o000);

  const first = await load(pipeline);
  const second = await load(pipeline);
  const refused = host.texts();
  await chmod(secret, 0o600);
  const allowed = await load(pipeline);

  for (const { failures } of [first, second]) {
    assert.equal(failures.length, 1);
    assert.equal(failures[0]?.failureType, 'config');
    assert.ok(failures[0].error instanceof UnreadEntriesError);
    assert.deepEqual(failures[0].error.paths, ['secret.md']);
  }
  assert.equal(first.count, 2);
  assert.equal(second.count, 0);
  assert.deepEqual(refused, { 'a.md': 'one', 'x/b.md': 'three' });
  assert.deepEqual(allowed, { count: 1, deleted: 0, failures: [] });
  assert.deepEqual(host.texts(), {
    'a.md': 'one',
    'secret.md': 'two',
    'x/b.md': 'three',
  });
});

test('a loaded file that is refused and edited keeps its old row and text, and loads the new text with access', async () => {
  await using folder = await new TemporaryFiles().directory('folder-', {
    files: { 'a.md': 'one', 'secret.md': 'old' },
  });
  await using scratch = await new TemporaryFiles().directory('host-');
  const host = new Host(scratch.path);
  const pipeline = host.textPipeline(
    new DirectorySource({ directories: [folder.path] }),
  );
  const secret = join(folder.path, 'secret.md');
  await load(pipeline);
  await chmod(secret, 0o200);
  await writeFile(secret, 'longer');

  const { count, deleted, failures } = await load(pipeline);
  const refused = host.texts();
  await chmod(secret, 0o600);
  const allowed = await load(pipeline);

  assert.deepEqual({ count, deleted }, { count: 0, deleted: 0 });
  assert.ok(failures[0]?.error instanceof UnreadEntriesError);
  assert.deepEqual(failures[0].error.paths, ['secret.md']);
  assert.deepEqual(refused, { 'a.md': 'one', 'secret.md': 'old' });
  assert.deepEqual(allowed, { count: 1, deleted: 0, failures: [] });
  assert.deepEqual(host.texts(), { 'a.md': 'one', 'secret.md': 'longer' });
});

test('a copy loads the row of a refused file whose name its parser does not accept, and names none', async () => {
  await using folder = await new TemporaryFiles().directory('folder-', {
    files: { 'a.md': 'one', 'root.log': 'two' },
  });
  await using scratch = await new TemporaryFiles().directory('host-');
  const host = new Host(scratch.path);
  class MarkdownParser extends TextDocumentParser {
    override accepts(name: string): boolean {
      return name.endsWith('.md');
    }
  }
  const pipeline = host.textPipeline(
    new DirectorySource({ directories: [folder.path] }),
    new MarkdownParser(),
  );
  await chmod(join(folder.path, 'root.log'), 0o000);

  const result = await load(pipeline);

  assert.deepEqual(result, { count: 2, deleted: 0, failures: [] });
  assert.deepEqual(host.texts(), { 'a.md': 'one', 'root.log': null });
});

test('a copy that takes no file loads the row of a file that this process may not read, and names none', async () => {
  await using folder = await new TemporaryFiles().directory('folder-', {
    files: { 'a.md': '1', 'secret.md': '1' },
  });
  await using scratch = await new TemporaryFiles().directory('host-');
  const host = new Host(scratch.path);
  const pipeline = host.pipeline(
    new DirectorySource({ directories: [folder.path] }),
  );
  await chmod(join(folder.path, 'secret.md'), 0o000);

  const result = await load(pipeline);

  assert.deepEqual(result, { count: 2, deleted: 0, failures: [] });
  assert.deepEqual(host.files(), [
    join(folder.path, 'a.md'),
    join(folder.path, 'secret.md'),
  ]);
});

// One pass over FOLDER, in a process of its own, whose user can differ from
// the one of the test. It writes what the run did and the text of each file.
const onePass = `
  const { SemaphoreSlim } = await import('@zukhruf/async');
  const { Connection, Copy, Pipeline, TextDocumentParser } = await import('@eltjs/elt');
  const { SQLiteDestination, SQLiteSyncHistory, warehouse } = await import('@eltjs/elt-sqlite');
  const { open } = await import('@zukhruf/sqlite-open');
  const { DirectorySource } = await import(process.env.SOURCE);
  const source = new DirectorySource({
    directories: [process.env.FOLDER], exclude: JSON.parse(process.env.EXCLUDE),
  });
  const destination = new SQLiteDestination({ path: process.env.OUT + '/out.sqlite' });
  { using database = open(destination.path); warehouse.apply(database, { rows: 'keep' }); }
  const files = destination.table('files', (c) => [
    c.text('directory'), c.text('path'),
    c.text('content').from(source.files.file).parse(new TextDocumentParser()),
  ]);
  const pipeline = new Pipeline({
    history: new SQLiteSyncHistory(), clock: globalThis, admission: new SemaphoreSlim(1),
    connections: [new Connection({ name: 'folders', source, destination, steps: [
      new Copy(source.files, files, {
        id: 'files', syncMode: 'incremental', destinationSyncMode: 'append_dedup',
      }),
    ] })],
  });
  let results, unread = [];
  try { results = await pipeline.run(); } catch (error) {
    results = error.results;
    unread = results[0].failures.flatMap((failure) => failure.error.paths);
  }
  const [{ count, deleted }] = results;
  using database = open(destination.path, { readOnly: true });
  const rows = database.prepare('SELECT "path", "content" FROM "files"').all();
  const texts = Object.fromEntries(rows.map(({ path, content }) => [path, content]));
  process.stdout.write(JSON.stringify({ count, deleted, unread, texts }));
`;

// The root of a user namespace may read each file of the user of the test. So
// a file gets and loses access with no chmod, which would move its ctime.
const asRoot = ['unshare', '-Ur'] as const;
const skipWithoutNamespace =
  spawnSync('unshare', ['-Ur', 'true']).status !== 0 &&
  'it needs a user namespace of Linux, whose root may read the file';

// A user namespace in which FOLDER/nas is a FUSE mount that no program serves,
// as a network disk whose server is gone.
const withHungNas = [
  ...['unshare', '-Urm', 'sh', '-c'],
  'exec 3<>/dev/fuse && mount -i -t fuse -o fd=3,rootmode=40000,user_id=0,group_id=0 none "$FOLDER/nas" && exec "$@"',
  'sh',
] as const;

function runOnePass(
  folder: string,
  out: string,
  inside: readonly string[] = [],
  exclude: readonly string[] = [],
): unknown {
  const [command = process.execPath, ...args] = [
    ...inside,
    ...[process.execPath, '--input-type=module', '-e', onePass],
  ];
  const { status, stdout, stderr } = spawnSync(command, args, {
    cwd: join(import.meta.dirname, '..'),
    env: {
      ...process.env,
      SOURCE: pathToFileURL(join(import.meta.dirname, 'directory-source.ts'))
        .href,
      FOLDER: folder,
      OUT: out,
      EXCLUDE: JSON.stringify(exclude),
    },
    encoding: 'utf8',
    timeout: 60_000,
    // A process that waits for a hung mount ends by no other signal.
    killSignal: 'SIGKILL',
  });
  assert.equal(status, 0, stderr.slice(0, 1000));
  return JSON.parse(stdout);
}

test(
  'a file that is refused from the start loads with access, also when the file did not change',
  { skip: skipWithoutNamespace },
  async () => {
    await using folder = await new TemporaryFiles().directory('folder-', {
      files: { 'a.md': 'one', 'secret.md': 'two' },
    });
    await using scratch = await new TemporaryFiles().directory('host-');
    await chmod(join(folder.path, 'secret.md'), 0o000);

    const refused = runOnePass(folder.path, scratch.path);
    const again = runOnePass(folder.path, scratch.path);
    const allowed = runOnePass(folder.path, scratch.path, asRoot);

    const named = {
      deleted: 0,
      unread: ['secret.md'],
      texts: { 'a.md': 'one' },
    };
    assert.deepEqual(refused, { count: 1, ...named });
    assert.deepEqual(again, { count: 0, ...named });
    assert.deepEqual(allowed, {
      count: 1,
      deleted: 0,
      unread: [],
      texts: { 'a.md': 'one', 'secret.md': 'two' },
    });
  },
);

test(
  'a loaded file that this process may no longer read keeps its row and its text and is named, and a run with access writes nothing',
  { skip: skipWithoutNamespace },
  async () => {
    await using folder = await new TemporaryFiles().directory('folder-', {
      files: { 'a.md': 'one', 'secret.md': 'two' },
    });
    await using scratch = await new TemporaryFiles().directory('host-');
    await chmod(join(folder.path, 'secret.md'), 0o000);
    const texts = { 'a.md': 'one', 'secret.md': 'two' };

    const loaded = runOnePass(folder.path, scratch.path, asRoot);
    const refused = runOnePass(folder.path, scratch.path);
    const allowed = runOnePass(folder.path, scratch.path, asRoot);

    assert.deepEqual(loaded, { count: 2, deleted: 0, unread: [], texts });
    assert.deepEqual(refused, {
      count: 0,
      deleted: 0,
      unread: ['secret.md'],
      texts,
    });
    assert.deepEqual(allowed, { count: 0, deleted: 0, unread: [], texts });
  },
);

test(
  'an excluded folder whose disk never answers loses its rows, and the run ends',
  { skip: skipWithoutNamespace },
  async () => {
    await using folder = await new TemporaryFiles().directory('folder-', {
      files: { 'home.md': 'home', 'nas/a.md': 'a' },
    });
    await using scratch = await new TemporaryFiles().directory('host-');
    runOnePass(folder.path, scratch.path);

    const excluded = runOnePass(folder.path, scratch.path, withHungNas, [
      'nas',
    ]);

    assert.deepEqual(excluded, {
      count: 0,
      deleted: 1,
      unread: [],
      texts: { 'home.md': 'home' },
    });
  },
);

test('a full refresh with an unreadable folder fails and keeps the last complete load', async () => {
  await using folder = await new TemporaryFiles().directory('folder-', {
    files: { 'a.md': '1', 'x/1.md': '1' },
  });
  await using scratch = await new TemporaryFiles().directory('host-');
  const host = new Host(scratch.path);
  const pipeline = host.pipeline(
    new DirectorySource({ directories: [folder.path] }),
    { modes: fullRefresh },
  );
  await load(pipeline);
  const loaded = host.files();
  await chmod(join(folder.path, 'x'), 0o000);
  try {
    const { failures } = await load(pipeline);

    assert.ok(failures[0]?.error instanceof UnreadEntriesError);
    assert.equal(loaded.length, 2);
    assert.deepEqual(host.files(), loaded);
  } finally {
    await chmod(join(folder.path, 'x'), 0o755);
  }
});

test('a missing folder, and an empty folder in its place, fail and delete nothing, and the folder that comes back writes nothing', async () => {
  await using scratch = await new TemporaryFiles().directory('host-', {
    files: { 'disk/a.md': '1', 'disk/x/b.md': '1', 'other/c.md': '1' },
  });
  const disk = join(scratch.path, 'disk');
  const away = join(scratch.path, 'away');
  const host = new Host(scratch.path);
  const pipeline = host.pipeline(
    new DirectorySource({ directories: [disk, join(scratch.path, 'other')] }),
  );
  await load(pipeline);
  const loaded = host.files();
  await rename(disk, away);
  await writeFile(join(scratch.path, 'other/new.md'), '1');

  const missing = await load(pipeline);
  await mkdir(disk);
  const empty = await load(pipeline);

  for (const { deleted, failures } of [missing, empty]) {
    assert.equal(deleted, 0);
    assert.equal(failures.length, 1);
    assert.equal(failures[0]?.failureType, 'config');
    assert.ok(failures[0].error instanceof DirectoryUnavailableError);
    assert.equal(failures[0].error.directory, disk);
  }
  assert.equal(missing.count, 1);
  assert.deepEqual(
    host.files(),
    [...loaded, join(scratch.path, 'other/new.md')].toSorted(),
  );
  await rm(disk, { recursive: true });
  await rename(away, disk);
  assert.deepEqual(await load(pipeline), {
    count: 0,
    deleted: 0,
    failures: [],
  });
});

test('a folder that the user empties in place loses its rows', async () => {
  await using folder = await new TemporaryFiles().directory('folder-', {
    files: { 'a.md': '1', 'x/b.md': '1' },
  });
  await using scratch = await new TemporaryFiles().directory('host-');
  const host = new Host(scratch.path);
  const pipeline = host.pipeline(
    new DirectorySource({ directories: [folder.path] }),
  );
  await load(pipeline);
  await rm(join(folder.path, 'a.md'));
  await rm(join(folder.path, 'x'), { recursive: true });

  const result = await load(pipeline);

  assert.deepEqual(result, { count: 0, deleted: 2, failures: [] });
  assert.deepEqual(host.files(), []);
});

test('a folder that is deleted, made again at the same path and left empty deletes nothing', async () => {
  await using scratch = await new TemporaryFiles().directory('host-', {
    files: { 'folder/a.md': '1' },
  });
  const folder = join(scratch.path, 'folder');
  const host = new Host(scratch.path);
  const pipeline = host.pipeline(
    new DirectorySource({ directories: [folder] }),
  );
  await load(pipeline);
  const { ino } = await stat(folder);
  await rm(folder, { recursive: true });
  // ext4 gives the inode of the deleted folder to one of the next new ones.
  let made = '';
  for (let index = 0; index < 100; index += 1) {
    made = join(scratch.path, `made-${index}`);
    await mkdir(made);
    if ((await stat(made)).ino === ino) break;
  }
  await rename(made, folder);

  const { deleted, failures } = await load(pipeline);

  assert.equal(deleted, 0);
  assert.ok(failures[0]?.error instanceof DirectoryUnavailableError);
  assert.deepEqual(host.files(), [join(folder, 'a.md')]);
});

test('a folder has the same rows for each spelling of its path', async () => {
  await using folder = await new TemporaryFiles().directory('folder-', {
    files: { 'a.md': '1' },
  });
  await using scratch = await new TemporaryFiles().directory('host-');
  const host = new Host(scratch.path);
  const pass = (directory: string) =>
    load(host.pipeline(new DirectorySource({ directories: [directory] })));
  await pass(folder.path);

  const results = [
    await pass(`${folder.path}/`),
    await pass(`${folder.path}/x/..`),
  ];

  const nothing = { count: 0, deleted: 0, failures: [] };
  assert.deepEqual(results, [nothing, nothing]);
  assert.deepEqual(host.files(), [join(folder.path, 'a.md')]);
});

test('another folder with files at the path replaces the rows, and is then the one that an empty folder cannot replace', async () => {
  await using scratch = await new TemporaryFiles().directory('host-', {
    files: { 'disk/a.md': '1', 'second/b.md': '1' },
  });
  const disk = join(scratch.path, 'disk');
  const host = new Host(scratch.path);
  const pipeline = host.pipeline(new DirectorySource({ directories: [disk] }));
  await load(pipeline);
  await rename(disk, join(scratch.path, 'first'));
  await rename(join(scratch.path, 'second'), disk);

  const replaced = await load(pipeline);
  await rename(disk, join(scratch.path, 'second'));
  await rename(join(scratch.path, 'first'), disk);
  await rm(join(disk, 'a.md'));
  const emptied = await load(pipeline);

  assert.deepEqual(replaced, { count: 1, deleted: 1, failures: [] });
  assert.ok(emptied.failures[0]?.error instanceof DirectoryUnavailableError);
  assert.deepEqual(host.files(), [join(disk, 'b.md')]);
});

// Reads no text, and fails for good after a number of files, as a disk that
// goes bad during a first load.
class FailingParser extends DocumentParser {
  #left: number;

  constructor(reads: number) {
    super('test:failing');
    this.#left = reads;
  }

  parse(): Promise<string> {
    this.#left -= 1;
    return this.#left < 0
      ? Promise.reject(new Error('The disk failed'))
      : Promise.resolve('');
  }
}

test('a first load that stops after it committed some files knows their folder, so an empty folder in its place deletes none of them', async () => {
  await using scratch = await new TemporaryFiles().directory('host-', {
    files: Object.fromEntries(
      Array.from({ length: 10_050 }, (_, index) => [`disk/${index}.md`, '']),
    ),
  });
  const disk = join(scratch.path, 'disk');
  const host = new Host(scratch.path);
  const source = new DirectorySource({ directories: [disk] });
  const pipeline = host.pipeline(source, {
    target: host.destination.table('files', (c) => [
      c.text('directory'),
      c.text('path'),
      c
        .text('content')
        .from(source.files.file)
        .parse(new FailingParser(10_020)),
    ]),
  });

  const stopped = await load(pipeline);
  await rename(disk, join(scratch.path, 'away'));
  await mkdir(disk);
  const replaced = await load(pipeline);

  assert.equal(stopped.count, 10_000);
  assert.match(String(stopped.failures[0]?.error), /The disk failed/);
  assert.equal(replaced.deleted, 0);
  assert.ok(replaced.failures[0]?.error instanceof DirectoryUnavailableError);
  assert.equal(host.files().length, 10_000);
});

// A clock that moves only while its pipeline waits on it. A read of the file
// system takes real time, so a clock that moved meanwhile would end it with a
// timeout.
class SteppedClock {
  readonly clock = createClock();
  // The last timer that the pipeline set.
  #timer = { delay: 0, due: 0 };

  constructor() {
    const { setTimeout } = this.clock;
    this.clock.setTimeout = Object.assign(
      (...[callback, delay, ...values]: Parameters<typeof setTimeout>) => {
        this.#timer = {
          delay: Number(delay),
          due: this.clock.now + Number(delay),
        };
        return setTimeout(callback, delay, ...values);
      },
      setTimeout,
    );
  }

  // Moves the clock by step each time that the pipeline waits step or longer,
  // until next settles.
  async until<T>(
    next: Promise<T>,
    step: number,
    signal: AbortSignal,
  ): Promise<T> {
    const settled = (async () => {
      await Promise.allSettled([next]);
      return 'settled' as const;
    })();
    for (;;) {
      const waits = waitFor(
        () => {
          const { delay, due } = this.#timer;
          assert.ok(delay >= step);
          assert.ok(due > this.clock.now);
        },
        { signal, interval: 1 },
      );
      if ((await Promise.race([settled, waits])) === 'settled') return next;
      await this.clock.tickAsync(step);
    }
  }
}

// The time between two checks of a watch.
const checkInterval = process.platform === 'darwin' ? 10_000 : 1000;

// Reads a file as text, and first removes the file at victim, as a user who
// deletes a file during a pass.
class RemovingParser extends DocumentParser {
  readonly #victim: string;

  constructor(victim: string) {
    super('test:removing');
    this.#victim = victim;
  }

  async parse(path: string): Promise<string> {
    if (path !== this.#victim) await rm(this.#victim, { force: true });
    return readFile(path, 'utf8');
  }
}

test('a file that goes away between its listing and its read costs one retry, and every other file loads with its text', async (t) => {
  await using folder = await new TemporaryFiles().directory('folder-', {
    files: { '1.md': 'one', '2.md': 'two', '3.md': 'three' },
  });
  await using scratch = await new TemporaryFiles().directory('host-');
  // A pass reads the files in the order that the folder lists them, so the
  // file to remove is the last one that a first pass reads.
  const order: string[] = [];
  class RecordingParser extends DocumentParser {
    async parse(path: string): Promise<string> {
      order.push(path);
      return '';
    }
  }
  await using rehearsal = await new TemporaryFiles().directory('rehearsal-');
  const source = new DirectorySource({ directories: [folder.path] });
  const withText = (host: Host, parser: DocumentParser) =>
    host.destination.table('files', (c) => [
      c.text('directory'),
      c.text('path'),
      c.text('content').from(source.files.file).parse(parser),
    ]);
  const first = new Host(rehearsal.path);
  await load(
    first.pipeline(source, {
      target: withText(first, new RecordingParser('test:recording')),
    }),
  );
  const victim = order.at(-1);
  if (victim === undefined) throw new Error('the first pass read no file');
  const host = new Host(scratch.path);
  const stepped = new SteppedClock();

  const result = await stepped.until(
    load(
      host.pipeline(source, {
        clock: stepped.clock,
        target: withText(host, new RemovingParser(victim)),
      }),
    ),
    5000,
    t.signal,
  );

  assert.deepEqual(result.failures, []);
  using database = open(host.destination.path, { readOnly: true });
  assert.deepEqual(
    database
      .prepare('SELECT "path", "content" FROM "files" ORDER BY "path"')
      .all()
      .map((row) => ({ ...row })),
    [
      { path: '1.md', content: 'one' },
      { path: '2.md', content: 'two' },
      { path: '3.md', content: 'three' },
    ].filter(({ path }) => join(folder.path, path) !== victim),
  );
});

test('a folder that goes away during a pass deletes no rows', async () => {
  await using scratch = await new TemporaryFiles().directory('host-', {
    files: { 'disk/a.md': '1', 'disk/x/b.md': '1' },
  });
  const disk = join(scratch.path, 'disk');
  // Takes the folder away once it reads the edited file, before the pass
  // lists the folder below.
  class UnmountingParser extends DocumentParser {
    async parse(path: string): Promise<string> {
      const text = await readFile(path, 'utf8');
      if (text === 'edited') await rename(disk, join(scratch.path, 'away'));
      return text;
    }
  }
  const source = new DirectorySource({ directories: [disk] });
  const host = new Host(scratch.path);
  const pipeline = host.pipeline(source, {
    target: host.destination.table('files', (c) => [
      c.text('directory'),
      c.text('path'),
      c
        .text('content')
        .from(source.files.file)
        .parse(new UnmountingParser('test:unmounting')),
    ]),
  });
  await load(pipeline);
  await writeFile(join(disk, 'a.md'), 'edited');

  const { deleted, failures } = await load(pipeline);

  assert.equal(deleted, 0);
  assert.ok(failures[0]?.error instanceof DirectoryUnavailableError);
  assert.deepEqual(host.files(), [join(disk, 'a.md'), join(disk, 'x/b.md')]);
});

test('a parser that misses a program of its own is no vanished file, so the run does not try again', async (t) => {
  await using folder = await new TemporaryFiles().directory('folder-', {
    files: { 'a.md': '1' },
  });
  await using scratch = await new TemporaryFiles().directory('host-');
  class BrokenParser extends DocumentParser {
    async parse(): Promise<string> {
      return readFile(join(scratch.path, 'missing-model'), 'utf8');
    }
  }
  const source = new DirectorySource({ directories: [folder.path] });
  const host = new Host(scratch.path);

  const stepped = new SteppedClock();

  const { failures } = await stepped.until(
    load(
      host.pipeline(source, {
        clock: stepped.clock,
        target: host.destination.table('files', (c) => [
          c.text('directory'),
          c.text('path'),
          c
            .text('content')
            .from(source.files.file)
            .parse(new BrokenParser('test:broken')),
        ]),
      }),
    ),
    5000,
    t.signal,
  );

  assert.equal(failures[0]?.failureType, 'system');
});

const tree = {
  'a.md': '1',
  'a.txt': '1',
  '.env': '1',
  '.git/config.md': '1',
  'docs/b.md': '1',
  'docs/.hidden/c.md': '1',
  'node_modules/m/i.md': '1',
};

void test.each(
  [
    {
      name: 'no options take every file with no dot name in its path',
      options: {},
      paths: ['a.md', 'a.txt', 'docs/b.md', 'node_modules/m/i.md'],
    },
    {
      name: 'globs take the files that match one of them',
      options: { globs: ['*.txt', 'docs/**'] },
      paths: ['a.txt', 'docs/b.md'],
    },
    {
      name: 'a glob with the dot takes a dot name at any depth',
      options: { globs: ['.*', '**/.hidden/*', '{.git/config,x}.md'] },
      paths: ['.env', '.git/config.md', 'docs/.hidden/c.md'],
    },
    {
      name: 'exclude leaves out a folder with all below it, and a file',
      options: { exclude: ['**/node_modules', '**/*.txt'] },
      paths: ['a.md', 'docs/b.md'],
    },
  ],
  ({ name, options, paths }) =>
    test(name, async () => {
      await using folder = await new TemporaryFiles().directory('folder-', {
        files: tree,
      });
      await using scratch = await new TemporaryFiles().directory('host-');
      const host = new Host(scratch.path);

      await host
        .pipeline(
          new DirectorySource({ directories: [folder.path], ...options }),
        )
        .run();

      assert.deepEqual(
        host.files(),
        paths.map((path) => join(folder.path, path)),
      );
    }),
);

test('a folder that exclude or globs leave out is never listed, so it can be unreadable', async () => {
  await using folder = await new TemporaryFiles().directory('folder-', {
    files: { 'a.md': '1', '.cache/b.md': '1', 'private/c.md': '1' },
  });
  await using scratch = await new TemporaryFiles().directory('host-');
  const closed = ['.cache', 'private'].map((name) => join(folder.path, name));
  for (const path of closed) await chmod(path, 0o000);
  try {
    const host = new Host(scratch.path);

    const result = await load(
      host.pipeline(
        new DirectorySource({
          directories: [folder.path],
          exclude: ['private'],
        }),
      ),
    );

    assert.deepEqual(result, { count: 1, deleted: 0, failures: [] });
  } finally {
    for (const path of closed) await chmod(path, 0o755);
  }
});

test('a symbolic link gives no row and is not followed', async () => {
  await using target = await new TemporaryFiles().directory('target-', {
    files: { 'outside.md': '1' },
  });
  await using folder = await new TemporaryFiles().directory('folder-', {
    files: { 'a.md': '1' },
  });
  await using scratch = await new TemporaryFiles().directory('host-');
  await symlink(target.path, join(folder.path, 'linked'));
  await symlink(join(folder.path, 'a.md'), join(folder.path, 'link.md'));
  await symlink(folder.path, join(folder.path, 'loop'));
  const host = new Host(scratch.path);

  await host
    .pipeline(new DirectorySource({ directories: [folder.path] }))
    .run();

  assert.deepEqual(host.files(), [join(folder.path, 'a.md')]);
});

test(
  'two names that are not UTF-8 are named apart in the error, and the other files load',
  { skip: process.platform === 'darwin' && 'macOS refuses such a name' },
  async () => {
    await using folder = await new TemporaryFiles().directory('folder-', {
      files: { 'a.md': '1' },
    });
    await using scratch = await new TemporaryFiles().directory('host-');
    for (const byte of [0xfe, 0xff])
      writeFileSync(
        Buffer.concat([
          Buffer.from(`${folder.path}/f`),
          Buffer.from([byte]),
          Buffer.from('.md'),
        ]),
        '1',
      );
    const host = new Host(scratch.path);

    const { count, failures } = await load(
      host.pipeline(new DirectorySource({ directories: [folder.path] })),
    );

    assert.equal(count, 1);
    assert.deepEqual(host.files(), [join(folder.path, 'a.md')]);
    const error = failures[0]?.error;
    assert.ok(error instanceof UnreadEntriesError);
    assert.deepEqual(error.paths.toSorted(), [
      String.raw`f\xfe.md`,
      String.raw`f\xff.md`,
    ]);
  },
);

void test.each(
  [
    { name: 'no folder', directories: [] },
    { name: 'a relative folder', directories: ['notes'] },
    { name: 'one folder two times', directories: ['/a/notes', '/a/notes/'] },
    {
      name: 'a folder in another one, by a name that starts with ..',
      directories: ['/a', '/a/..b'],
    },
    {
      name: 'a folder in a later one',
      directories: ['/a/notes/x', '/a/notes'],
    },
    {
      name: 'a folder in an earlier one, through ..',
      directories: ['/a/notes', '/a/b/../notes/x'],
    },
  ],
  ({ name, directories }) =>
    test(`the source refuses ${name}`, () => {
      assert.throws(() => new DirectorySource({ directories }), TypeError);
    }),
);

test('the source takes folders whose names begin alike', () => {
  const source = new DirectorySource({
    directories: ['/a/notes', '/a/notes-2'],
  });

  assert.equal(source.files.name, 'files');
});

test(
  'on Linux a watch loads a change at the next tick of its minute, and not before',
  { skip: process.platform === 'darwin' && 'macOS gives change events' },
  async (t) => {
    await using folder = await new TemporaryFiles().directory('folder-', {
      files: { 'a.md': '1' },
    });
    await using scratch = await new TemporaryFiles().directory('host-');
    const stepped = new SteppedClock();
    const { clock } = stepped;
    const stop = new AbortController();
    const host = new Host(scratch.path);
    const passes = host
      .pipeline(new DirectorySource({ directories: [folder.path] }), { clock })
      .watch({ signal: AbortSignal.any([stop.signal, t.signal]) });
    try {
      await passes.next();
      await writeFile(join(folder.path, 'b.md'), '1');

      const next = await stepped.until(passes.next(), checkInterval, t.signal);

      assert.ok(!next.done);
      assert.strictEqual(next.value.kind, 'pass');
      assert.equal(next.value.outcomes[0]?.count, 1);
      using database = open(host.destination.path, { readOnly: true });
      const started = database
        .prepare('SELECT max("started_at") AS "at" FROM "sync_status"')
        .get()?.at;
      assert.match(String(started), /^1970-01-01T00:01:0[01]/);
    } finally {
      stop.abort();
      await passes.return(undefined);
    }
  },
);

test(
  'on macOS a watch loads a change made as it starts, and a later one after its event, before the hour',
  { skip: process.platform !== 'darwin' && 'only macOS gives change events' },
  async (t) => {
    await using folder = await new TemporaryFiles().directory('folder-', {
      files: { 'x/a.md': '1' },
    });
    await using scratch = await new TemporaryFiles().directory('host-');
    const stop = new AbortController();
    const passes = new Host(scratch.path)
      .pipeline(new DirectorySource({ directories: [folder.path] }))
      .watch({ signal: AbortSignal.any([stop.signal, t.signal]) });
    try {
      // The next pass that loads a file: an event of the files that the test
      // made before the watch can start a pass of its own.
      const nextLoad = async () => {
        for (;;) {
          const next = await passes.next();
          assert.ok(!next.done);
          assert.strictEqual(next.value.kind, 'pass');
          const count = next.value.outcomes[0]?.count ?? 0;
          if (count > 0) return count;
        }
      };
      await passes.next();
      await writeFile(join(folder.path, 'x/b.md'), '1');
      const atStart = await nextLoad();
      await writeFile(join(folder.path, 'x/c.md'), '1');
      const later = await nextLoad();

      assert.deepEqual([atStart, later], [1, 1]);
    } finally {
      stop.abort();
      await passes.return(undefined);
    }
  },
);

test('a watch reports a folder that goes away, and loads it again when it comes back', async (t) => {
  await using scratch = await new TemporaryFiles().directory('host-', {
    files: { 'disk/a.md': '1' },
  });
  const disk = join(scratch.path, 'disk');
  const away = join(scratch.path, 'away');
  const stepped = new SteppedClock();
  const { clock } = stepped;
  const stop = new AbortController();
  const host = new Host(scratch.path);
  const passes = host
    .pipeline(new DirectorySource({ directories: [disk] }), { clock })
    .watch({ signal: AbortSignal.any([stop.signal, t.signal]) });
  try {
    await passes.next();
    await rename(disk, away);

    const gone = await stepped.until(passes.next(), checkInterval, t.signal);
    await writeFile(join(away, 'b.md'), '1');
    await rename(away, disk);
    const goneAt = clock.now;
    const back = await stepped.until(passes.next(), checkInterval, t.signal);

    assert.ok(goneAt <= 2 * checkInterval, `it took ${goneAt} ms`);
    assert.ok(!gone.done);
    assert.strictEqual(gone.value.kind, 'pass');
    const [failed] = gone.value.outcomes;
    assert.equal(failed?.deleted, 0);
    assert.ok(failed.failures[0]?.error instanceof DirectoryUnavailableError);
    assert.ok(!back.done);
    assert.strictEqual(back.value.kind, 'pass');
    assert.equal(back.value.outcomes[0]?.count, 1);
    assert.deepEqual(host.files(), [join(disk, 'a.md'), join(disk, 'b.md')]);
  } finally {
    stop.abort();
    await passes.return(undefined);
  }
});

test('a folder with more folders than one batch gives each file one time', async () => {
  const paths = Array.from({ length: 600 }, (_, index) => [
    `${index}/a.md`,
    `${index}/x/b.md`,
  ]).flat();
  await using folder = await new TemporaryFiles().directory('folder-', {
    files: Object.fromEntries(paths.map((path) => [path, ''])),
  });
  await using scratch = await new TemporaryFiles().directory('host-');
  const host = new Host(scratch.path);

  const result = await load(
    host.pipeline(new DirectorySource({ directories: [folder.path] }), {
      modes: fullRefresh,
    }),
  );

  assert.deepEqual(result, { count: 1200, deleted: 0, failures: [] });
  assert.deepEqual(
    host.files(),
    paths.map((path) => join(folder.path, path)).toSorted(),
  );
});

// The placeholders in folder that the source can meet: it takes no dot name.
// The search does not go into a placeholder, which would download it.
function countPlaceholders(folder: string, ...type: string[]): number {
  const { stdout } = spawnSync(
    '/usr/bin/find',
    [folder, '-flags', '+dataless', '-prune', ...type, '-print0'],
    { encoding: 'utf8', maxBuffer: Infinity },
  );
  return stdout
    .split('\0')
    .filter((path) => path !== '')
    .filter((path) => !path.slice(folder.length).includes('/.')).length;
}

// It reads the iCloud Drive of the user, so it compares counts only: a
// failure prints no name.
test(
  'on macOS each iCloud file that is not on the Mac gives its row with no file, and a run downloads none',
  { skip: process.platform !== 'darwin' && 'only macOS has iCloud Drive' },
  async (t) => {
    const drive = join(
      homedir(),
      'Library/Mobile Documents/com~apple~CloudDocs',
    );
    const before = countPlaceholders(drive);
    const files = countPlaceholders(drive, '-type', 'f');
    if (files === 0) {
      t.skip('iCloud Drive has no file that is not on this Mac');
      return;
    }
    await using scratch = await new TemporaryFiles().directory('host-');
    const host = new Host(scratch.path);
    const source = new DirectorySource({ directories: [drive] });

    const { failures } = await load(
      host.pipeline(source, {
        target: host.destination.table('files', (c) => [
          c.text('directory'),
          c.text('path'),
          c.boolean('availableLocally'),
          c.text('ref').from(source.files.file.store(source.originals)),
        ]),
      }),
    );

    // A file of the user that this process may not read is no failure here.
    const others = failures.filter(
      ({ error }) => !(error instanceof UnreadEntriesError),
    );
    assert.equal(others.length, 0);
    using database = open(host.destination.path, { readOnly: true });
    const away = database
      .prepare(
        'SELECT count(*) AS "rows", count("ref") AS "refs" FROM "files" WHERE "availableLocally" = 0',
      )
      .get();
    assert.deepEqual({ ...away }, { rows: files, refs: 0 });
    assert.equal(countPlaceholders(drive), before);
  },
);

// A first pass and a pass with no change over FOLDER, in a process of its
// own, which the test gives a small heap.
const twoPasses = `
  const { SemaphoreSlim } = await import('@zukhruf/async');
  const { Connection, Copy, Pipeline } = await import('@eltjs/elt');
  const { SQLiteDestination, SQLiteSyncHistory, warehouse } = await import('@eltjs/elt-sqlite');
  const { open } = await import('@zukhruf/sqlite-open');
  const { DirectorySource } = await import(process.env.SOURCE);
  const source = new DirectorySource({ directories: [process.env.FOLDER] });
  const destination = new SQLiteDestination({ path: process.env.OUT + '/out.sqlite' });
  { using database = open(destination.path); warehouse.apply(database, { rows: 'keep' }); }
  const pipeline = new Pipeline({
    history: new SQLiteSyncHistory(), clock: globalThis, admission: new SemaphoreSlim(1),
    connections: [new Connection({ name: 'folders', source, destination, steps: [
      new Copy(source.files, destination.table('files'), {
        id: 'files', syncMode: 'incremental', destinationSyncMode: 'append_dedup',
      }),
    ] })],
  });
  const counts = [];
  for (let run = 0; run < 2; run += 1) counts.push((await pipeline.run())[0].count);
  process.stdout.write(JSON.stringify(counts));
`;

test('two passes over 60,000 files hold one folder at a time, so they run in a small heap', async () => {
  await using folder = await new TemporaryFiles().directory('folder-');
  await using scratch = await new TemporaryFiles().directory('host-');
  // Long names, so a pass that holds the whole listing does not fit.
  const name = 'n'.repeat(200);
  for (let index = 0; index < 60; index += 1) {
    const below = join(folder.path, `${name}-${index}`, name, name);
    await mkdir(below, { recursive: true });
    for (let file = 0; file < 1000; file += 1)
      writeFileSync(join(below, `${name}-${file}`), '');
  }

  const run = spawnSync(
    process.execPath,
    ['--max-old-space-size=48', '--input-type=module', '-e', twoPasses],
    {
      cwd: join(import.meta.dirname, '..'),
      env: {
        ...process.env,
        SOURCE: pathToFileURL(join(import.meta.dirname, 'directory-source.ts'))
          .href,
        FOLDER: folder.path,
        OUT: scratch.path,
      },
      encoding: 'utf8',
      timeout: 300_000,
    },
  );

  // V8 names a heap limit it reached in the first lines it writes.
  assert.equal(
    run.status,
    0,
    `${run.signal ?? ''} ${run.error?.message ?? ''}\n${run.stderr.slice(0, 1000)}`,
  );
  assert.equal(run.stdout, '[60000,0]');
});
