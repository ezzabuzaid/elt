import assert from 'node:assert/strict';
import { AsyncLocalStorage, createHook } from 'node:async_hooks';
import {
  copyFile,
  mkdir,
  stat,
  symlink,
  utimes,
  writeFile,
} from 'node:fs/promises';
import { join } from 'node:path';

import { ChangeWatcher } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { parquetWriteBuffer } from 'hyparquet-writer';

import {
  type ListedParquetFile,
  MissingListedFileError,
  ParquetFolder,
  ParquetFolderUnavailableError,
  ParquetFolderVersion,
} from './index.ts';

type Manifest = readonly [ListedParquetFile, ...ListedParquetFile[]];

const file = (...columns: readonly string[]) =>
  new Uint8Array(
    parquetWriteBuffer({
      columnData: columns.map((name) => ({ name, type: 'INT32', data: [1] })),
    }),
  );

const directory = (files: Record<string, Uint8Array> = {}) =>
  new TemporaryFiles().directory('sdk-parquet-files-', { files });

const list = (root: string, files: Manifest) =>
  new ParquetFolder({ root, files }).list();

const listed = (
  path: string,
  partition: ListedParquetFile['partition'] = {},
): ListedParquetFile => ({ path, partition });

// The fingerprint of each file of the manifest, in its order.
async function fingerprints(root: string, files: Manifest): Promise<string[]> {
  const found: string[] = [];
  for (const each of (await list(root, files)).files) {
    await using opened = await each.open();
    found.push(opened.fingerprint);
  }
  return found;
}

// How many times a listing of the folder asks the disk. The hook sees the whole
// process, where the other tests of this file ask the disk at the same time.
async function questions(folder: ParquetFolder): Promise<number> {
  let asked = 0;
  const own = new AsyncLocalStorage<true>();
  const hook = createHook({
    init(_id, type) {
      if (type === 'FSREQPROMISE' && own.getStore()) asked++;
    },
  }).enable();
  try {
    await own.run(true, () => folder.list());
  } finally {
    hook.disable();
  }
  return asked;
}

// Breaks when a stale file that the manifest dropped is loaded, or when the files
// come in the order of their paths, which moves the merged columns.
test('a manifest lists its files in its order, and no other file of the folder', async () => {
  await using folder = await directory({
    'a.parquet': file('a'),
    'data/b.parquet': file('b'),
    'stale.parquet': file('stale'),
  });

  const listing = await list(folder.path, [
    listed('data/b.parquet'),
    listed('a.parquet'),
  ]);

  assert.deepEqual(
    listing.files.map(({ path }) => path),
    ['data/b.parquet', 'a.parquet'],
  );
  const { merged, byFile } = await listing.columns();
  assert.deepEqual(
    merged.map(({ name }) => name),
    ['b', 'a'],
  );
  // With no partition values, the path alone says which file it is.
  assert.deepEqual([...byFile.keys()], ['data/b.parquet', 'a.parquet']);
});

// Breaks when a character of a glob in a path is read as one, or a link of a
// folder that `hf download` makes is not followed.
test('a listed path is the text of a name, also of a link', async () => {
  await using scratch = await directory({
    'blobs/4f1c': file('id'),
    'snapshot/a1.parquet': file('id'),
  });
  const root = join(scratch.path, 'snapshot');
  await symlink('../blobs/4f1c', join(root, 'a[1]{b}.parquet'));

  const [found, ...others] = (await list(root, [listed('a[1]{b}.parquet')]))
    .files;

  assert.deepEqual(others, []);
  assert.equal(found?.path, 'a[1]{b}.parquet');
  await using opened = await found.open();
  assert.equal(opened.parquet.rowCount, 1);
});

// Breaks when a file that a download has not brought yet is left out: a caller
// deletes the rows of each file that a listing lacks.
void test.each<[string, (root: string) => Promise<unknown>]>(
  [
    ['nothing is at', async () => {}],
    ['a folder is at', (root) => mkdir(join(root, 'data/b.parquet'))],
    [
      'a link that leads to nothing is at',
      (root) => symlink('/no/such/blob', join(root, 'data/b.parquet')),
    ],
  ],
  ([name, arrange]) =>
    test(`a listing fails when ${name} a listed path, and names it`, async () => {
      await using folder = await directory({
        'a.parquet': file('id'),
        'data/c.parquet': file('id'),
      });
      await arrange(folder.path);

      await assert.rejects(
        list(folder.path, [
          listed('a.parquet'),
          listed('data/b.parquet'),
          listed('data/c.parquet'),
        ]),
        (error) => {
          assert.ok(error instanceof ParquetFolderUnavailableError);
          assert.equal(error.root, folder.path);
          assert.match(error.message, /"data\/b\.parquet"/);
          return true;
        },
      );
    }),
);

// Breaks when the folder of a listed file that is not there is another error than
// the file itself.
test('a listing fails when the folder of a listed path is not there', async () => {
  await using folder = await directory({ 'a.parquet': file('id') });

  await assert.rejects(
    list(folder.path, [listed('train/b.parquet')]),
    (error) => {
      assert.ok(error instanceof ParquetFolderUnavailableError);
      assert.match(error.message, /"train\/b\.parquet"/);
      return true;
    },
  );
});

// Breaks when a caller that waits for a download waits also for a root that nobody
// made, or cannot tell the file that it waits for from any other outage.
test('a listed file that is not there is another error than a root that is not there', async () => {
  await using folder = await directory();
  const files: Manifest = [listed('a.parquet')];

  await assert.rejects(list(folder.path, files), MissingListedFileError);
  await assert.rejects(list(join(folder.path, 'no'), files), (error) => {
    assert.ok(error instanceof ParquetFolderUnavailableError);
    assert.ok(!(error instanceof MissingListedFileError));
    return true;
  });
});

// Breaks when the folder names win over the manifest, or give a column beside it,
// and when a value goes to the wrong key because an object has its keys in
// another order.
test('the partition of a listed file is its constant columns, and its folder names give none', async () => {
  await using folder = await directory({
    'year=2024/a.parquet': file('id'),
    'year=2025/b.parquet': file('id', 'split'),
  });

  const listing = await list(folder.path, [
    listed('year=2024/a.parquet', { split: 'train', side: 'left' }),
    listed('year=2025/b.parquet', { side: '', split: '01' }),
  ]);

  assert.deepEqual(listing.partitionKeys, ['side', 'split']);
  assert.deepEqual(
    listing.files.map(({ partition }) => [...partition]),
    [
      [
        ['side', 'left'],
        ['split', 'train'],
      ],
      [
        ['side', ''],
        ['split', '01'],
      ],
    ],
  );
  assert.deepEqual(
    listing.files.map(({ id }) => id),
    [
      'year=2024/a.parquet:["side","left"]:["split","train"]',
      'year=2025/b.parquet:["side",""]:["split","01"]',
    ],
  );
  const { merged, clashes } = await listing.columns();
  assert.deepEqual(
    merged.map(({ name }) => name),
    ['id', 'split'],
  );
  assert.deepEqual(clashes, ['split']);
});

// Breaks when a file that two splits have is loaded for one of them only, or when
// a caller that keys its state by the file takes the two for one.
test('a path that is listed with two partitions is two files, with two fingerprints', async () => {
  await using folder = await directory({ 'corpus.parquet': file('id') });
  const manifest: Manifest = [
    listed('corpus.parquet', { split: 'dev' }),
    listed('corpus.parquet', { split: 'test' }),
  ];

  const listing = await list(folder.path, manifest);

  assert.deepEqual(
    listing.files.map(({ path, partition }) => [path, partition.get('split')]),
    [
      ['corpus.parquet', 'dev'],
      ['corpus.parquet', 'test'],
    ],
  );
  const ids = listing.files.map(({ id }) => id);
  assert.equal(new Set(ids).size, 2);
  const given = await fingerprints(folder.path, manifest);
  assert.equal(new Set(given).size, 2);
  const { byFile } = await listing.columns();
  assert.deepEqual(
    [...byFile].map(([id, { fingerprint }]) => [id, fingerprint]),
    ids.map((id, place) => [id, given[place]]),
  );
});

// Breaks when a file that a manifest moves to another split keeps its old rows,
// or when a new revision, which is another folder with the same bytes, loads
// every file again.
test('a listed file has another fingerprint for another partition, and the same one in a copy of the folder', async () => {
  await using folder = await directory({ 'a.parquet': file('id') });
  await using other = await directory();
  const path = join(folder.path, 'a.parquet');
  const copy = join(other.path, 'a.parquet');
  await copyFile(path, copy);
  const { mtime } = await stat(path);
  for (const each of [path, copy]) await utimes(each, mtime, mtime);
  const train: Manifest = [listed('a.parquet', { split: 'train' })];
  const [before] = await fingerprints(folder.path, train);

  assert.deepEqual(await fingerprints(other.path, train), [before]);
  assert.notDeepEqual(
    await fingerprints(folder.path, [listed('a.parquet', { split: 'test' })]),
    [before],
  );
});

// Breaks when a manifest that is written again with its keys in another order
// loads every file again, or gives the partition columns another order.
test('a manifest that writes its partition keys in another order lists the same files', async () => {
  await using folder = await directory({
    'a.parquet': file('id'),
    'b.parquet': file('id'),
  });
  const manifests: Manifest[] = [
    [
      listed('a.parquet', { split: 'dev', side: 'left' }),
      listed('b.parquet', { split: 'test', side: 'right' }),
    ],
    [
      listed('a.parquet', { side: 'left', split: 'dev' }),
      listed('b.parquet', { side: 'right', split: 'test' }),
    ],
  ];

  const [inOrder, inAnotherOrder] = await Promise.all(
    manifests.map(async (files) => {
      const listing = await list(folder.path, files);
      const { byFile } = await listing.columns();
      return {
        partitionKeys: listing.partitionKeys,
        files: Array.from(byFile, ([id, { fingerprint }]) => [id, fingerprint]),
      };
    }),
  );

  assert.equal(inOrder?.files.length, 2);
  assert.deepEqual(inAnotherOrder, inOrder);
});

// Breaks when the refusal of other partition keys is one of another order too.
test('a manifest whose files have the same partition keys in different orders is accepted', async () => {
  await using folder = await directory({
    'a.parquet': file('id'),
    'b.parquet': file('id'),
  });

  const { files } = await list(folder.path, [
    listed('a.parquet', { split: 'dev', side: 'left' }),
    listed('b.parquet', { side: 'right', split: 'test' }),
  ]);

  assert.deepEqual(
    files.map(({ partition }) => [
      partition.get('split'),
      partition.get('side'),
    ]),
    [
      ['dev', 'left'],
      ['test', 'right'],
    ],
  );
});

// Breaks when a manifest that replaces the globs of a set with two partition keys
// loads every file again.
test('the id of a globbed file has its partition keys sorted, and the listing has them in the order of the path', async () => {
  const path = 'split=dev/side=left/a.parquet';
  await using folder = await directory({ [path]: file('id') });
  const globbed = await new ParquetFolder({
    root: folder.path,
    globs: ['**'],
  }).list();
  const named = await list(folder.path, [
    listed(path, { split: 'dev', side: 'left' }),
  ]);

  assert.deepEqual(globbed.partitionKeys, ['split', 'side']);
  const id = `${path}:["side","left"]:["split","dev"]`;
  const [fromGlob, fromManifest] = await Promise.all(
    [globbed, named].map(async (listing) =>
      Array.from((await listing.columns()).byFile, ([key, columns]) => [
        key,
        columns.fingerprint,
      ]),
    ),
  );
  assert.equal(fromGlob?.[0]?.[0], id);
  assert.deepEqual(fromGlob, fromManifest);
});

// Breaks when a globbed file whose set gets or loses its partition keys keeps the
// rows that have the old values, since nothing wrote the file.
test('a globbed file and a listed one with the same path and partition are the same file', async () => {
  await using folder = await directory({ 'split=dev/a.parquet': file('id') });

  const listings = [
    await new ParquetFolder({ root: folder.path, globs: ['**'] }).list(),
    await list(folder.path, [listed('split=dev/a.parquet', { split: 'dev' })]),
  ];

  const [globbed, named] = await Promise.all(
    listings.map(async (listing) =>
      Array.from((await listing.columns()).byFile, ([id, { fingerprint }]) => [
        id,
        fingerprint,
      ]),
    ),
  );
  assert.equal(globbed?.length, 1);
  assert.deepEqual(globbed, named);
});

// Breaks when each file asks for its folders again: a link that moves between two
// answers then gives files of two folders in one listing, and no error.
test('each more file in a folder of a manifest is one more question to the disk', async () => {
  const paths = Array.from({ length: 20 }, (_, i) => `data/x/y/${i}.parquet`);
  await using folder = await directory(
    Object.fromEntries(paths.map((path) => [path, file('id')])),
  );
  const [first = '', ...others] = paths;

  const one = await questions(
    new ParquetFolder({ root: folder.path, files: [listed(first)] }),
  );
  const all = await questions(
    new ParquetFolder({
      root: folder.path,
      files: [listed(first), ...others.map((path) => listed(path))],
    }),
  );

  assert.equal(all - one, others.length);
});

// Breaks when each glob reads the folder again: two globs then see two states of
// it, and a file that is renamed between them is in the listing twice or not at
// all.
test('two globs that go into one folder read it once', async () => {
  await using folder = await directory({
    'data/a.parquet': file('id'),
    'data/b.parquet': file('id'),
  });

  const one = await questions(
    new ParquetFolder({ root: folder.path, globs: ['data/*.parquet'] }),
  );
  const two = await questions(
    new ParquetFolder({
      root: folder.path,
      globs: ['data/a*.parquet', 'data/b*.parquet'],
    }),
  );

  assert.equal(two, one);
});

// Breaks when one file has two spellings and so is two files, when a listing
// leaves the root, or when a row has no value for a partition key.
void test.each<[string, Manifest, RegExp]>(
  [
    ...['./a.parquet', '/a.parquet', 'data//a.parquet', '../a.parquet', ''].map(
      (path): [string, Manifest, RegExp] => [
        `the path ${JSON.stringify(path)}`,
        [listed('b.parquet'), listed(path)],
        /empty, "\." or "\.\." part/,
      ],
    ),
    [
      'a file that lacks a key',
      [listed('a.parquet', { split: 'dev' }), listed('b.parquet')],
      /"b\.parquet".*other partition keys.*\["split"\]/,
    ],
    [
      'a file that has one more key',
      [listed('a.parquet'), listed('b.parquet', { split: 'dev' })],
      /"b\.parquet".*other partition keys.*\[\]/,
    ],
    [
      'a path that is twice with the same values, in another order',
      [
        listed('a.parquet', { split: 'dev', side: 'left' }),
        listed('a.parquet', { side: 'left', split: 'dev' }),
      ],
      /twice/,
    ],
  ],
  ([name, files, reason]) =>
    test(`a manifest with ${name} is refused`, () => {
      assert.throws(
        () => new ParquetFolder({ root: '/exports', files }),
        (error) => {
          assert.ok(error instanceof TypeError);
          assert.match(error.message, reason);
          return true;
        },
      );
    }),
);

// Breaks when a host can write both, one of which then says nothing: TypeScript
// lets an object have the properties of two members of a union, unless each
// member refuses those of the other.
test('the type of the options refuses globs beside a manifest', () => {
  // @ts-expect-error: a folder has globs or a manifest
  const { root } = new ParquetFolder({
    root: '/exports',
    globs: ['*.parquet'],
    files: [listed('a.parquet')],
  });

  assert.equal(root, '/exports');
});

// Breaks when a caller that compares the folders of two listings takes a file
// behind a link for one in the root.
test('the listing of a manifest names the folder behind a link that holds a listed file', async () => {
  await using scratch = await directory({
    'disk/a.parquet': file('id'),
    'root/plain/b.parquet': file('id'),
  });
  const root = join(scratch.path, 'root');
  await symlink('../disk', join(root, 'train'));

  const { attachedFolders } = await list(root, [
    listed('train/a.parquet'),
    listed('plain/b.parquet'),
  ]);

  assert.deepEqual(
    [...attachedFolders].map(([path, { by }]) => [path, by]),
    [['train', 'link']],
  );
});

// Breaks when a watch does not wake for the last file of a download, stops at a
// folder that is half full, or wakes for a file that the manifest does not name.
test('the version of a manifest changes when its missing file is there, and not for another file', async () => {
  await using folder = await directory({ 'a.parquet': file('id') });
  const version = new ParquetFolderVersion(
    new ParquetFolder({
      root: folder.path,
      files: [listed('a.parquet'), listed('b.parquet')],
    }),
  );
  const stop = new AbortController();
  const checks = new ChangeWatcher([version], {
    interval: 1,
    timeout: 60_000,
    clock: globalThis,
  }).watch(stop.signal);
  const states: (string | undefined)[] = [];
  try {
    for (const name of ['', 'c.parquet', 'b.parquet', 'd.parquet']) {
      if (name !== '') await writeFile(join(folder.path, name), 'x');
      const { value } = await checks.next();
      states.push(value?.get(version)?.state);
    }
  } finally {
    stop.abort();
    await checks.return();
  }

  assert.deepEqual(states, ['changed', 'unchanged', 'changed', 'unchanged']);
});
