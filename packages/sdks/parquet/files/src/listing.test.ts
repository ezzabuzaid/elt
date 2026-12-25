import assert from 'node:assert/strict';
import { globSync } from 'node:fs';
import { chmod, mkdir, rename, rm, symlink, writeFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';

import { TemporaryFiles, isErrno } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { parquetWriteBuffer } from 'hyparquet-writer';

import { NotParquetError } from '@eltjs/codec-parquet';

import { ParquetFolder, ParquetFolderUnavailableError } from './index.ts';

const orders = new Uint8Array(
  parquetWriteBuffer({
    columnData: [{ name: 'id', type: 'INT32', data: [1, 2] }],
  }),
);

const directory = (files: Record<string, string | Uint8Array> = {}) =>
  new TemporaryFiles().directory('sdk-parquet-files-', { files });

async function listed(
  root: string,
  ...globs: readonly [string, ...string[]]
): Promise<string[]> {
  const { files } = await new ParquetFolder({ root, globs }).list();
  return files.map(({ path }) => path);
}

// Breaks when the files come in the order of the globs, of a walk or of UTF-16,
// each of which moves a column of the merged ones.
test('the files come in the byte order of their paths', async () => {
  const paths = [
    'Z.parquet',
    'a-b.parquet',
    'a.parquet',
    'a/b.parquet',
    'a/c/d.parquet',
    'b.parquet',
    '\u{ff61}.parquet',
    '\u{10000}.parquet',
  ];
  await using folder = await directory(
    Object.fromEntries(paths.toReversed().map((path) => [path, 'x'])),
  );

  assert.deepEqual(
    await listed(folder.path, 'b.parquet', '**/*.parquet'),
    paths,
  );
});

// Breaks when a file is read, and so loaded, once for each glob.
test('a file that two globs match is listed once', async () => {
  await using folder = await directory({
    'data/train-0.parquet': 'x',
    'data/test-0.parquet': 'x',
  });

  assert.deepEqual(
    await listed(folder.path, 'data/*.parquet', '**/train-*.parquet'),
    ['data/test-0.parquet', 'data/train-0.parquet'],
  );
});

// Breaks when a glob takes more than it says, or a folder is opened as a file.
test('a folder that a glob matches and a file that none matches are left out', async () => {
  await using folder = await directory({
    'orders.parquet/part-0.parquet': 'x',
    'README.md': 'x',
    'a.parquet': 'x',
  });

  assert.deepEqual(await listed(folder.path, '*.parquet'), ['a.parquet']);
  assert.deepEqual(await listed(folder.path, '**'), [
    'README.md',
    'a.parquet',
    'orders.parquet/part-0.parquet',
  ]);
});

// Breaks when a link is left out: a folder that `hf download` makes has nothing
// else, so its table would be empty.
void test.each<readonly [string, ...string[]]>(
  [['**/*.parquet'], ['data/*.parquet', 'more/*.parquet'], ['*/*.parquet']],
  (globs) =>
    test(`${globs.join(' and ')} follow a link to a file and a link to a folder, whose files are read`, async () => {
      await using scratch = await directory({
        'blobs/4f1c': orders,
        'disk/part-0.parquet': orders,
      });
      const root = join(scratch.path, 'snapshot');
      await mkdir(join(root, 'data'), { recursive: true });
      await symlink('../../blobs/4f1c', join(root, 'data', 'train.parquet'));
      await symlink(join(scratch.path, 'disk'), join(root, 'more'));

      const { files } = await new ParquetFolder({ root, globs }).list();

      assert.deepEqual(
        files.map(({ path }) => path),
        ['data/train.parquet', 'more/part-0.parquet'],
      );
      const rows: number[] = [];
      for (const file of files) {
        await using opened = await file.open();
        rows.push(opened.parquet.rowCount);
      }
      assert.deepEqual(rows, [2, 2]);
    }),
);

// Breaks when a listing goes round a loop until the path is too long.
test('a link to a folder that holds it ends the listing', async () => {
  await using folder = await directory({ 'data/a.parquet': 'x' });
  await symlink('..', join(folder.path, 'data', 'up'));

  assert.deepEqual(await listed(folder.path, '**/*.parquet'), [
    'data/a.parquet',
  ]);
});

// Breaks when a file is loaded once more for each path that leads to it. The link
// goes above the root, so the folder that is the loop is no link itself.
test('a link to a folder above the root lists no file of the root twice', async () => {
  await using scratch = await directory({
    'above/root/a.parquet': 'x',
    'above/beside.parquet': 'x',
  });
  const root = join(scratch.path, 'above', 'root');
  await symlink('..', join(root, 'up'));

  assert.deepEqual(await listed(root, '**/*.parquet'), [
    'a.parquet',
    'up/beside.parquet',
  ]);
});

// Breaks when a file of `hf download` whose blob is missing is taken for deleted.
void test.each(
  [
    ['*.parquet', '/no/such/blob', 'leads to nothing'],
    ['train.parquet', '/no/such/blob', 'leads to nothing'],
    ['**/*.parquet', '/no/such/blob', 'leads to nothing'],
    ['*.parquet', 'train.parquet', 'leads to itself'],
    ['**/*.parquet', 'train.parquet', 'leads to itself'],
  ] as const,
  ([pattern, target, name]) =>
    test(`a link to a file that ${name} fails the listing of ${pattern}`, async () => {
      await using folder = await directory({ 'a.parquet': 'x' });
      await symlink(target, join(folder.path, 'train.parquet'));

      await assertUnavailable(listed(folder.path, pattern), (error) => {
        assert.equal(error.root, folder.path);
        assert.match(error.message, /"train\.parquet"/);
      });
    }),
);

// Breaks when the files of a disk that is not mounted are taken for deleted.
void test.each(
  ['**/*.parquet', 'train/*.parquet', '*/*.parquet', 'train/2024/*.parquet'],
  (pattern) =>
    test(`a link to a folder that is not there fails the listing of ${pattern}`, async () => {
      await using folder = await directory({ 'a.parquet': 'x' });
      await symlink('/no/such/disk', join(folder.path, 'train'));

      await assertUnavailable(listed(folder.path, pattern), (error) => {
        assert.equal(error.root, folder.path);
        assert.match(error.message, /"train"/);
      });
    }),
);

// Breaks when a link that no glob reaches stops the source.
test('a link that leads to nothing or to itself, and that no glob reaches, is no failure', async () => {
  await using folder = await directory({ 'a.parquet': 'x' });
  await symlink('/no/such/disk', join(folder.path, 'notes'));
  await symlink('self', join(folder.path, 'self'));

  assert.deepEqual(await listed(folder.path, '*.parquet'), ['a.parquet']);
});

// Breaks when a link that no glob reaches stops the source, also when it leads to
// where this process may not go.
test(
  'a link into a folder that this process may not read fails only a listing that reaches it',
  { skip: process.getuid?.() === 0 && 'root reads every folder' },
  async () => {
    await using scratch = await directory({
      'root/a.parquet': 'x',
      'private/notes/b.parquet': 'x',
    });
    const root = join(scratch.path, 'root');
    await symlink('../private/notes', join(root, 'notes'));
    await using _denied = await deniedFolder(join(scratch.path, 'private'));

    assert.deepEqual(await listed(root, '*.parquet'), ['a.parquet']);
    await assertUnavailable(listed(root, '**/*.parquet'), (error) => {
      assert.ok(isErrno(error.cause, 'EACCES'));
    });
  },
);

// Breaks when a folder of the globs that no export made yet is a failure.
test('a folder of a glob that is not there, or that is a file, has no files', async () => {
  await using folder = await directory({ 'a.parquet': 'x', test: 'x' });
  await symlink('test', join(folder.path, 'link'));

  assert.deepEqual(
    await listed(
      folder.path,
      'train/*.parquet',
      'test/*.parquet',
      'link/*.parquet',
    ),
    [],
  );
});

// Breaks when a root that cannot be read is an empty one, whose rows a caller
// deletes.
void test.each(
  [
    ['is missing', 'gone'],
    ['is a file', 'a.parquet'],
    ['is a link that leads to nothing', 'link'],
    ['is a link that leads to itself', 'self'],
  ] as const,
  ([name, path]) =>
    test(`a root that ${name} is unavailable`, async () => {
      await using folder = await directory({ 'a.parquet': 'x' });
      await symlink('/no/such/disk', join(folder.path, 'link'));
      await symlink('self', join(folder.path, 'self'));
      const root = join(folder.path, path);

      await assertUnavailable(listed(root, '**'), (error) => {
        assert.equal(error.root, root);
      });
    }),
);

test(
  'a root that this process may not read is unavailable',
  {
    // The mode of a folder denies nothing to root.
    skip: process.getuid?.() === 0 && 'root reads every folder',
  },
  async () => {
    await using scratch = await directory({ 'export/a.parquet': 'x' });
    const root = join(scratch.path, 'export');
    await using denied = await deniedFolder(root);

    await assertUnavailable(listed(denied.path, '**'), (error) => {
      assert.equal(error.root, root);
    });
  },
);

// A folder below the root that cannot be read is a failure too, and no folder
// without files.
test(
  'a folder below the root that this process may not read fails the listing',
  { skip: process.getuid?.() === 0 && 'root reads every folder' },
  async () => {
    await using folder = await directory({
      'a.parquet': 'x',
      'secret/b.parquet': 'x',
    });
    await using _denied = await deniedFolder(join(folder.path, 'secret'));

    await assertUnavailable(listed(folder.path, '**/*.parquet'), (error) => {
      assert.equal(error.root, folder.path);
      assert.match(error.message, /secret/);
      assert.ok(isErrno(error.cause, 'EACCES'));
    });
  },
);

// The glob of @zukhruf/fs goes into each folder below `**`, and drops what the
// pattern does not match only at the end. fs.glob of Node goes into none whose
// name starts with a dot, unless the pattern does too. The root of a disk that
// macOS formatted has such a folder.
test(
  'limit of the walk: a folder that ** can never match, such as .Trashes, fails the listing when this process may not read it',
  { skip: process.getuid?.() === 0 && 'root reads every folder' },
  async () => {
    await using folder = await directory({
      'a.parquet': 'x',
      '.Trashes/b.parquet': 'x',
    });
    await using _denied = await deniedFolder(join(folder.path, '.Trashes'));

    await assertUnavailable(listed(folder.path, '**/*.parquet'), (error) => {
      assert.match(error.message, /\.Trashes/);
    });
  },
);

// APFS makes no name that is not UTF-8.
const misnamable = {
  skip: process.platform === 'darwin' && 'macOS refuses the name',
};

// The same limit (zukhruf backlog #10249).
void test.each(['.Trash-1000/files/ann\u00e9e', 'data/.h\u00e9'], (path) =>
  test(
    `limit of the walk: the folder ${path} in Latin-1, which ** can never match, fails the listing`,
    misnamable,
    async () => {
      await using folder = await directory({ 'a.parquet': 'x' });
      await writeLatin1(folder.path, `${path}/b.parquet`);

      await assertUnavailable(listed(folder.path, '**/*.parquet'), (error) => {
        assert.match(error.message, /whose name is not UTF-8/);
      });
      assert.deepEqual(globSync('**/*.parquet', { cwd: folder.path }), [
        'a.parquet',
      ]);
    },
  ),
);

// Breaks when a file that is there is left out: as text, its name is the name of
// no file, and the rows of it would be deleted. Latin-1 has é in one byte, which
// is not UTF-8.
void test.each(
  [
    ['*.parquet', 'caf\u00e9.parquet', '.', String.raw`caf\xE9.parquet`],
    ['caf?.parquet', 'caf\u00e9.parquet', '.', String.raw`caf\xE9.parquet`],
    [
      '{x,data}/*.parquet',
      'data/caf\u00e9.parquet',
      'data',
      String.raw`caf\xE9.parquet`,
    ],
    [
      '**/*.parquet',
      'data/ann\u00e9e/in.parquet',
      'data',
      String.raw`ann\xE9e`,
    ],
    ['*/in.parquet', '\u00e9\u00e8/in.parquet', '.', String.raw`\xE9\xE8`],
    ['**', 'data/r\u00e9.txt', 'data', String.raw`r\xE9.txt`],
  ] as const,
  ([pattern, path, holder, entry]) =>
    test(
      `${entry} in ${holder} fails the listing of ${pattern}, which names it`,
      misnamable,
      async () => {
        await using folder = await directory({ 'data/ok.parquet': 'x' });
        await writeLatin1(folder.path, path);

        await assertUnavailable(listed(folder.path, pattern), (error) => {
          assert.equal(error.root, folder.path);
          assert.ok(
            error.message.includes(
              `"${holder}" in it has the entry "${entry}"`,
            ),
            error.message,
          );
        });
      },
    ),
);

// Breaks when the message has the bytes of a name that are UTF-8 escaped too, so
// that nobody finds the entry.
test(
  'the error of a name that is not UTF-8 shows the rest of it as it is',
  misnamable,
  async () => {
    await using folder = await directory();
    await writeFile(
      Buffer.concat([
        Buffer.from(`${folder.path}/\u00e9\u{1f600}"`),
        Buffer.from([0xe2, 0x82]),
        Buffer.from('.parquet'),
      ]),
      'x',
    );

    await assertUnavailable(listed(folder.path, '*.parquet'), (error) => {
      assert.ok(
        error.message.includes(
          String.raw`"${'\u00e9\u{1f600}'}\"\xE2\x82.parquet"`,
        ),
        error.message,
      );
    });
  },
);

// Breaks when one stray name, which another program can write at any time, stops
// every pass.
void test.each(
  [
    ['*.parquet', 'r\u00e9.txt', 'ok.parquet'],
    ['ok.parquet', 'r\u00e9.txt', 'ok.parquet'],
    ['*/*.parquet', 'r\u00e9.txt', 'data/ok.parquet'],
    ['{data,x}/*.parquet', '.Trash-1000/files/r\u00e9', 'data/ok.parquet'],
    ['data/**/*.parquet', 'data/x/r\u00e9.txt', 'data/ok.parquet'],
    ['*.parquet', 'ann\u00e9e/in.parquet', 'ok.parquet'],
    ['*.parquet', 'caf\u00e9.parquet/in.txt', 'ok.parquet'],
    ['data/*.parquet', 'caf\u00e9.parquet', 'data/ok.parquet'],
    ['data/*.parquet', 'more/caf\u00e9.parquet', 'data/ok.parquet'],
    ['{data,x}/*.parquet', 'ann\u00e9e/in.parquet', 'data/ok.parquet'],
    ['{ok,a/b}.parquet', 'ann\u00e9e/in.parquet', 'ok.parquet'],
    ['data/{ok,x/b}.parquet', 'data/ann\u00e9e/in.parquet', 'data/ok.parquet'],
  ] as const,
  ([pattern, path, file]) =>
    test(
      `${path} in Latin-1, which ${pattern} cannot match, is no failure`,
      misnamable,
      async () => {
        await using folder = await directory({
          'ok.parquet': 'x',
          'data/ok.parquet': 'x',
        });
        await writeLatin1(folder.path, path);

        assert.deepEqual(await listed(folder.path, pattern), [file]);
      },
    ),
);

// Breaks when a deleted file with such a name in the trash of a disk stops every
// pass. Below a folder that starts with a dot, `**` lists no file with a good
// name either, so a bad one hides nothing.
test(
  'a name that is not UTF-8 in .Trash-1000 is no failure of **/*.parquet',
  misnamable,
  async () => {
    await using folder = await directory({ 'ok.parquet': 'x' });
    await writeLatin1(folder.path, '.Trash-1000/files/r\u00e9');
    await writeLatin1(folder.path, '.Trash-1000/files/caf\u00e9.parquet');

    assert.deepEqual(await listed(folder.path, '**/*.parquet'), ['ok.parquet']);
  },
);

// Breaks when the files behind a link are left out since only the name of the
// link is bad, and when a link to a file that no glob matches stops the source.
test(
  'a link whose name is not UTF-8 fails only a listing that goes into it or takes it for a file',
  misnamable,
  async () => {
    await using scratch = await directory({
      'disk/in.parquet': 'x',
      'root/ok.parquet': 'x',
    });
    const root = join(scratch.path, 'root');
    const link = (target: string, name: string) =>
      symlink(target, Buffer.from(`${root}/${name}`, 'latin1'));

    await link('ok.parquet', 'r\u00e9.txt');
    assert.deepEqual(await listed(root, '**/*.parquet'), ['ok.parquet']);

    await link('../disk', 'ann\u00e9e');
    assert.deepEqual(await listed(root, '*.parquet'), ['ok.parquet']);
    await assertUnavailable(listed(root, '**/*.parquet'), (error) => {
      assert.ok(error.message.includes(String.raw`"ann\xE9e"`), error.message);
    });

    await link('/no/such/blob', 'caf\u00e9.parquet');
    await assertUnavailable(listed(root, '*.parquet'), (error) => {
      assert.ok(
        error.message.includes(String.raw`"caf\xE9.parquet"`),
        error.message,
      );
    });
  },
);

// Breaks when an empty mount point cannot be told from a folder whose files were
// deleted.
test('the identity is that of the folder, and not of its files or its path', async () => {
  await using scratch = await directory({ 'export/a.parquet': 'x' });
  const root = join(scratch.path, 'export');
  const folder = new ParquetFolder({ root, globs: ['**'] });
  const before = await folder.list();

  await rm(join(root, 'a.parquet'));
  const emptied = await folder.list();
  assert.deepEqual(emptied.files, []);
  assert.equal(emptied.identity, before.identity);

  await rename(root, join(scratch.path, 'unmounted'));
  await mkdir(root);
  const replaced = await folder.list();
  assert.deepEqual(replaced.files, []);
  assert.notEqual(replaced.identity, before.identity);
});

// Breaks when the files behind a link go with their disk and are taken for
// deleted. The empty mount point stays, so the link still leads to a folder.
void test.each(
  ['**/*.parquet', 'data/*/*.parquet', 'data/train/*.parquet'],
  (pattern) =>
    test(`the listing of ${pattern} names the folder behind a link, and says when it is another one`, async () => {
      await using scratch = await directory({
        'disk/2024.parquet': 'x',
        'root/data/plain/a.parquet': 'x',
      });
      const root = join(scratch.path, 'root');
      const disk = join(scratch.path, 'disk');
      await symlink('../../disk', join(root, 'data', 'train'));
      const folder = new ParquetFolder({ root, globs: [pattern] });

      const before = await folder.list();
      const again = await folder.list();
      await rename(disk, join(scratch.path, 'away'));
      await mkdir(disk);
      const unmounted = await folder.list();

      assert.ok(
        before.files.some(({ path }) => path === 'data/train/2024.parquet'),
      );
      assert.deepEqual(
        [...before.attachedFolders].map(([path, { by }]) => [path, by]),
        [['data/train', 'link']],
      );
      assert.deepEqual(again.attachedFolders, before.attachedFolders);
      assert.ok(
        unmounted.files.every(({ path }) => !path.startsWith('data/train')),
      );
      assert.equal(unmounted.identity, before.identity);
      assert.deepEqual([...unmounted.attachedFolders.keys()], ['data/train']);
      assert.notDeepEqual(unmounted.attachedFolders, before.attachedFolders);
    }),
);

// Breaks when a caller that stores the folders of two equal listings gets two
// orders of them, or when the root counts as a folder below itself.
test('the folders behind links come in the order of their paths, without a root that is a link', async () => {
  await using scratch = await directory({
    'disk/a.parquet': 'x',
    'export/b/c.parquet': 'x',
  });
  await symlink('export', join(scratch.path, 'root'));
  await symlink('../../disk', join(scratch.path, 'export', 'b', 'inner'));
  await symlink('../disk', join(scratch.path, 'export', 'z'));

  const { attachedFolders } = await new ParquetFolder({
    root: join(scratch.path, 'root'),
    globs: ['z/*.parquet', '**/*.parquet'],
  }).list();

  assert.deepEqual([...attachedFolders.keys()], ['b/inner', 'z']);
});

// Breaks when a source waits for the walk of a large folder after it stopped.
// The signal aborts after the listing began and before it read a folder.
test('a listing stops when its signal aborts', async () => {
  await using folder = await directory({ 'data/a.parquet': 'x' });
  const stop = new AbortController();
  const reason = new Error('the pass ended');

  const listing = new ParquetFolder({
    root: folder.path,
    globs: ['**/*.parquet'],
  }).list({ signal: stop.signal });
  stop.abort(reason);

  await assert.rejects(listing, reason);
});

// Breaks when a stopped pass is reported as a folder that went away.
test('a signal that is aborted already wins over a root that is missing', async () => {
  await using scratch = await directory();
  const reason = new Error('the pass ended');

  await assert.rejects(
    new ParquetFolder({
      root: join(scratch.path, 'gone'),
      globs: ['*.parquet'],
    }).list({ signal: AbortSignal.abort(reason) }),
    reason,
  );
});

// Breaks when a glob that leaves files out gives a listing with no error, whose
// caller deletes the rows of those files.
void test.each(
  [
    '',
    '.',
    '/a.parquet',
    './*.parquet',
    './**/*.parquet',
    '../x/*.parquet',
    'data/',
    'data//*.parquet',
    'data/./*.parquet',
    'data/../*.parquet',
    '{./a,./b}.parquet',
    '{a,../b}.parquet',
    '{.,data}/*.parquet',
    '{data,.}/*.parquet',
    '{,data}/*.parquet',
    '{data,}/*.parquet',
    '{*.parquet,/data/*.parquet}',
    '{*.parquet,data/}',
    '{*.parquet,data/./b.parquet}',
    '{{.,x},data}/*.parquet',
    '{data,2023/..}/*.parquet',
    '{,}',
    '@(.|data)/*.parquet',
    '@(data|.)/*.parquet',
    '@(|data)/*.parquet',
    '+(..|data)/*.parquet',
    '?(.|data)/*.parquet',
    '*(.|data)/*.parquet',
    '!(.|data)/*.parquet',
    '@(@(.|x)|data)/*.parquet',
    '@(.)@(|x)/*.parquet',
    '{@(.|x),data}/*.parquet',
    '@(data/2024|x)/*.parquet',
    '[.]/*.parquet',
    '[..]/*.parquet',
    '[.-.]/*.parquet',
    '[.-]/*.parquet',
    'data/[.-.][.]/*.parquet',
    '@([.-.]|data)/*.parquet',
  ],
  (pattern) =>
    test(`the glob ${JSON.stringify(pattern)} is refused`, () => {
      assertRefused(pattern, /such as "\*\.parquet"/);
    }),
);

// Breaks when a user cannot tell from the error what to write instead.
void test.each(
  [
    String.raw`\./*.parquet`,
    String.raw`data\/*.parquet`,
    String.raw`data\a.parquet`,
    String.raw`a\*b.parquet`,
  ],
  (pattern) =>
    test(`the glob ${pattern} is refused, and the error says to use brackets`, () => {
      assertRefused(
        pattern,
        /has a "\\", which .* put the character after it in brackets, such as "\[\*\]"/,
      );
    }),
);

// Breaks when a user who excludes files with a "!" gets a listing with them and
// no error: the matcher takes a "!" at the start for a character of a name.
void test.each(
  ['!full/**', '!!full/**', '!{full,raw}/**', '{*.parquet,!full/**}'],
  (pattern) =>
    test(`the glob ${pattern} is refused, and the error says to list the folders that are wanted`, () => {
      assertRefused(
        pattern,
        /has a "!" at the start, which excludes nothing, since a glob only includes: list the folders that are wanted/,
      );
    }),
);

// Breaks when the check refuses a "!" that excludes only within its own part, or
// one that is a character of a name.
void test.each(
  [
    ['[!d]*/*.parquet', ['!new/b.parquet']],
    ['!(data)/*.parquet', ['!new/b.parquet']],
    ['{!(data),x}/*.parquet', ['!new/b.parquet']],
    ['?new/*.parquet', ['!new/b.parquet']],
    ['data/!old/*.parquet', ['data/!old/c.parquet']],
    ['a!b.parquet', ['a!b.parquet']],
  ] as const,
  ([pattern, files]) =>
    test(`the glob ${pattern} with a "!" that is no exclusion lists the files that Node lists`, async () => {
      await using folder = await directory({
        '!new/b.parquet': 'x',
        'a!b.parquet': 'x',
        'axb.parquet': 'x',
        'data/!old/c.parquet': 'x',
        'data/d.parquet': 'x',
      });

      assert.deepEqual(await listed(folder.path, pattern), files);
      assert.deepEqual(globSync(pattern, { cwd: folder.path }), files);
    }),
);

test('a character in brackets is that character of a name', async () => {
  await using folder = await directory({
    'a*b.parquet': 'x',
    'axb.parquet': 'x',
  });

  assert.deepEqual(await listed(folder.path, 'a[*]b.parquet'), ['a*b.parquet']);
});

// Breaks when brace-expansion cuts what a glob stands for with no error: it has
// limits of the number, of the characters in all, of the levels and of the steps.
void test.each(
  [
    ['a number past every limit', '{1..1000000}.parquet'],
    ['1,001 globs', '{1..1001}.parquet'],
    ['nested braces for 1,001 globs', '{{0..9}{0..9}{0..9},x}.parquet'],
    ['long names', `part-{00000..40000}-${'x'.repeat(118)}.parquet`],
    ['150 braces', '{a,b}'.repeat(150)],
    [
      '1,000 empty globs before one that is not',
      `{a,${'{,,,,,,,,,}'.repeat(3)},x}{,}`,
    ],
  ] as const,
  ([name, pattern]) =>
    test(`a glob with ${name} is refused, and the error says the bound`, () => {
      assertRefused(
        pattern,
        /stands for more than 1000 globs: use "\*", or a glob for each folder/,
      );
    }),
);

test('a glob of 1,001 characters is refused, and the error says the bound', () => {
  assertRefused(
    'a'.repeat(1001),
    /has more than 1000 characters: use "\*", or a glob for each folder/,
  );
});

// Breaks when a glob that lists nothing passes: the user meant alternatives, or
// brace-expansion gave up on the levels.
void test.each(
  [
    '{2024}/*.parquet',
    '{a,b.parquet',
    '{a{1..2}}.parquet',
    '${a,b}.parquet',
    `${'{'.repeat(480)}{1..9}{a,b}${'}'.repeat(480)}`,
  ],
  (pattern) =>
    test(`the glob ${pattern.slice(0, 20)}, whose brace gives no alternatives, is refused`, () => {
      assertRefused(
        pattern,
        /has a "\{" that gives no alternatives: write "\?"/,
      );
    }),
);

// Breaks when the bounds refuse what brace-expansion gives whole.
void test.each(
  [
    ['1,000 characters', `{a,${'x'.repeat(988)}}.parquet`, ['a.parquet']],
    ['1,000 globs', '{1..1000}.parquet', ['1.parquet', '1000.parquet']],
    [
      'nested braces for 1,000 globs',
      '{{1..10},{11..20}}{00..49}.parquet',
      ['1000.parquet', '2049.parquet'],
    ],
  ] as const,
  ([name, pattern, files]) =>
    test(`a glob with ${name} lists every file`, async () => {
      await using folder = await directory(
        Object.fromEntries(files.map((file) => [file, 'x'])),
      );

      assert.deepEqual(await listed(folder.path, pattern), files);
      assert.deepEqual(
        globSync(pattern, { cwd: folder.path }).toSorted(),
        files,
      );
    }),
);

// Breaks when the limit of characters cuts a glob within the bounds:
// brace-expansion 5.0.12 counts each such `}` as more than 20 of them. Node 26
// lists neither file.
test('a glob with many a "}" that ends no brace lists every file', async () => {
  await using folder = await directory({
    'b1.parquet': 'x',
    'b500.parquet': 'x',
  });

  assert.deepEqual(
    await listed(folder.path, `{a${'}'.repeat(480)},b}{1..500}.parquet`),
    ['b1.parquet', 'b500.parquet'],
  );
});

// Breaks when a class that can be more than a dot is taken for one.
void test.each(
  [
    ['[.a]/x.parquet', 'a/x.parquet'],
    ['[[.]/x.parquet', '[/x.parquet'],
    ['[-]/x.parquet', '-/x.parquet'],
  ] as const,
  ([pattern, file]) =>
    test(`the glob ${pattern} lists the file that Node lists`, async () => {
      await using folder = await directory({
        'a/x.parquet': 'x',
        '[/x.parquet': 'x',
        '-/x.parquet': 'x',
        'x.parquet': 'x',
      });

      assert.deepEqual(await listed(folder.path, pattern), [file]);
      assert.deepEqual(globSync(pattern, { cwd: folder.path }), [file]);
    }),
);

// Breaks when the check refuses a glob that leaves nothing out, or a glob lists
// other files than fs.globSync of Node.
void test.each(
  [
    ['.hidden/*.parquet', 1],
    ['.*/*.parquet', 1],
    ['data/..b.parquet', 1],
    ['data{,/2024}/c.parquet', 2],
    ['{,data/}*.parquet', 4],
    ['data/{,2024/}c.parquet', 2],
    ['{a.parquet,}', 1],
    ['{a,*}.parquet', 2],
    ['{2023,2024}/*.parquet', 2],
    ['{a,data/c}.parquet', 2],
    ['@(2023|2024)/*.parquet', 2],
    ['@(20)@(23|24)/*.parquet', 2],
    ['+(data|x)/*.parquet', 2],
    ['?(data)/*.parquet', 2],
    ['*(data)/*.parquet', 2],
    ['!(data)/*.parquet', 3],
    ['data/@(|..)b.parquet', 1],
    ['data/*([a-z.])', 2],
    ['[!d]*/*.parquet', 3],
    ['data/[.]*.parquet', 1],
    ['a[.]parquet', 1],
    ['**/*.parquet', 8],
  ] as const,
  ([pattern, count]) =>
    test(`the glob ${JSON.stringify(pattern)} lists the files that Node lists`, async () => {
      await using folder = await directory({
        '.hidden/h.parquet': 'x',
        '2023/d.parquet': 'x',
        '2024/e.parquet': 'x',
        'a.parquet': 'x',
        'data/..b.parquet': 'x',
        'data/2024/c.parquet': 'x',
        'data/c.parquet': 'x',
        'data/d.parquet': 'x',
        'x.d/f.parquet': 'x',
        '{a,b}.parquet': 'x',
      });

      const files = await listed(folder.path, pattern);

      assert.deepEqual(
        files,
        globSync(pattern, { cwd: folder.path }).toSorted(),
      );
      assert.equal(files.length, count);
    }),
);

// Breaks when a caller that keys its rows by the root loads them again for
// another spelling of it.
test('the root is one path for each spelling of it', () => {
  const { root } = new ParquetFolder({
    root: '/exports//./daily/',
    globs: ['**'],
  });

  assert.equal(root, '/exports/daily');
});

// Breaks when a root lists another folder than the one that the system opens:
// after a link, `..` goes up from where the link leads.
test('a root with a .. part is refused', () => {
  assert.throws(
    () => new ParquetFolder({ root: '/exports/link/..', globs: ['**'] }),
    TypeError,
  );
});

// Breaks when a path that depends on the folder of the process is taken.
test('a root that is not absolute is refused', () => {
  assert.throws(
    () => new ParquetFolder({ root: 'export', globs: ['**'] }),
    TypeError,
  );
});

// Breaks when a caller cannot tell a file that went away, which a new listing
// heals, from one that is damaged.
test('a file that went away after the listing, and one that is not Parquet, keep their own errors', async () => {
  await using folder = await directory({ 'a.parquet': orders, 'b.csv': 'id' });
  const listing = await new ParquetFolder({
    root: folder.path,
    globs: ['**'],
  }).list();
  await rm(join(folder.path, 'a.parquet'));

  const [gone, text] = listing.files;
  await assert.rejects(async () => gone?.open(), { code: 'ENOENT' });
  await assert.rejects(async () => text?.open(), NotParquetError);
  await assert.rejects(listing.columns(), { code: 'ENOENT' });

  await writeFile(join(folder.path, 'a.parquet'), orders);
  await assert.rejects(listing.columns(), NotParquetError);
});

// Writes a file in root whose path is in Latin-1, and the folders above it.
async function writeLatin1(root: string, path: string): Promise<void> {
  await mkdir(Buffer.from(`${root}/${dirname(path)}`, 'latin1'), {
    recursive: true,
  });
  await writeFile(Buffer.from(`${root}/${path}`, 'latin1'), 'x');
}

function assertRefused(pattern: string, reason: RegExp): void {
  assert.throws(
    () => new ParquetFolder({ root: '/exports', globs: ['a', pattern] }),
    (error) => {
      assert.ok(error instanceof TypeError);
      assert.ok(error.message.includes(JSON.stringify(pattern)));
      assert.match(error.message, reason);
      return true;
    },
  );
}

// Asserts that the listing fails as a folder that cannot be read whole.
async function assertUnavailable(
  listing: Promise<unknown>,
  check: (error: ParquetFolderUnavailableError) => void,
): Promise<void> {
  await assert.rejects(listing, (error) => {
    assert.ok(error instanceof ParquetFolderUnavailableError, String(error));
    check(error);
    return true;
  });
}

// A folder that this process may not read until it is disposed.
async function deniedFolder(
  path: string,
): Promise<AsyncDisposable & { path: string }> {
  await chmod(path, 0o000);
  return { path, [Symbol.asyncDispose]: () => chmod(path, 0o700) };
}
