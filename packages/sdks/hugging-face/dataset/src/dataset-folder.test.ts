import assert from 'node:assert/strict';
import {
  chmod,
  mkdir,
  readFile,
  rm,
  symlink,
  utimes,
  writeFile,
} from 'node:fs/promises';
import { dirname, join } from 'node:path';

import { ChangeWatcher } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';

import type { DatasetDisk } from './dataset-disk.ts';
import {
  DatasetFolder,
  type DatasetListing,
  DatasetUnavailableError,
  HuggingFaceDatasetVersion,
  IncompleteDatasetError,
} from './index.ts';

const first = '5a8a3b632e28582ab85087da984bef822e34e415';
const second = '4bb6404fdc6cacfda99d4ac4205087b89d32030c';

// A folder that `hf download --local-dir` writes, step by step: the listing, and
// then each file with its record.
async function localDir() {
  const folder = await new TemporaryFiles().directory('sdk-hugging-face-');
  const root = join(folder.path, 'searches');
  const hub = join(root, '.cache/huggingface');
  const write = async (path: string, text: string) => {
    await mkdir(dirname(path), { recursive: true });
    await writeFile(path, text);
  };
  const records = join(hub, 'download');
  return {
    root,
    records,
    list: (commit: string, paths: readonly string[]) =>
      write(
        join(hub, 'trees', `${commit}.json`),
        JSON.stringify({
          format_version: 1,
          files: Object.fromEntries(
            paths.map((path) => [path, { size: 1, blob_id: 'a' }]),
          ),
        }),
      ),
    write: (path: string, text: string) => write(join(root, path), text),
    // `hf` writes only this for a file that the new commit did not change.
    record: (path: string, commit: string, seconds: number) =>
      write(
        join(records, `${path}.metadata`),
        `${commit}\n957b2579c6ef2099\n${seconds}\n`,
      ),
    [Symbol.asyncDispose]: () => folder[Symbol.asyncDispose](),
  };
}

type LocalDir = Awaited<ReturnType<typeof localDir>>;

// A folder that changes after the card is read, before the pass lists it again.
class ChangedDuringRead extends DatasetFolder {
  readonly #change: () => Promise<void>;
  #lists = 0;

  constructor(root: string, change: () => Promise<void>) {
    super(root);
    this.#change = change;
  }

  protected override async find(disk: DatasetDisk): Promise<DatasetListing> {
    this.#lists += 1;
    if (this.#lists === 2) await this.#change();
    return super.find(disk);
  }
}

// A folder that changes right after a listing: the first, before the card is read,
// or the second, before the pass looks at the card again.
class ChangedAfterListing extends DatasetFolder {
  readonly #change: () => Promise<void>;
  readonly #after: 1 | 2;
  #lists = 0;

  constructor(root: string, change: () => Promise<void>, after: 1 | 2 = 1) {
    super(root);
    this.#change = change;
    this.#after = after;
  }

  protected override async find(disk: DatasetDisk): Promise<DatasetListing> {
    const listing = await super.find(disk);
    this.#lists += 1;
    if (this.#lists === this.#after) await this.#change();
    return listing;
  }
}

// Breaks when a file of a folder that no `hf` wrote is left out, or when the
// bookkeeping of a tool is taken for data.
test('a folder that a program wrote has every file in it, also through links', async () => {
  await using folder = await new TemporaryFiles().directory(
    'sdk-hugging-face-',
    {
      files: {
        'disk/2024/a.parquet': 'a',
        'searches/README.md': 'the card',
        'searches/.huggingface.yaml': 'configs: []',
        'searches/qrels/search/dev.parquet': 'b',
        'searches/.git/HEAD': 'ref: refs/heads/main',
        'searches/.cache/huggingface/upload/a.parquet.metadata': '1',
      },
    },
  );
  const root = join(folder.path, 'searches');
  await symlink(join(folder.path, 'disk'), join(root, 'archive'));
  await symlink(
    join(folder.path, 'disk/2024/a.parquet'),
    join(root, 'z.parquet'),
  );

  const { listing, readme, standaloneYaml } = await new DatasetFolder(
    root,
  ).read();

  assert.equal(listing.commit, undefined);
  assert.equal(listing.root, root);
  assert.deepEqual(listing.paths, [
    '.huggingface.yaml',
    'README.md',
    'archive/2024/a.parquet',
    'qrels/search/dev.parquet',
    'z.parquet',
  ]);
  assert.deepEqual(listing.missing, []);
  assert.equal(readme, 'the card');
  assert.equal(standaloneYaml, 'configs: []');
  const [linked] = listing.locate(['z.parquet']);
  assert.ok(linked);
  assert.equal(await readFile(linked.location, 'utf8'), 'a');
});

// Breaks when a listing goes round a loop without an end.
test('a link back to the folder that holds it ends the listing', async () => {
  await using folder = await new TemporaryFiles().directory(
    'sdk-hugging-face-',
    { files: { 'data/a.parquet': 'a' } },
  );
  await symlink('..', join(folder.path, 'data/loop'));

  const { paths } = await new DatasetFolder(folder.path).list();

  assert.deepEqual(paths, ['data/a.parquet']);
});

// Breaks when a disk that is away gives a shorter listing, or when the error tells
// to download into the folder: the files of the program are then in no commit.
void test.each<[string, string, (root: string) => Promise<void>]>(
  [
    ['is not there', '/searches', (root) => rm(root, { recursive: true })],
    [
      'has a link to nothing',
      '"archive"',
      (root) => symlink('/no/such/disk', join(root, 'archive')),
    ],
  ],
  ([name, away, change]) =>
    test(`a folder that ${name} is unavailable`, async () => {
      await using folder = await new TemporaryFiles().directory(
        'sdk-hugging-face-',
        { files: { 'searches/a.parquet': 'a' } },
      );
      const root = join(folder.path, 'searches');
      await change(root);

      await assert.rejects(new DatasetFolder(root).list(), (error) => {
        assert.ok(error instanceof DatasetUnavailableError);
        assert.ok(error.message.includes(away), error.message);
        assert.match(error.message, /Bring the folder or its disk back/);
        assert.doesNotMatch(error.message, /hf download/);
        return true;
      });
    }),
);

// Breaks when a refused folder is taken for one with no files, or when the error
// tells to download what is there.
test(
  'a folder with a part that the system refuses is unavailable',
  { skip: process.getuid?.() === 0 && 'root reads every folder' },
  async () => {
    await using folder = await new TemporaryFiles().directory(
      'sdk-hugging-face-',
      { files: { 'data/a.parquet': 'a' } },
    );
    const refused = join(folder.path, 'data');
    await chmod(refused, 0);
    try {
      await assert.rejects(new DatasetFolder(folder.path).list(), (error) => {
        assert.ok(error instanceof DatasetUnavailableError);
        assert.match(error.message, /EACCES/);
        assert.match(error.message, /Let this process read it/);
        assert.doesNotMatch(error.message, /hf download/);
        return true;
      });
    } finally {
      await chmod(refused, 0o700);
    }
  },
);

// Breaks when the rows of a file that a new commit dropped are kept: `hf` leaves
// the file in the folder.
test('a file that the newest commit dropped is no part of the dataset', async () => {
  await using local = await localDir();
  await local.list(first, ['old.parquet', 'same.parquet']);
  for (const path of ['old.parquet', 'same.parquet']) {
    await local.write(path, path);
    await local.record(path, first, 1_798_145_523.32);
  }
  await local.list(second, ['README.md', 'same.parquet']);
  await local.write('README.md', 'the card');
  await local.record('README.md', second, 1_798_145_525.8);
  await local.record('same.parquet', second, 1_798_145_525.6);

  const { listing, readme } = await new DatasetFolder(local.root).read();

  assert.equal(listing.commit, second);
  assert.deepEqual(listing.paths, ['README.md', 'same.parquet']);
  assert.deepEqual(listing.missing, []);
  assert.equal(readme, 'the card');
});

// Breaks when the commit is the last one by name or the first one that was
// downloaded: a download can go back to an older commit.
test('the commit is the one of the newest record', async () => {
  await using local = await localDir();
  await local.list(first, ['a.parquet']);
  await local.list(second, ['a.parquet', 'b.parquet']);
  await local.write('a.parquet', 'a');
  await local.write('b.parquet', 'b');
  await local.record('b.parquet', second, 1_798_145_523);
  await local.record('a.parquet', first, 1_798_145_525);

  const { commit, paths, missing } = await new DatasetFolder(local.root).list();

  assert.equal(commit, first);
  assert.deepEqual(paths, ['a.parquet']);
  assert.deepEqual(missing, []);
});

// Breaks when the bytes of an older commit are taken for those of the new one
// while a download runs.
void test.each<[string, (local: LocalDir) => Promise<void>]>(
  [
    [
      'has the record of the commit before',
      async (local) => {
        await local.write('b.parquet', 'old');
        await local.record('b.parquet', first, 1_798_145_523);
      },
    ],
    ['has no record', (local) => local.write('b.parquet', 'b')],
    [
      'has a record that is being written',
      async (local) => {
        await local.write('b.parquet', 'b');
        await local.record('b.parquet', second, 0);
        await writeFile(join(local.records, 'b.parquet.metadata'), '');
      },
    ],
    [
      'has a record and no bytes',
      (local) => local.record('b.parquet', second, 1_798_145_525),
    ],
  ],
  ([name, arrange]) =>
    test(`a file of a --local-dir that ${name} is missing`, async () => {
      await using local = await localDir();
      await local.list(second, ['a.parquet', 'b.parquet']);
      await local.write('a.parquet', 'a');
      await local.record('a.parquet', second, 1_798_145_526);
      await arrange(local);

      const listing = await new DatasetFolder(local.root).list();

      assert.deepEqual(listing.missing, ['b.parquet']);
      assert.throws(
        () => listing.locate(['a.parquet', 'b.parquet']),
        (error) => {
          assert.ok(error instanceof IncompleteDatasetError);
          assert.deepEqual(error.files, ['b.parquet']);
          return true;
        },
      );
    }),
);

// Breaks when the error does not say which commit the folder is taken for. `hf`
// writes no record when each file has one of the commit that it is asked for, so a
// download of the commit before does not end the error.
void test.each<
  [
    string,
    typeof DatasetUnavailableError | typeof IncompleteDatasetError,
    (local: LocalDir) => Promise<void>,
  ]
>(
  [
    [
      'whose other files are of the commit before',
      IncompleteDatasetError,
      (local) => local.list(second, ['README.md', 'new.parquet']),
    ],
    ['whose commit has no listing', DatasetUnavailableError, async () => {}],
  ],
  ([name, type, arrange]) =>
    test(`the error for a newest record ${name} has its commit and the way back`, async () => {
      await using local = await localDir();
      await local.list(first, ['README.md']);
      await local.write('README.md', 'the card');
      await local.record('README.md', first, 1_798_145_523);
      await local.write('new.parquet', 'new');
      await local.record('new.parquet', second, 1_798_145_525);
      await arrange(local);

      await assert.rejects(new DatasetFolder(local.root).read(), (error) => {
        assert.ok(error instanceof type);
        for (const part of [
          `--repo-type dataset --local-dir '${local.root}' --revision ${second}\``,
          `The newest record in ${JSON.stringify(local.records)} is of the commit ${second}`,
          `put it in place of COMMIT: run the command with \`--revision COMMIT --force-download\` instead, or delete the records of ${second}`,
        ])
          assert.ok(error.message.includes(part), error.message);
        return true;
      });
    }),
);

// Breaks when a command cannot be pasted into a shell, which reads `<` and `>` as
// redirections, or when the error does not say what to fill in: `hf` writes the
// name of the dataset nowhere in the folder.
void test.each<[string, (local: LocalDir) => Promise<void>]>(
  [
    [
      'a file of the newest record is gone',
      async (local) => {
        await local.list(first, ['a.parquet', 'b.parquet']);
        await local.write('a.parquet', 'a');
        await local.record('a.parquet', first, 1_798_145_523);
      },
    ],
    [
      'the commit of the newest record has no listing',
      (local) => local.record('a.parquet', first, 1_798_145_523),
    ],
    [
      'a record is a link to itself',
      async (local) => {
        await mkdir(local.records, { recursive: true });
        const record = join(local.records, 'a.parquet.metadata');
        await symlink(record, record);
      },
    ],
    [
      'a download has only started',
      (local) => local.list(first, ['a.parquet']),
    ],
    [
      'two downloads have only started',
      async (local) => {
        await local.list(first, ['a.parquet']);
        await local.list(second, ['a.parquet']);
      },
    ],
    [
      'the listings of two started downloads are broken',
      async (local) => {
        for (const commit of [first, second]) {
          await local.list(commit, ['a.parquet']);
          await writeFile(
            join(local.root, '.cache/huggingface/trees', `${commit}.json`),
            '{',
          );
        }
      },
    ],
    [
      'there is no listing and no record',
      async (local) => {
        await mkdir(local.records, { recursive: true });
      },
    ],
  ],
  ([name, arrange]) =>
    test(`the error of a --local-dir says what to fill in, and its commands have no redirection, when ${name}`, async () => {
      await using local = await localDir();
      await arrange(local);
      const dataset = new DatasetFolder(local.root);

      await assert.rejects(
        async () => (await dataset.list()).locate(['a.parquet', 'b.parquet']),
        ({ message }: Error) => {
          const [before, ...commands] = message.split('`hf download ');
          assert.match(
            before ?? '',
            /put the name of the dataset in place of OWNER\/NAME/,
          );
          assert.notEqual(commands.length, 0);
          for (const command of commands)
            assert.match(command, /^OWNER\/NAME --repo-type dataset /);
          for (const [code] of message.matchAll(/`[^`]+`/g))
            assert.doesNotMatch(code, /[<>]/);
          return true;
        },
      );
    }),
);

// Breaks when a pass gives the paths of one commit with the card of another.
void test.each<[string, (local: LocalDir) => Promise<void>]>(
  [
    [
      'is replaced, with no record of it yet,',
      (local) => local.write('README.md', 'the card of the new commit'),
    ],
    [
      'gets the record of a new commit',
      (local) => local.record('README.md', second, 1_798_145_525),
    ],
  ],
  ([name, change]) =>
    test(`a README.md that ${name} during a read is an error that names it`, async () => {
      await using local = await localDir();
      await local.list(first, ['README.md']);
      await local.list(second, ['README.md', 'a.parquet']);
      await local.write('README.md', 'the card');
      await local.record('README.md', first, 1_798_145_523);
      const dataset = new ChangedDuringRead(local.root, () => change(local));

      await assert.rejects(dataset.read(), (error) => {
        assert.ok(error instanceof IncompleteDatasetError);
        assert.deepEqual(error.files, ['README.md']);
        assert.ok(
          error.message.includes(`--local-dir '${local.root}'`),
          error.message,
        );
        return true;
      });
    }),
);

// Breaks when a card that a program is writing again is taken for no card, which
// gives other configs, or for a folder that is away, which nobody waits for, or
// when the error tells to download into the folder of the program.
void test.each<[string, typeof ChangedAfterListing | typeof ChangedDuringRead]>(
  [
    ['before the card is read', ChangedAfterListing],
    ['after the card is read', ChangedDuringRead],
  ],
  ([name, Folder]) =>
    test(`a README.md that a program deletes ${name} is an error that names it`, async () => {
      await using folder = await new TemporaryFiles().directory(
        'sdk-hugging-face-',
        { files: { 'README.md': 'the card', 'a.parquet': 'a' } },
      );
      const dataset = new Folder(folder.path, () =>
        rm(join(folder.path, 'README.md')),
      );

      await assert.rejects(dataset.read(), (error) => {
        assert.ok(error instanceof IncompleteDatasetError);
        assert.deepEqual(error.files, ['README.md']);
        assert.ok(
          error.message.includes(`${JSON.stringify(folder.path)} changed`),
          error.message,
        );
        assert.match(error.message, /"README\.md"/);
        assert.match(
          error.message,
          /Wait for the program that writes it to end, or bring back a file that is gone/,
        );
        assert.doesNotMatch(error.message, /hf download/);
        return true;
      });
    }),
);

// Breaks when an error after the listing forgets that `hf` brought the folder.
void test.each<[string, 1 | 2]>(
  [
    ['first', 1],
    ['second', 2],
  ],
  ([name, after]) =>
    test(`a README.md of a --local-dir that becomes a link to itself after the ${name} listing is unavailable, and the error has the command`, async () => {
      await using local = await localDir();
      await local.list(first, ['README.md']);
      await local.write('README.md', 'the card');
      await local.record('README.md', first, 1_798_145_523);
      const readme = join(local.root, 'README.md');
      const dataset = new ChangedAfterListing(
        local.root,
        async () => {
          await rm(readme);
          await symlink(readme, readme);
        },
        after,
      );

      await assert.rejects(dataset.read(), (error) => {
        assert.ok(error instanceof DatasetUnavailableError);
        assert.match(error.message, /hf download/);
        assert.ok(
          error.message.includes(`--local-dir '${local.root}'`),
          error.message,
        );
        return true;
      });
    }),
);

// Breaks when a card that is gone is taken for no card. The commit still lists it,
// so it is missing both before and after the read, and looks unchanged.
test('a README.md of a --local-dir that is deleted before the card is read is an error that names it', async () => {
  await using local = await localDir();
  await local.list(first, ['README.md']);
  await local.write('README.md', 'the card');
  await local.record('README.md', first, 1_798_145_523);
  const dataset = new ChangedAfterListing(local.root, () =>
    rm(join(local.root, 'README.md')),
  );

  await assert.rejects(dataset.read(), (error) => {
    assert.ok(error instanceof IncompleteDatasetError);
    assert.deepEqual(error.files, ['README.md']);
    return true;
  });
});

// Breaks when the card of the commit before is read as the card of the new one.
test('a README.md of a --local-dir that is still of the commit before is an error that names it', async () => {
  await using local = await localDir();
  await local.list(second, ['README.md', 'a.parquet']);
  await local.write('README.md', 'the card of the commit before');
  await local.record('README.md', first, 1_798_145_523);
  await local.write('a.parquet', 'a');
  await local.record('a.parquet', second, 1_798_145_525);

  await assert.rejects(new DatasetFolder(local.root).read(), (error) => {
    assert.ok(error instanceof IncompleteDatasetError);
    assert.deepEqual(error.files, ['README.md']);
    return true;
  });
});

// Breaks when the pass gives the configs of a folder with no card, while a program
// writes the card.
test('a README.md that a program creates during a read is an error that names it', async () => {
  await using folder = await new TemporaryFiles().directory(
    'sdk-hugging-face-',
    { files: { 'a.parquet': 'a' } },
  );
  const dataset = new ChangedDuringRead(folder.path, () =>
    writeFile(join(folder.path, 'README.md'), 'the card'),
  );

  await assert.rejects(dataset.read(), (error) => {
    assert.ok(error instanceof IncompleteDatasetError);
    assert.deepEqual(error.files, ['README.md']);
    return true;
  });
});

// Breaks when a folder that is away is taken for one that a program writes: both
// have no card any more.
test('a folder that goes away before the card is read is unavailable', async () => {
  await using folder = await new TemporaryFiles().directory(
    'sdk-hugging-face-',
    { files: { 'searches/README.md': 'the card' } },
  );
  const root = join(folder.path, 'searches');
  const dataset = new ChangedAfterListing(root, () =>
    rm(root, { recursive: true }),
  );

  await assert.rejects(dataset.read(), DatasetUnavailableError);
});

// Breaks when a download that has only started is a dataset that is away, which
// nobody waits for, or a folder that is its own truth: `hf` writes the listing
// before the first record.
test('a --local-dir with a listing and no record has every file missing', async () => {
  await using local = await localDir();
  await local.write('a.parquet', 'a');
  await local.list(first, ['README.md', 'a.parquet']);
  const dataset = new DatasetFolder(local.root);

  const listing = await dataset.list();

  assert.equal(listing.commit, first);
  assert.deepEqual(listing.missing, ['README.md', 'a.parquet']);
  assert.throws(
    () => listing.locate(listing.paths),
    (error) => {
      assert.ok(error instanceof IncompleteDatasetError);
      assert.deepEqual(error.files, ['README.md', 'a.parquet']);
      assert.ok(
        error.message.includes(
          `--local-dir '${local.root}' --revision ${first}\``,
        ),
        error.message,
      );
      assert.doesNotMatch(error.message, /newest record/);
      return true;
    },
  );
  await assert.rejects(dataset.read(), IncompleteDatasetError);
});

// Breaks when the files of a download that was given up are the ones to wait for.
void test.each<[string, string, string]>(
  [
    ['last', first, second],
    ['first', second, first],
  ],
  ([place, newest, givenUp]) =>
    test(`a --local-dir with two listings and no record is of the listing that was written last, the ${place} by name`, async () => {
      await using local = await localDir();
      await local.list(newest, ['a.parquet']);
      await local.list(givenUp, ['b.parquet']);
      const listing = (commit: string) =>
        join(local.root, '.cache/huggingface/trees', `${commit}.json`);
      await utimes(listing(givenUp), 1, 1);
      await writeFile(listing('of-no-commit'), '{}');

      const { commit, missing } = await new DatasetFolder(local.root).list();

      assert.equal(commit, newest);
      assert.deepEqual(missing, ['a.parquet']);
    }),
);

// Breaks when the error tells one commit as the one to wait for: `hf` does not
// write a listing again, so the newest one can be of a download that was given up.
test('the error for a --local-dir with two listings and no record has both commits and a command for each', async () => {
  await using local = await localDir();
  await local.list(first, ['a.parquet']);
  await local.list(second, ['b.parquet']);
  await utimes(
    join(local.root, '.cache/huggingface/trees', `${first}.json`),
    1,
    1,
  );
  const listing = await new DatasetFolder(local.root).list();
  const command = (commit: string) =>
    `\`hf download OWNER/NAME --repo-type dataset --local-dir '${local.root}' --revision ${commit}\``;

  assert.throws(
    () => listing.locate(listing.paths),
    (error) => {
      assert.ok(error instanceof IncompleteDatasetError);
      assert.deepEqual(error.files, ['b.parquet']);
      for (const part of [
        `the listings of the commits ${second}, ${first}, and no record that a file of any of them is there yet`,
        `Not downloaded yet of ${second}, whose listing is the newest: "b.parquet"`,
        `${command(second)} or ${command(first)}`,
      ])
        assert.ok(error.message.includes(part), error.message);
      return true;
    },
  );
});

// Breaks when the error of a broken listing tells one commit as the one to download.
test('the error for a broken newest listing beside another one and no record has a command for each commit', async () => {
  await using local = await localDir();
  await local.list(first, ['a.parquet']);
  await local.list(second, ['b.parquet']);
  const listing = (commit: string) =>
    join(local.root, '.cache/huggingface/trees', `${commit}.json`);
  await writeFile(listing(second), '{');
  await utimes(listing(first), 1, 1);

  await assert.rejects(new DatasetFolder(local.root).list(), (error) => {
    assert.ok(error instanceof DatasetUnavailableError);
    for (const commit of [first, second])
      assert.ok(
        error.message.includes(
          `--local-dir '${local.root}' --revision ${commit}\``,
        ),
        error.message,
      );
    return true;
  });
});

// Breaks when a folder that `hf` downloads into is taken for its own truth, since
// it can be half full, or when the error does not say what is not there.
test('a --local-dir with a record and no listing, as after the download of one file, is unavailable', async () => {
  await using local = await localDir();
  await local.write('a.parquet', 'a');
  await local.record('a.parquet', first, 1_798_145_523);

  await assert.rejects(new DatasetFolder(local.root).list(), (error) => {
    assert.ok(error instanceof DatasetUnavailableError);
    for (const part of [
      `nothing says which files the commit ${first} has`,
      'not for one file by its name',
      `Download it with \`hf download OWNER/NAME --repo-type dataset --local-dir '${local.root}' --revision ${first}\``,
    ])
      assert.ok(error.message.includes(part), error.message);
    assert.doesNotMatch(error.message, /ENOENT/);
    return true;
  });
});

// Breaks when the folder is taken for its own truth, or when the error only tells
// to download: a program can have written the dataset.
test('a folder of `hf` with no listing and no record is unavailable, and the error names it', async () => {
  await using local = await localDir();
  await local.write('a.parquet', 'a');
  await mkdir(local.records, { recursive: true });

  await assert.rejects(new DatasetFolder(local.root).list(), (error) => {
    assert.ok(error instanceof DatasetUnavailableError);
    const hub = join(local.root, '.cache/huggingface');
    assert.ok(
      error.message.includes(`${JSON.stringify(hub)} has no listing`),
      error.message,
    );
    assert.match(error.message, /Delete that folder/);
    return true;
  });
});

// Breaks when a snapshot is read as a folder that is its own truth, which deletes
// rows while a download fills it.
test('a snapshot of a cache is a TypeError that names CachedDataset', () => {
  const snapshot = `/hub/datasets--owner--searches/snapshots/${first}`;
  const refused = { name: 'TypeError', message: /CachedDataset/ };

  assert.throws(() => new DatasetFolder(snapshot), refused);
  assert.throws(() => new DatasetFolder(join(snapshot, 'data')), refused);
});

// Breaks when a link that its user corrects is told as a mistake in the code, or
// fails the watch.
test('a link to a snapshot of a cache is unavailable, and the error names CachedDataset', async () => {
  await using folder = await new TemporaryFiles().directory(
    'sdk-hugging-face-',
    { files: { [`hub/repo/snapshots/${first}/a.parquet`]: 'a' } },
  );
  const link = join(folder.path, 'searches');
  await symlink(join(folder.path, 'hub/repo/snapshots', first), link);
  const dataset = new DatasetFolder(link);
  const version = new HuggingFaceDatasetVersion(dataset);
  const stop = new AbortController();
  const checks = new ChangeWatcher([version], {
    interval: 1,
    timeout: 60_000,
    clock: globalThis,
  }).watch(stop.signal);
  try {
    const { value } = await checks.next();

    assert.deepEqual(value?.get(version), { state: 'changed' });
    await assert.rejects(dataset.list(), (error) => {
      assert.ok(error instanceof DatasetUnavailableError);
      assert.match(error.message, /new CachedDataset\(/);
      assert.ok(error.message.includes(JSON.stringify(link)), error.message);
      assert.doesNotMatch(error.message, /hf download/);
      return true;
    });
  } finally {
    stop.abort();
    await checks.return();
  }
});

void test.each<[string]>([['searches'], ['/data/../searches']], ([root]) =>
  test(`the root ${root} is a TypeError`, () => {
    assert.throws(() => new DatasetFolder(root), TypeError);
  }),
);

// Breaks when the end of a download starts no pass, since its last step can be the
// record of a file that did not change, or when new bytes at an old path start none.
void test.each<
  [
    string,
    (local: LocalDir) => Promise<void>,
    (local: LocalDir) => Promise<void>,
  ]
>(
  [
    [
      'a --local-dir changes when only a record is written',
      async (local) => {
        await local.list(second, ['a.parquet', 'b.parquet']);
        for (const path of ['a.parquet', 'b.parquet'])
          await local.write(path, path);
        await local.record('a.parquet', second, 1_798_145_525);
        await local.record('b.parquet', first, 1_798_145_523);
      },
      (local) => local.record('b.parquet', second, 1_798_145_526),
    ],
    [
      'a folder that a program wrote changes when a file is rewritten in place',
      (local) => local.write('a.parquet', 'the rows'),
      (local) => local.write('a.parquet', 'the new rows'),
    ],
  ],
  ([name, arrange, change]) =>
    test(`the version of ${name}`, async () => {
      await using local = await localDir();
      await arrange(local);
      const version = new HuggingFaceDatasetVersion(
        new DatasetFolder(local.root),
      );
      const stop = new AbortController();
      const checks = new ChangeWatcher([version], {
        interval: 1,
        timeout: 60_000,
        clock: globalThis,
      }).watch(stop.signal);
      const state = async () =>
        (await checks.next()).value?.get(version)?.state;
      try {
        const before = [await state(), await state()];
        await change(local);

        const after = [await state(), await state()];

        assert.deepEqual(before, ['changed', 'unchanged']);
        assert.deepEqual(after, ['changed', 'unchanged']);
      } finally {
        stop.abort();
        await checks.return();
      }
    }),
);
