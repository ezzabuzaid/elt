import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { hash } from 'node:crypto';
import {
  chmod,
  mkdir,
  readFile,
  realpath,
  rename,
  rm,
  symlink,
  writeFile,
} from 'node:fs/promises';
import { dirname, join, relative } from 'node:path';

import { ChangeWatcher } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';

import {
  CachedDataset,
  ConfigSelection,
  type DatasetListing,
  DatasetUnavailableError,
  HuggingFaceDatasetVersion,
  IncompleteDatasetError,
  RefusedDatasetError,
} from './index.ts';

const first = '5a8a3b632e28582ab85087da984bef822e34e415';
const second = '4bb6404fdc6cacfda99d4ac4205087b89d32030c';
const repository = 'owner/searches';

// A hub cache on the disk, written step by step in the layout and the order of
// `hf download`: the listing, then the ref, then each file.
async function hubCache() {
  const folder = await new TemporaryFiles().directory('sdk-hugging-face-');
  const cache = join(folder.path, 'hub');
  const repo = join(cache, 'datasets--owner--searches');
  const write = async (path: string, text: string) => {
    await mkdir(dirname(path), { recursive: true });
    await writeFile(path, text);
  };
  const link = async (path: string, target: string) => {
    await mkdir(dirname(path), { recursive: true });
    await rm(path, { force: true });
    await symlink(relative(dirname(path), target), path);
  };
  return {
    cache,
    repo,
    snapshot: (commit: string) => join(repo, 'snapshots', commit),
    dataset: (revision: string) =>
      new CachedDataset({ cache, repository, revision }),
    list: (commit: string, paths: readonly string[]) =>
      write(
        join(repo, 'trees', `${commit}.json`),
        JSON.stringify({
          format_version: 1,
          files: Object.fromEntries(
            paths.map((path) => [path, { size: 1, blob_id: 'a' }]),
          ),
        }),
      ),
    point: (ref: string, commit: string) =>
      write(join(repo, 'refs', ref), commit),
    // Two links to the bytes, as for a file in LFS.
    bring: async (commit: string, path: string, text: string) => {
      const id = hash('sha256', text);
      const shared = join(cache, 'blobs', id.slice(0, 2), id);
      const blob = join(repo, 'blobs', id);
      await write(shared, text);
      await link(blob, shared);
      await link(join(repo, 'snapshots', commit, path), blob);
    },
    [Symbol.asyncDispose]: () => folder[Symbol.asyncDispose](),
  };
}

type HubCache = Awaited<ReturnType<typeof hubCache>>;

// Breaks when the paths or the places of the files are not those of the commit,
// or when the card is not read through its links.
test('a revision has its commit, its files and the text of its card', async () => {
  await using hub = await hubCache();
  const files = {
    'README.md': '---\nconfigs: []\n---\n',
    '.huggingface.yaml': 'configs: []\n',
    'data/train.parquet': 'the rows',
  };
  await hub.list(first, Object.keys(files));
  await hub.point('main', first);
  for (const [path, text] of Object.entries(files))
    await hub.bring(first, path, text);

  const { listing, readme, standaloneYaml } = await hub.dataset('main').read();

  assert.equal(listing.commit, first);
  assert.equal(listing.root, hub.snapshot(first));
  assert.deepEqual(listing.paths, [
    '.huggingface.yaml',
    'README.md',
    'data/train.parquet',
  ]);
  assert.deepEqual(listing.missing, []);
  assert.equal(readme, files['README.md']);
  assert.equal(standaloneYaml, files['.huggingface.yaml']);
  const [train] = listing.locate(['data/train.parquet']);
  assert.ok(train);
  assert.equal(await readFile(train.location, 'utf8'), 'the rows');
});

// Breaks when a caller that asks for a branch is told of a commit, or has to wait
// for a read.
void test.each<[string]>(
  [['main'], ['refs/convert/parquet'], [first]],
  ([asked]) =>
    test(`a dataset has the revision ${asked} as the caller asked for it`, () => {
      const dataset = new CachedDataset({
        cache: '/never/hub',
        repository,
        revision: asked,
      });

      assert.equal(dataset.revision, asked);
    }),
);

// Breaks when a file that is not there hides that the config can never be read: a
// caller then waits for a download that does not help.
test('a config with a CSV file that is not downloaded yet is refused, and not incomplete', async () => {
  await using hub = await hubCache();
  await hub.list(first, ['test.csv', 'train.csv']);
  await hub.bring(first, 'train.csv', 'id');
  const revision = await hub.dataset(first).read();

  assert.throws(
    () => revision.select(),
    (error) => {
      assert.ok(error instanceof RefusedDatasetError);
      assert.deepEqual(error.problem, {
        kind: 'not-parquet',
        config: 'default',
        files: ['train.csv', 'test.csv'],
      });
      return true;
    },
  );
});

// Breaks when the error does not say which of two datasets with a config `default`
// somebody has to correct, or names the commit and not the branch that was asked for.
test('the refusal of a cached dataset names its repository and the revision that the caller asked for', async () => {
  await using hub = await hubCache();
  await hub.list(first, ['notes.md']);
  await hub.point('main', first);
  const revision = await hub.dataset('main').read();

  assert.throws(
    () => revision.select(),
    (error) => {
      assert.ok(error instanceof RefusedDatasetError);
      assert.deepEqual(error.dataset, {
        kind: 'cached',
        repository,
        revision: 'main',
      });
      assert.match(
        error.message,
        /"owner\/searches" at the revision "main" is refused/,
      );
      return true;
    },
  );
});

// Breaks when a dataset with no card gives an empty card, or an error.
test('a dataset with no card has no text for it', async () => {
  await using hub = await hubCache();
  await hub.list(first, ['a.parquet']);
  await hub.bring(first, 'a.parquet', 'a');

  const { readme, standaloneYaml } = await hub.dataset(first).read();

  assert.equal(readme, undefined);
  assert.equal(standaloneYaml, undefined);
});

// Breaks when the commit of a branch is kept from one pass to the next, or when
// a ref with a folder in its name is not found.
void test.each<[string]>(
  [['main'], ['v1.0'], ['refs/convert/parquet']],
  ([ref]) =>
    test(`each pass resolves the ref ${ref} again`, async () => {
      await using hub = await hubCache();
      await hub.list(first, ['a.parquet']);
      await hub.bring(first, 'a.parquet', 'a');
      await hub.list(second, ['b.parquet']);
      await hub.bring(second, 'b.parquet', 'b');
      const dataset = hub.dataset(ref);

      await hub.point(ref, first);
      const before = await dataset.list();
      await hub.point(ref, second);
      const after = await dataset.list();

      assert.deepEqual([before.commit, before.paths], [first, ['a.parquet']]);
      assert.deepEqual([after.commit, after.paths], [second, ['b.parquet']]);
    }),
);

// Breaks when a pinned commit needs a ref, which `hf` does not write for one, or
// moves with a branch.
test('a commit stays when a branch moves', async () => {
  await using hub = await hubCache();
  await hub.list(first, ['a.parquet']);
  await hub.bring(first, 'a.parquet', 'a');
  const dataset = hub.dataset(first);
  const before = await dataset.list();
  await hub.list(second, ['b.parquet']);
  await hub.bring(second, 'b.parquet', 'b');
  await hub.point('main', second);

  const after = await dataset.list();

  assert.equal(before.commit, first);
  assert.deepEqual(after, before);
});

// Breaks when a caller that deletes the rows of a file that is not listed does it
// during a download: the ref points to a snapshot that is half full.
test('a file that is not downloaded yet is listed, and is an error to locate', async () => {
  await using hub = await hubCache();
  await hub.list(first, ['a.parquet', 'b.parquet', 'c.parquet']);
  await hub.point('main', first);
  await hub.bring(first, 'b.parquet', 'b');

  const listing = await hub.dataset('main').list();

  assert.deepEqual(listing.paths, ['a.parquet', 'b.parquet', 'c.parquet']);
  assert.deepEqual(listing.missing, ['a.parquet', 'c.parquet']);
  assert.deepEqual(
    listing.locate(['b.parquet']).map(({ path }) => path),
    ['b.parquet'],
  );
  assert.throws(
    () => listing.locate(listing.paths),
    (error) => {
      assert.ok(error instanceof IncompleteDatasetError);
      assert.deepEqual(error.files, ['a.parquet', 'c.parquet']);
      assert.match(error.message, /"a\.parquet", "c\.parquet"/);
      assert.match(error.message, /hf download owner\/searches/);
      return true;
    },
  );
});

// Breaks when a download that has only started is taken for a dataset that is
// away: `hf` writes the listing and the ref before it makes the snapshot folder.
test('a listing with no snapshot folder yet has every file missing', async () => {
  await using hub = await hubCache();
  await hub.list(first, ['README.md', 'a.parquet']);
  await hub.point('main', first);
  const dataset = hub.dataset('main');

  const listing = await dataset.list();

  assert.deepEqual(listing.missing, ['README.md', 'a.parquet']);
  assert.throws(() => listing.locate(['a.parquet']), IncompleteDatasetError);
  await assert.rejects(dataset.read(), IncompleteDatasetError);
});

// Breaks when a card that is on its way is taken for no card, which gives other
// configs.
void test.each<[string]>([['README.md'], ['.huggingface.yaml']], ([card]) =>
  test(`a ${card} that is not downloaded yet is an error and not a dataset without one`, async () => {
    await using hub = await hubCache();
    await hub.list(first, [card, 'a.parquet']);
    await hub.bring(first, 'a.parquet', 'a');

    await assert.rejects(hub.dataset(first).read(), (error) => {
      assert.ok(error instanceof IncompleteDatasetError);
      assert.deepEqual(error.files, [card]);
      return true;
    });
  }),
);

// Breaks when the files of a config that is still on its way stop one that is
// whole, or when a split loses the files that are not there yet.
test('a half download stops only a selection of the config that it has not brought', async () => {
  await using hub = await hubCache();
  const card = [
    '---',
    'configs:',
    '  - config_name: corpus',
    '    data_files: corpus.parquet',
    '  - config_name: queries',
    '    data_files:',
    '      - split: dev',
    '        path: queries-*.parquet',
    '      - split: test',
    '        path: queries-1.parquet',
    '---',
    '',
  ].join('\n');
  await hub.list(first, [
    'README.md',
    'corpus.parquet',
    'queries-0.parquet',
    'queries-1.parquet',
  ]);
  await hub.point('main', first);
  await hub.bring(first, 'README.md', card);
  await hub.bring(first, 'corpus.parquet', 'the texts');
  await hub.bring(first, 'queries-0.parquet', 'some searches');

  const revision = await hub.dataset('main').read();

  assert.deepEqual(revision.select(new ConfigSelection(['corpus'])), [
    {
      kind: 'resolved',
      name: 'corpus',
      files: [{ path: 'corpus.parquet', partition: { split: 'train' } }],
    },
  ]);
  assert.throws(
    () => revision.select(),
    (error) => {
      assert.ok(error instanceof IncompleteDatasetError);
      assert.deepEqual(error.files, ['queries-1.parquet']);
      return true;
    },
  );
});

// Breaks when a commit whose author deleted a shard is taken for a folder that
// lost one: the listing of the commit says every file that it has.
test('a commit is not refused for the numbers of its shards', async () => {
  await using hub = await hubCache();
  await hub.list(first, ['data/train-00000-of-00003.parquet']);
  await hub.bring(first, 'data/train-00000-of-00003.parquet', 'the rows');

  const [config] = (await hub.dataset(first).read()).select();

  assert.deepEqual(config?.files, [
    {
      path: 'data/train-00000-of-00003.parquet',
      partition: { split: 'train' },
    },
  ]);
});

// Breaks when a link whose bytes were pruned counts as a file.
test('a file whose bytes are gone is missing', async () => {
  await using hub = await hubCache();
  await hub.list(first, ['a.parquet']);
  await hub.bring(first, 'a.parquet', 'a');
  await rm(join(hub.cache, 'blobs'), { recursive: true });

  const { missing } = await hub.dataset(first).list();

  assert.deepEqual(missing, ['a.parquet']);
});

// Breaks when an unchanged file of a new commit is another file, so that its rows
// are read again, or when a dropped file is still listed.
test('a new commit keeps the bytes of an unchanged file and drops a deleted one', async () => {
  await using hub = await hubCache();
  await hub.list(first, ['same.parquet', 'gone.parquet']);
  await hub.bring(first, 'same.parquet', 'same');
  await hub.bring(first, 'gone.parquet', 'gone');
  await hub.list(second, ['same.parquet']);
  await hub.bring(second, 'same.parquet', 'same');
  const bytes = async (listing: DatasetListing) => {
    const [file] = listing.locate(['same.parquet']);
    assert.ok(file);
    return realpath(file.location);
  };

  const before = await hub.dataset(first).list();
  const after = await hub.dataset(second).list();

  assert.deepEqual(after.paths, ['same.parquet']);
  assert.equal(await bytes(after), await bytes(before));
});

// Breaks when a cache that says nothing of its files gives a listing: a caller
// would take its files for deleted ones.
void test.each<[string, (hub: HubCache) => Promise<void>]>(
  [
    ['the cache', ({ cache }) => rm(cache, { recursive: true })],
    ['the repository', ({ repo }) => rm(repo, { recursive: true })],
    ['the ref', ({ repo }) => rm(join(repo, 'refs/main'))],
    ['a commit in the ref', ({ point }) => point('main', '')],
    ['the listing', ({ repo }) => rm(join(repo, 'trees'), { recursive: true })],
    [
      'a whole listing',
      ({ repo }) => writeFile(join(repo, `trees/${first}.json`), '{"files":'),
    ],
    [
      'a listing of a format that it knows',
      ({ repo }) =>
        writeFile(
          join(repo, `trees/${first}.json`),
          JSON.stringify({ format_version: 2, files: {} }),
        ),
    ],
  ],
  ([part, remove]) =>
    test(`a cache without ${part} is unavailable, and the error has the command`, async () => {
      await using hub = await hubCache();
      await hub.list(first, ['a.parquet']);
      await hub.point('main', first);
      await hub.bring(first, 'a.parquet', 'a');
      await remove(hub);

      await assert.rejects(hub.dataset('main').list(), (error) => {
        assert.ok(error instanceof DatasetUnavailableError);
        assert.ok(
          error.message.includes(
            `hf download owner/searches --repo-type dataset --revision 'main' --cache-dir '${hub.cache}'`,
          ),
          error.message,
        );
        return true;
      });
    }),
);

// Breaks when the error is only the one of the file system. `hf download
// --local-dir` leaves this in the cache: the ref of main, and nothing else.
test('a cache with only a ref is unavailable, and the error says that the commit has no listing', async () => {
  await using hub = await hubCache();
  await hub.point('main', first);

  await assert.rejects(hub.dataset('main').read(), (error) => {
    assert.ok(error instanceof DatasetUnavailableError);
    for (const part of [
      `nothing says which files the commit ${first} has`,
      JSON.stringify(join(hub.repo, 'trees', `${first}.json`)),
      `Download it with \`hf download owner/searches --repo-type dataset --revision 'main' --cache-dir '${hub.cache}'\``,
    ])
      assert.ok(error.message.includes(part), error.message);
    assert.doesNotMatch(error.message, /ENOENT/);
    return true;
  });
});

// Breaks when the text of a broken ref is taken for a commit, so that the error
// names a listing that never was and not the ref.
test('a ref whose text is not a commit is unavailable, and the error names the ref', async () => {
  await using hub = await hubCache();
  await hub.point('main', 'ref: refs/heads/main');

  await assert.rejects(hub.dataset('main').list(), (error) => {
    assert.ok(error instanceof DatasetUnavailableError);
    assert.ok(
      error.message.includes(
        `the ref ${JSON.stringify(join(hub.repo, 'refs/main'))} has no commit`,
      ),
      error.message,
    );
    return true;
  });
});

// Breaks when a shell expands a part of the command that the error tells to run.
test('the command of the error gives the shell the exact cache and revision', async () => {
  const cache = "/no such/$HOME/`id`/it's";
  const revision = "it's-$HOME-`id`";

  const error = await new CachedDataset({ cache, repository, revision })
    .list()
    .then(
      () => undefined,
      (reason: unknown) => reason,
    );

  assert.ok(error instanceof DatasetUnavailableError);
  const [, command = ''] =
    /Download it with `(.*)`, or correct the path/.exec(error.message) ?? [];
  const words = execFileSync(
    'sh',
    ['-c', `hf() { printf '%s\\n' "$@"; }; ${command}`],
    { encoding: 'utf8' },
  );
  assert.deepEqual(words.trimEnd().split('\n'), [
    'download',
    repository,
    '--repo-type',
    'dataset',
    '--revision',
    revision,
    '--cache-dir',
    cache,
  ]);
});

// Breaks when a refused folder is taken for one with no files, or when the error
// tells to download what is there.
test(
  'a cache that the system refuses is unavailable',
  { skip: process.getuid?.() === 0 && 'root reads every folder' },
  async () => {
    await using hub = await hubCache();
    await hub.list(first, ['a.parquet']);
    await hub.bring(first, 'a.parquet', 'a');
    await chmod(hub.snapshot(first), 0);
    try {
      await assert.rejects(hub.dataset(first).list(), (error) => {
        assert.ok(error instanceof DatasetUnavailableError);
        assert.match(error.message, /EACCES/);
        assert.doesNotMatch(error.message, /hf download/);
        return true;
      });
    } finally {
      await chmod(hub.snapshot(first), 0o700);
    }
  },
);

test('an aborted read rejects with the reason of the signal', async () => {
  await using hub = await hubCache();
  await hub.list(first, []);
  const reason = new Error('stop');

  await assert.rejects(
    hub.dataset(first).read({ signal: AbortSignal.abort(reason) }),
    reason,
  );
});

// Breaks when a mistake in the code of a host is told as a dataset that is away.
void test.each<
  [string, Partial<ConstructorParameters<typeof CachedDataset>[0]>]
>(
  [
    ['a relative cache', { cache: 'hub' }],
    ['a cache with a ".." part', { cache: '/hub/../hub' }],
    ['a repository with no owner', { repository: 'searches' }],
    ['a repository with a folder', { repository: 'owner/searches/data' }],
    ['an empty revision', { revision: '' }],
    ['a revision that leaves the refs', { revision: '../../main' }],
  ],
  ([name, options]) =>
    test(`${name} is a TypeError`, () => {
      assert.throws(
        () =>
          new CachedDataset({
            cache: '/hub',
            repository,
            revision: 'main',
            ...options,
          }),
        TypeError,
      );
    }),
);

// The state of each check, after the step for that check.
async function watched(
  dataset: CachedDataset,
  steps: readonly (() => Promise<void>)[],
): Promise<(string | undefined)[]> {
  const version = new HuggingFaceDatasetVersion(dataset);
  const stop = new AbortController();
  const checks = new ChangeWatcher([version], {
    interval: 1,
    timeout: 60_000,
    clock: globalThis,
  }).watch(stop.signal);
  try {
    const states: (string | undefined)[] = [];
    for (const step of steps) {
      await step();
      const { value } = await checks.next();
      states.push(value?.get(version)?.state);
    }
    return states;
  } finally {
    stop.abort();
    await checks.return();
  }
}

const nothing = async () => {};

// Breaks when a new commit, or a file of a running download, starts no pass.
test('the version of a branch changes with each step of a download, and only then', async () => {
  await using hub = await hubCache();
  await hub.list(first, ['a.parquet']);
  await hub.point('main', first);
  await hub.bring(first, 'a.parquet', 'a');

  const states = await watched(hub.dataset('main'), [
    nothing,
    nothing,
    () => hub.list(second, ['a.parquet', 'b.parquet']),
    async () => {
      await hub.bring(second, 'a.parquet', 'a');
      await hub.point('main', second);
    },
    () => hub.bring(second, 'b.parquet', 'b'),
    nothing,
  ]);

  assert.deepEqual(states, [
    'changed',
    'unchanged',
    'unchanged',
    'changed',
    'changed',
    'unchanged',
  ]);
});

// Breaks when a commit that is whole starts a pass for the download of another.
test('the version of a commit stays when a branch moves', async () => {
  await using hub = await hubCache();
  await hub.list(first, ['a.parquet']);
  await hub.bring(first, 'a.parquet', 'a');

  const states = await watched(hub.dataset(first), [
    nothing,
    async () => {
      await hub.list(second, ['b.parquet']);
      await hub.point('main', second);
      await hub.bring(second, 'b.parquet', 'b');
    },
  ]);

  assert.deepEqual(states, ['changed', 'unchanged']);
});

// Breaks when a cache that goes away fails the watch, or when its return starts no
// pass.
test('the version changes when the cache goes away and when it is back', async () => {
  await using hub = await hubCache();
  await hub.list(first, ['a.parquet']);
  await hub.bring(first, 'a.parquet', 'a');
  const away = `${hub.cache}-away`;

  const states = await watched(hub.dataset(first), [
    nothing,
    () => rename(hub.cache, away),
    nothing,
    () => rename(away, hub.cache),
  ]);

  assert.deepEqual(states, ['changed', 'changed', 'unchanged', 'changed']);
});
