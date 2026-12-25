import assert from 'node:assert/strict';

import { TemporaryFiles } from '@zukhruf/fs';
import { RefusedCardError } from '@zukhruf/hugging-face';
import { test } from '@zukhruf/parameterized-test';

import {
  ConfigSelection,
  DatasetFolder,
  type DatasetProblem,
  RefusedDatasetError,
  type ResolvedConfig,
} from './index.ts';

const card = (...lines: readonly string[]) =>
  ['---', 'configs:', ...lines, '---', ''].join('\n');

const written = (files: Readonly<Record<string, string>>) =>
  new TemporaryFiles().directory('sdk-hugging-face-', { files });

// The split and the path of each file, by config.
const placed = (configs: readonly ResolvedConfig[]) =>
  Object.fromEntries(
    configs.map(({ name, files }) => [
      name,
      files.map(({ path, partition }) => `${partition.split} ${path}`),
    ]),
  );

// The message has to name what somebody has to correct, and in which dataset.
const assertRefused = (
  run: () => unknown,
  root: string,
  problem: DatasetProblem,
  named: string,
) =>
  assert.throws(run, (error) => {
    assert.ok(error instanceof RefusedDatasetError);
    assert.deepEqual(error.dataset, { kind: 'folder', root });
    assert.deepEqual(error.problem, problem);
    assert.ok(
      error.message.includes(
        `in the folder ${JSON.stringify(root)} is refused`,
      ),
      error.message,
    );
    assert.ok(error.message.includes(named), error.message);
    return true;
  });

// Breaks when a file is lost, gets another split, or is there twice for one split.
void test.each<
  [string, Readonly<Record<string, string>>, Record<string, string[]>]
>(
  [
    [
      'a config with two splits',
      {
        'README.md': card(
          '  - config_name: search-queries',
          '    data_files:',
          '      - split: dev',
          '        path: queries/dev.parquet',
          '      - split: test',
          '        path: queries/test.parquet',
        ),
        'queries/dev.parquet': '',
        'queries/test.parquet': '',
      },
      {
        'search-queries': [
          'dev queries/dev.parquet',
          'test queries/test.parquet',
        ],
      },
    ],
    [
      'one file in two splits and in two configs',
      {
        'README.md': card(
          '  - config_name: search',
          '    data_files:',
          '      - split: dev',
          '        path: queries.parquet',
          '      - split: test',
          '        path: queries.parquet',
          '  - config_name: similar',
          '    data_files: queries.parquet',
        ),
        'queries.parquet': '',
      },
      {
        search: ['dev queries.parquet', 'test queries.parquet'],
        similar: ['train queries.parquet'],
      },
    ],
    [
      'one file that two patterns of a split match',
      {
        'README.md': card(
          '  - config_name: search',
          '    data_files: ["*.parquet", "a.parquet"]',
        ),
        'a.parquet': '',
        'b.parquet': '',
      },
      { search: ['train a.parquet', 'train b.parquet'] },
    ],
    [
      'a config with a data_dir',
      {
        'README.md': card(
          '  - config_name: en',
          '    data_dir: en',
          '    data_files: "*.parquet"',
        ),
        'en/a.parquet': '',
        'fr/a.parquet': '',
      },
      { en: ['train en/a.parquet'] },
    ],
    [
      'a config with a data_dir and no data_files',
      {
        'README.md': card('  - config_name: en', '    data_dir: en'),
        'en/test.parquet': '',
        'en/train.parquet': '',
        'fr/train.parquet': '',
      },
      { en: ['train en/train.parquet', 'test en/test.parquet'] },
    ],
    [
      'a folder with no card',
      { 'test.parquet': '', 'train.parquet': '' },
      { default: ['train train.parquet', 'test test.parquet'] },
    ],
    [
      'a config with each suffix of a Parquet file',
      {
        'README.md': card(
          '  - config_name: places',
          '    data_files: [a.parquet, b.geoparquet, c.gpq]',
        ),
        'a.parquet': '',
        'b.geoparquet': '',
        'c.gpq': '',
      },
      { places: ['train a.parquet', 'train b.geoparquet', 'train c.gpq'] },
    ],
    [
      'a .huggingface.yaml over the card',
      {
        'README.md': card('  - config_name: a', '    data_files: a.parquet'),
        '.huggingface.yaml':
          'configs:\n  - config_name: b\n    data_files: b.parquet\n',
        'a.parquet': '',
        'b.parquet': '',
      },
      { b: ['train b.parquet'] },
    ],
  ],
  ([name, files, expected]) =>
    test(`${name} gives the files of each split`, async () => {
      await using folder = await written(files);

      const revision = await new DatasetFolder(folder.path).read();

      assert.deepEqual(placed(revision.select()), expected);
    }),
);

const twoConfigs = {
  'README.md': card(
    '  - config_name: good',
    '    data_files: a.parquet',
    '  - config_name: bad',
    '    data_files: gone.parquet',
  ),
  'a.parquet': '',
  'b.parquet': '',
};

// Breaks when one bad config hides the good ones, or when a caller that selects a
// bad one gets the others with no error.
test('a refused config stops only a selection that has it', async () => {
  await using folder = await written(twoConfigs);
  const problem: DatasetProblem = {
    kind: 'unmatched-pattern',
    config: 'bad',
    split: 'train',
    pattern: 'gone.parquet',
  };

  const revision = await new DatasetFolder(folder.path).read();

  assert.deepEqual(placed(revision.select(new ConfigSelection(['good']))), {
    good: ['train a.parquet'],
  });
  assert.deepEqual(revision.configs[1], {
    kind: 'refused',
    name: 'bad',
    problems: [problem],
  });
  assertRefused(
    () => revision.select(),
    folder.path,
    problem,
    '"gone.parquet"',
  );
});

// Breaks when a data file that no config names is left out with no word.
test('a data file that no config names is undeclared', async () => {
  await using folder = await written(twoConfigs);

  const { undeclared } = await new DatasetFolder(folder.path).read();

  assert.deepEqual(undeclared, ['b.parquet']);
});

const passedOver = [
  ['test.PARQUET'],
  ['test.GeoParquet'],
  ['test.Gpq'],
  ['.hidden/test.parquet'],
  ['.test.parquet'],
  ['__old/test.parquet'],
] as const;

// Breaks when a Parquet file that `datasets` skips by its name is left out with no
// word: a caller that deletes the rows of a file that is gone deletes its rows.
void test.each(passedOver, ([path]) =>
  test(`${path} beside train.parquet refuses a dataset with no card`, async () => {
    await using folder = await written({ 'train.parquet': '', [path]: '' });

    const revision = await new DatasetFolder(folder.path).read();

    assert.deepEqual(revision.undeclared, [path]);
    assertRefused(
      () => revision.select(),
      folder.path,
      { kind: 'unplaced-files', config: 'default', files: [path] },
      JSON.stringify(path),
    );
  }),
);

// Breaks when the file refuses a dataset whose author wrote which files it has.
void test.each(passedOver, ([path]) =>
  test(`${path} that no config of a card names is undeclared`, async () => {
    await using folder = await written({
      'README.md': card('  - config_name: a', '    data_files: train.parquet'),
      'train.parquet': '',
      [path]: '',
    });

    const revision = await new DatasetFolder(folder.path).read();

    assert.deepEqual(revision.undeclared, [path]);
    assert.deepEqual(placed(revision.select()), { a: ['train train.parquet'] });
  }),
);

// Breaks when a hidden file whose rows a config has is said to be in none.
test('a hidden Parquet file that a card names is in its config, and refuses no other one', async () => {
  await using folder = await written({
    'README.md': card(
      '  - config_name: kept',
      '    data_files: .hidden/a.parquet',
      '  - config_name: found',
    ),
    '.hidden/a.parquet': '',
    'train.parquet': '',
  });

  const revision = await new DatasetFolder(folder.path).read();

  assert.deepEqual(revision.undeclared, []);
  assert.deepEqual(placed(revision.select()), {
    kept: ['train .hidden/a.parquet'],
    found: ['train train.parquet'],
  });
});

// Breaks when the only file is not named, since `datasets` finds no data file.
test('a folder whose only Parquet file is in capitals is refused with its name', async () => {
  await using folder = await written({ 'train.PARQUET': '' });
  const revision = await new DatasetFolder(folder.path).read();

  assert.deepEqual(revision.configs, [
    {
      kind: 'refused',
      name: 'default',
      problems: [
        {
          kind: 'unplaced-files',
          config: 'default',
          files: ['train.PARQUET'],
        },
      ],
    },
  ]);
});

// Breaks when a config is refused for a file that its author put outside of its
// data_dir, or is not refused for one that is in it.
test('a config with a data_dir and no data_files is refused for the Parquet files that are below it', async () => {
  await using folder = await written({
    'README.md': card(
      '  - config_name: en',
      '    data_dir: en',
      '  - config_name: fr',
      '    data_dir: fr',
    ),
    'en/train.parquet': '',
    'fr/train.parquet': '',
    'fr/other.parquet': '',
    'fr/__old/train.parquet': '',
  });

  const revision = await new DatasetFolder(folder.path).read();

  assert.deepEqual(placed(revision.select(new ConfigSelection(['en']))), {
    en: ['train en/train.parquet'],
  });
  assertRefused(
    () => revision.select(),
    folder.path,
    {
      kind: 'unplaced-files',
      config: 'fr',
      files: ['fr/__old/train.parquet', 'fr/other.parquet'],
    },
    '"fr/__old/train.parquet", "fr/other.parquet"',
  );
  assert.deepEqual(revision.undeclared, [
    'fr/__old/train.parquet',
    'fr/other.parquet',
  ]);
});

// Breaks when a file that the search of a hidden data_dir found is said to be left
// out.
test('a hidden data_dir is refused only for the file that its search leaves out', async () => {
  await using folder = await written({
    'README.md': card('  - config_name: old', '    data_dir: .old'),
    '.old/other.parquet': '',
    '.old/train.parquet': '',
  });

  const { configs, undeclared } = await new DatasetFolder(folder.path).read();

  assert.deepEqual(configs, [
    {
      kind: 'refused',
      name: 'old',
      problems: [
        {
          kind: 'unplaced-files',
          config: 'old',
          files: ['.old/other.parquet'],
        },
      ],
    },
  ]);
  assert.deepEqual(undeclared, ['.old/other.parquet']);
});

// Breaks when a file that has no rows for a reader of Parquet stops the load, or is
// left out with no word.
test('a text file beside two splits of Parquet is undeclared and refuses nothing', async () => {
  await using folder = await written({
    'requirements.txt': '',
    'test.parquet': '',
    'train.parquet': '',
  });

  const revision = await new DatasetFolder(folder.path).read();

  assert.deepEqual(revision.undeclared, ['requirements.txt']);
  assert.deepEqual(placed(revision.select()), {
    default: ['train train.parquet', 'test test.parquet'],
  });
});

// Breaks when the text file takes the Parquet file with it.
test('a dataset with no card is refused for the Parquet file and not for the text file that its names leave out', async () => {
  await using folder = await written({
    'other.parquet': '',
    'requirements.txt': '',
    'train.parquet': '',
  });
  const revision = await new DatasetFolder(folder.path).read();

  assert.deepEqual(revision.undeclared, ['other.parquet', 'requirements.txt']);
  assertRefused(
    () => revision.select(),
    folder.path,
    { kind: 'unplaced-files', config: 'default', files: ['other.parquet'] },
    '"other.parquet"',
  );
});

// Breaks when a file that one config leaves out is taken from another that names
// it.
test('a text file that a config names stays in it when the search of another leaves it out', async () => {
  await using folder = await written({
    'README.md': card(
      '  - config_name: notes',
      '    data_files: notes.txt',
      '  - config_name: rows',
    ),
    'notes.txt': '',
    'train.parquet': '',
  });
  const revision = await new DatasetFolder(folder.path).read();

  assert.deepEqual(revision.undeclared, []);
  assert.deepEqual(placed(revision.select(new ConfigSelection(['rows']))), {
    rows: ['train train.parquet'],
  });
  assertRefused(
    () => revision.select(),
    folder.path,
    { kind: 'not-parquet', config: 'notes', files: ['notes.txt'] },
    '"notes.txt"',
  );
});

// Breaks when a wrong name selects nothing, which looks like a deleted table.
test('a selection of a config that is not there is refused, and names those that are', async () => {
  await using folder = await written(twoConfigs);
  const revision = await new DatasetFolder(folder.path).read();

  assertRefused(
    () => revision.select(new ConfigSelection(['good', 'Good'])),
    folder.path,
    { kind: 'unknown-config', config: 'Good', configs: ['good', 'bad'] },
    'no config "Good". Its configs are "good", "bad"',
  );
});

// Breaks when an empty selection means every config, or none.
test('an empty selection is a TypeError', () => {
  assert.throws(
    // @ts-expect-error: a selection has one name or more
    () => new ConfigSelection([]),
    TypeError,
  );
});

// Breaks when a card that cannot be read is taken for no card, or when the error
// does not say which of the two files is wrong.
void test.each<[string, Readonly<Record<string, string>>]>(
  [
    ['README.md', { 'README.md': '---\nconfigs: {}\n---\n' }],
    [
      '.huggingface.yaml',
      { 'README.md': card('  - config_name: a'), '.huggingface.yaml': '{' },
    ],
  ],
  ([name, files]) =>
    test(`a ${name} that breaks a rule of the card refuses the dataset`, async () => {
      await using folder = await written({ ...files, 'a.parquet': '' });

      await assert.rejects(new DatasetFolder(folder.path).read(), (error) => {
        assert.ok(error instanceof RefusedDatasetError);
        assert.ok(error.cause instanceof RefusedCardError);
        assert.deepEqual(error.problem, {
          kind: 'refused-card',
          reason: error.cause.message,
        });
        assert.deepEqual(error.dataset, { kind: 'folder', root: folder.path });
        assert.ok(error.message.includes(folder.path), error.message);
        assert.ok(error.message.includes(name), error.message);
        return true;
      });
    }),
);

// Breaks when the reason of a refusal is lost, or when its message does not name
// the file or the pattern that somebody has to correct.
void test.each<[DatasetProblem, string, Readonly<Record<string, string>>]>(
  [
    [
      {
        kind: 'unsupported-pattern',
        config: 'a',
        split: 'train',
        pattern: '[!a].parquet',
      },
      '[!a].parquet',
      {
        'README.md': card(
          '  - config_name: a',
          '    data_files: "[!a].parquet"',
        ),
        'b.parquet': '',
      },
    ],
    [
      { kind: 'unplaced-files', config: 'default', files: ['other.parquet'] },
      'other.parquet',
      { 'other.parquet': '', 'train.parquet': '' },
    ],
    [
      { kind: 'unsupported-files', config: 'default', files: ['log.eval'] },
      'log.eval',
      { 'log.eval': '' },
    ],
    [
      {
        kind: 'refused-split-name',
        config: 'default',
        file: 'data/my-split-00000-of-00001.parquet',
        split: 'my-split',
      },
      'my-split-00000-of-00001.parquet',
      { 'data/my-split-00000-of-00001.parquet': '' },
    ],
    [
      { kind: 'no-data-files', config: 'default' },
      'no data file',
      { 'notes.md': '' },
    ],
    [
      {
        kind: 'missing-shard',
        config: 'default',
        split: 'train',
        file: 'data/train-00001-of-00003.parquet',
        missing: [0, 2],
      },
      '"00000", "00002"',
      { 'data/train-00001-of-00003.parquet': '' },
    ],
    [
      {
        kind: 'not-parquet',
        config: 'mixed',
        files: ['b.csv', 'qrels/dev.jsonl'],
      },
      '"b.csv", "qrels/dev.jsonl"',
      {
        'README.md': card(
          '  - config_name: mixed',
          '    data_files:',
          '      - split: dev',
          '        path: [a.parquet, b.csv, qrels/dev.jsonl]',
          '      - split: test',
          '        path: b.csv',
        ),
        'a.parquet': '',
        'b.csv': '',
        'qrels/dev.jsonl': '',
      },
    ],
    [
      {
        kind: 'not-parquet',
        config: 'default',
        files: ['data/train-00000-of-00002.csv'],
      },
      'train-00000-of-00002.csv',
      { 'data/train-00000-of-00002.csv': '' },
    ],
  ],
  ([problem, named, files]) =>
    test(`the ${problem.kind} of a config is the problem of the error`, async () => {
      await using folder = await written(files);
      const revision = await new DatasetFolder(folder.path).read();

      assertRefused(() => revision.select(), folder.path, problem, named);
    }),
);

// Breaks when a whole set of shards is refused: an old `datasets` gave each shard
// a hash of its own, and a card can name one shard of a set that is there.
void test.each<[string, Readonly<Record<string, string>>, string[]]>(
  [
    [
      'whose names have a hash',
      {
        'data/train-00000-of-00002-0f3a.parquet': '',
        'data/train-00001-of-00002-9b1c.parquet': '',
      },
      [
        'train data/train-00000-of-00002-0f3a.parquet',
        'train data/train-00001-of-00002-9b1c.parquet',
      ],
    ],
    [
      'of which the card names one',
      {
        'README.md': card(
          '  - config_name: default',
          '    data_files: train-00000-of-00002.parquet',
        ),
        'train-00000-of-00002.parquet': '',
        'train-00001-of-00002.parquet': '',
      },
      ['train train-00000-of-00002.parquet'],
    ],
  ],
  ([name, files, expected]) =>
    test(`a whole set of shards ${name} is not refused`, async () => {
      await using folder = await written(files);

      const revision = await new DatasetFolder(folder.path).read();

      assert.deepEqual(placed(revision.select()), { default: expected });
    }),
);

// Breaks when a file of another set fills the gap: a writer gives each shard of one
// set the same suffix.
test('a shard with another suffix is of another set, and does not fill the gap', async () => {
  await using folder = await written({
    'train-00000-of-00002.parquet': '',
    'train-00001-of-00002.gpq': '',
    'README.md': card(
      '  - config_name: all',
      '    data_files: [train-00000-of-00002.parquet, train-00001-of-00002.gpq]',
    ),
  });
  const revision = await new DatasetFolder(folder.path).read();

  assertRefused(
    () => revision.select(),
    folder.path,
    {
      kind: 'missing-shard',
      config: 'all',
      split: 'train',
      file: 'train-00000-of-00002.parquet',
      missing: [1],
    },
    '"00001"',
  );
});

// Breaks when a shard of another folder or of another split fills the gap.
test('a shard that is not there is missing beside a whole set of another split', async () => {
  await using folder = await written({
    'data/test-00000-of-00002.parquet': '',
    'data/test-00001-of-00002.parquet': '',
    'data/train-00000-of-00002.parquet': '',
    'old/train-00001-of-00002.parquet': '',
    'README.md': card(
      '  - config_name: all',
      '    data_files:',
      '      - split: train',
      '        path: data/train-*',
      '      - split: test',
      '        path: data/test-*',
    ),
  });
  const revision = await new DatasetFolder(folder.path).read();

  assertRefused(
    () => revision.select(),
    folder.path,
    {
      kind: 'missing-shard',
      config: 'all',
      split: 'train',
      file: 'data/train-00000-of-00002.parquet',
      missing: [1],
    },
    '"00001"',
  );
});
