import assert from 'node:assert/strict';

import { TemporaryFiles } from '@zukhruf/fs';
import {
  type DataFilesProblem,
  DatasetCard,
  RefusedCardError,
} from '@zukhruf/hugging-face';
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

// The words of a problem of `@zukhruf/hugging-face` are its own, so a test takes
// them from it for the same files.
const packageMessage = (
  config: string,
  files: Readonly<Record<string, string>>,
) => {
  const problem = DatasetCard.parse('README.md', files['README.md'] ?? '')
    .resolve(Object.keys(files))
    .problems.find((each) => each.config === config);
  assert.ok(problem);
  return problem.message;
};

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
    message: packageMessage('bad', twoConfigs),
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
    const problem = {
      kind: 'unplaced-files',
      config: 'default',
      files: [path],
      message: `the config "default" names no data_files, and the names of its files give no split to ${JSON.stringify(path)}`,
    } as const;

    const revision = await new DatasetFolder(folder.path).read();

    assert.deepEqual(revision.undeclared, [path]);
    assertRefused(
      () => revision.select(),
      folder.path,
      problem,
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
          message:
            'the config "default" names no data_files, and the names of its files give no split to "train.PARQUET"',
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
  const problem = {
    kind: 'unplaced-files',
    config: 'fr',
    files: ['fr/__old/train.parquet', 'fr/other.parquet'],
    message:
      'the config "fr" names no data_files, and the names of its files give no split to "fr/__old/train.parquet", "fr/other.parquet"',
  } as const;

  const revision = await new DatasetFolder(folder.path).read();

  assert.deepEqual(placed(revision.select(new ConfigSelection(['en']))), {
    en: ['train en/train.parquet'],
  });
  assertRefused(
    () => revision.select(),
    folder.path,
    problem,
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
  const files = {
    'README.md': card('  - config_name: old', '    data_dir: .old'),
    '.old/other.parquet': '',
    '.old/train.parquet': '',
  };
  await using folder = await written(files);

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
          message: packageMessage('old', files),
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
  const parquetFiles = { 'other.parquet': '', 'train.parquet': '' };
  await using folder = await written({
    ...parquetFiles,
    'requirements.txt': '',
  });
  const revision = await new DatasetFolder(folder.path).read();

  assert.deepEqual(revision.undeclared, ['other.parquet', 'requirements.txt']);
  assertRefused(
    () => revision.select(),
    folder.path,
    {
      kind: 'unplaced-files',
      config: 'default',
      files: ['other.parquet'],
      message: packageMessage('default', parquetFiles),
    },
    '"other.parquet"',
  );
});

const empty = (names: readonly string[]) =>
  Object.fromEntries(names.map((name) => [name, '']));

// Breaks when a stray file refuses a dataset that `datasets` loads without it, or
// is left out with no word. `load_dataset` of 5.2.0 read the same files of each of
// these folders.
void test.each<[readonly string[], readonly string[], readonly string[]]>(
  [
    [['a.parquet', 'stats.json'], ['train a.parquet'], ['stats.json']],
    [['a.parquet', 'notes.txt'], ['train a.parquet'], ['notes.txt']],
    [['a.parquet', 'b.csv'], ['train a.parquet'], ['b.csv']],
    [
      ['a.parquet', 'b.parquet', 'c.csv'],
      ['train a.parquet', 'train b.parquet'],
      ['c.csv'],
    ],
    [
      ['data/train.parquet', 'data/x.json'],
      ['train data/train.parquet'],
      ['data/x.json'],
    ],
    [
      ['a.parquet', 'b.csv', 'c.json'],
      ['train a.parquet'],
      ['b.csv', 'c.json'],
    ],
    [
      ['test.csv', 'test.parquet', 'train.csv', 'train.parquet'],
      ['train train.parquet', 'test test.parquet'],
      ['test.csv', 'train.csv'],
    ],
    [
      ['logo.png', 'train.json', 'train.parquet'],
      ['train train.parquet'],
      ['train.json'],
    ],
    [['a.gpq', 'b.gpq', 'c.json'], ['train a.gpq', 'train b.gpq'], ['c.json']],
    [
      ['a.parquet', 'metadata.csv', 'x/metadata.csv'],
      ['train a.parquet'],
      ['metadata.csv', 'x/metadata.csv'],
    ],
    [
      ['metadata.csv', 'metadata.parquet'],
      ['train metadata.parquet'],
      ['metadata.csv'],
    ],
    [
      [
        'CHANGELOG.md',
        'LICENSE',
        'README.md',
        'a.parquet',
        'config.json',
        'stats.json',
      ],
      ['train a.parquet'],
      ['stats.json'],
    ],
    [
      ['.hidden/b.png', '.hidden/c.png', 'a.parquet', 'stats.json'],
      ['train a.parquet'],
      ['stats.json'],
    ],
  ],
  ([names, files, left]) =>
    test(`the Parquet files of ${names.join(', ')} load with no card, and the data files beside them are undeclared`, async () => {
      await using folder = await written(empty(names));

      const revision = await new DatasetFolder(folder.path).read();

      assert.deepEqual(placed(revision.select()), { default: files });
      assert.deepEqual(revision.undeclared, left);
    }),
);

// Breaks when Parquet files load that `datasets` 5.2.0 does not read, or reads
// together with a file that is no Parquet: an image and an archive count there too.
void test.each<
  [readonly string[], 'mixed-formats' | 'not-parquet', string, string[]]
>(
  [
    [['a.gpq', 'stats.json'], 'mixed-formats', 'train', ['stats.json']],
    [
      ['metadata.parquet', 'notes.txt'],
      'mixed-formats',
      'train',
      ['notes.txt'],
    ],
    [
      ['a.parquet', 'b.JPG', 'c.jpg', 'stats.json'],
      'mixed-formats',
      'train',
      ['b.JPG', 'c.jpg', 'stats.json'],
    ],
    // Two patterns of the split match the file, so it counts twice.
    [
      ['train/a.parquet', 'train/train_x/1.csv'],
      'mixed-formats',
      'train',
      ['train/train_x/1.csv'],
    ],
    [['test.csv', 'train.parquet'], 'mixed-formats', 'test', ['test.csv']],
    [
      ['test.jpg', 'train.json', 'train.parquet'],
      'mixed-formats',
      'test',
      ['test.jpg'],
    ],
    [
      ['test_LICENSE', 'train.json', 'train.parquet'],
      'mixed-formats',
      'test',
      ['test_LICENSE'],
    ],
    [['a.parquet', 'b.zip', 'stats.json'], 'not-parquet', 'train', ['b.zip']],
    [
      ['a.parquet', 'b.parquet.json'],
      'not-parquet',
      'train',
      ['b.parquet.json'],
    ],
  ],
  ([names, kind, split, [file = '', ...files]]) =>
    test(`${names.join(', ')} with no card is refused as ${kind}`, async () => {
      await using folder = await written(empty(names));
      const revision = await new DatasetFolder(folder.path).read();

      const named = [file, ...files] as const;
      assertRefused(
        () => revision.select(),
        folder.path,
        kind === 'mixed-formats'
          ? { kind, config: 'default', split, files: named }
          : { kind, config: 'default', files: named },
        named.map((each) => JSON.stringify(each)).join(', '),
      );
      assert.deepEqual(revision.undeclared, []);
    }),
);

// Breaks when a file is left out that `datasets` 5.2.0 does not leave out of a
// config of a card: it reads the file as Parquet there, and fails.
void test.each(
  [
    ['no data_dir', [], 'a.parquet', 'stats.json'],
    ['a data_dir', ['    data_dir: en'], 'en/a.parquet', 'en/stats.json'],
  ] as const,
  ([name, dataDir, parquet, stray]) =>
    test(`a config of a card with ${name} and no data_files is refused for a file of another format in its split`, async () => {
      await using folder = await written({
        'README.md': card('  - config_name: rows', ...dataDir),
        [parquet]: '',
        [stray]: '',
      });
      const revision = await new DatasetFolder(folder.path).read();

      assertRefused(
        () => revision.select(),
        folder.path,
        { kind: 'not-parquet', config: 'rows', files: [stray] },
        JSON.stringify(stray),
      );
    }),
);

// Breaks when a file whose split is not sure lets the Parquet files load alone. This
// one is refused, and `datasets` 5.2.0 loads it.
test('a file with the name of a split and no suffix keeps the refusal for a stray file', async () => {
  await using folder = await written(
    empty(['a.parquet', 'stats.json', 'test']),
  );
  const revision = await new DatasetFolder(folder.path).read();

  assertRefused(
    () => revision.select(),
    folder.path,
    { kind: 'not-parquet', config: 'default', files: ['stats.json'] },
    '"stats.json"',
  );
});

// Breaks when a README with no configs counts as a card that has some.
test('a stray file beside the Parquet file of a card with no configs is undeclared', async () => {
  await using folder = await written({
    'README.md': '---\nlicense: mit\n---\n',
    'a.parquet': '',
    'stats.json': '',
  });

  const revision = await new DatasetFolder(folder.path).read();

  assert.deepEqual(placed(revision.select()), { default: ['train a.parquet'] });
  assert.deepEqual(revision.undeclared, ['stats.json']);
});

// Breaks when a config is refused for a file in the folder of another one, only
// since a glob gives that folder.
void test.each([['.en'], ['.e*']] as const, ([dataDir]) =>
  test(`a file that is left over below the data_dir ${dataDir} refuses its config, and not the one of the whole dataset`, async () => {
    const files = {
      'README.md': card(
        '  - config_name: all',
        '  - config_name: en',
        `    data_dir: "${dataDir}"`,
      ),
      '.en/other.parquet': '',
      '.en/train.parquet': '',
      'train.parquet': '',
    };
    await using folder = await written(files);

    const revision = await new DatasetFolder(folder.path).read();

    assert.deepEqual(placed(revision.select(new ConfigSelection(['all']))), {
      all: ['train train.parquet'],
    });
    assert.deepEqual(revision.undeclared, ['.en/other.parquet']);
    assertRefused(
      () => revision.select(new ConfigSelection(['en'])),
      folder.path,
      {
        kind: 'unplaced-files',
        config: 'en',
        files: ['.en/other.parquet'],
        message: packageMessage('en', files),
      },
      '".en/other.parquet"',
    );
  }),
);

// Breaks when a Parquet file that `datasets` skips by its name refuses the config
// of a folder and not the same one of a glob, or one of another folder does.
void test.each([['en'], ['e*']] as const, ([dataDir]) =>
  test(`the Parquet files that are passed over below the data_dir ${dataDir} refuse its config, and those outside of it do not`, async () => {
    await using folder = await written({
      'README.md': card('  - config_name: en', `    data_dir: "${dataDir}"`),
      'en/.h/a.parquet': '',
      'en/test.PARQUET': '',
      'en/train.parquet': '',
      'fr/.h/a.parquet': '',
    });
    const problem = {
      kind: 'unplaced-files',
      config: 'en',
      files: ['en/.h/a.parquet', 'en/test.PARQUET'],
      message:
        'the config "en" names no data_files, and the names of its files give no split to "en/.h/a.parquet", "en/test.PARQUET"',
    } as const;
    const revision = await new DatasetFolder(folder.path).read();

    assertRefused(
      () => revision.select(),
      folder.path,
      problem,
      '"en/.h/a.parquet", "en/test.PARQUET"',
    );
    assert.deepEqual(revision.undeclared, [
      'en/.h/a.parquet',
      'en/test.PARQUET',
      'fr/.h/a.parquet',
    ]);
  }),
);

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

// The facts of a problem of the package, without its words.
type Facts<P = DataFilesProblem> = P extends unknown
  ? Omit<P, 'message'>
  : never;

// Breaks when the reason of a refusal is lost, or when the error does not say which
// of the two files somebody has to correct, or what to do.
void test.each<[Facts, Readonly<Record<string, string>>]>(
  [
    [
      {
        kind: 'unmatched-pattern',
        config: 'a',
        split: 'train',
        pattern: 'gone.parquet',
      },
      {
        'README.md': card('  - config_name: a', '    data_files: gone.parquet'),
      },
    ],
    [
      {
        kind: 'unsupported-pattern',
        config: 'a',
        split: 'train',
        pattern: '[!a].parquet',
      },
      {
        'README.md': card(
          '  - config_name: a',
          '    data_files: "[!a].parquet"',
        ),
        'b.parquet': '',
      },
    ],
    [
      { kind: 'unsupported-data-dir', config: 'a', dataDir: '[!a]' },
      {
        'README.md': card('  - config_name: a', '    data_dir: "[!a]"'),
        'b/train.parquet': '',
      },
    ],
    [
      { kind: 'unplaced-files', config: 'default', files: ['other.parquet'] },
      { 'other.parquet': '', 'train.parquet': '' },
    ],
    [
      { kind: 'unsupported-files', config: 'default', files: ['log.eval'] },
      { 'log.eval': '' },
    ],
    [
      {
        kind: 'refused-split-name',
        config: 'default',
        file: 'data/my-split-00000-of-00001.parquet',
        split: 'my-split',
      },
      { 'data/my-split-00000-of-00001.parquet': '' },
    ],
    [{ kind: 'no-data-files', config: 'default' }, { 'notes.md': '' }],
  ],
  ([facts, files]) =>
    test(`the ${facts.kind} of a config is the problem of the error, whose message is that of the package after the file with the configs`, async () => {
      await using folder = await written(files);
      const message = packageMessage(facts.config, files);
      const revision = await new DatasetFolder(folder.path).read();

      assertRefused(
        () => revision.select(),
        folder.path,
        { ...facts, message },
        ` is refused: README.md: ${message}. Leave the config out, or correct the dataset`,
      );
    }),
);

// Breaks when the error sends somebody to the README.md, whose configs do not count.
test('the refusal of a config of a .huggingface.yaml names that file', async () => {
  const files = {
    'README.md': card('  - config_name: a', '    data_files: gone.parquet'),
  };
  await using folder = await written({
    'README.md': card('  - config_name: a', '    data_files: b.parquet'),
    '.huggingface.yaml':
      'configs:\n  - config_name: a\n    data_files: gone.parquet\n',
    'b.parquet': '',
  });
  const message = packageMessage('a', files);

  const revision = await new DatasetFolder(folder.path).read();

  assert.equal(revision.configsFile, '.huggingface.yaml');
  assertRefused(
    () => revision.select(),
    folder.path,
    {
      kind: 'unmatched-pattern',
      config: 'a',
      split: 'train',
      pattern: 'gone.parquet',
      message,
    },
    ` is refused: .huggingface.yaml: ${message}. `,
  );
});

// Breaks when the reason of a refusal is lost, or when its message does not name
// the file that somebody has to correct.
void test.each<[DatasetProblem, string, Readonly<Record<string, string>>]>(
  [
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
        kind: 'mixed-formats',
        config: 'default',
        split: 'train',
        files: ['b.csv', 'c.csv'],
      },
      'which is not `.parquet` in the split "train" with "b.csv", "c.csv"',
      { 'a.parquet': '', 'b.csv': '', 'c.csv': '' },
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
