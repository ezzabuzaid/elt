# Recipe: List the files of each split of a cached dataset

**Use case.** `hf download` put a Hugging Face dataset in the hub cache of this machine. You want to know which files each split of each config has, so that you can read them. The names of the files do not always say it: the card in `README.md` can give the files of each split. A file can also be missing, because a download did not end or because somebody deleted it. A program that only reads the folder does not see that, and takes a part of the dataset for the whole.

**What you need.** `@eltjs/sdk-hugging-face-dataset`, the absolute path of the hub cache, the name of the dataset, and a revision: a branch, a tag or a commit. The program below needs no network and no `hf`, because it writes a small hub cache of its own.

## The steps

1. Make a `CachedDataset`. Give it the absolute path of the hub cache in `cache`, the name `<owner>/<name>` in `repository`, and the revision in `revision`.
2. Call `read()`. It gives a `DatasetRevision`: the listing, the text of the card, and the configs.
3. Call `select()`. It gives each config with its files. The split of a file is in `partition.split`.
4. Read `undeclared`. It has the data files that the card gives to no config.
5. Catch the `IncompleteDatasetError` of `select()`. Its `files` are the missing files, and its message has the command that downloads the dataset.
6. To read only some configs, give `select()` a `ConfigSelection` with their names.

## The program

The program writes a hub cache with one dataset in a temporary folder. The card names two configs, `corpus` and `queries`. The program prints the files of each split, deletes one file of `queries`, and reads the dataset again. At the end it selects only `corpus`. The data files have a short text and no Parquet bytes: the SDK takes the format from the name of a file, and opens no data file.

```ts title="list-cached-dataset.ts"
import {
  mkdir,
  mkdtempDisposable,
  rm,
  symlink,
  writeFile,
} from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join, relative } from 'node:path';

import {
  CachedDataset,
  ConfigSelection,
  IncompleteDatasetError,
  type ResolvedConfig,
} from '@eltjs/sdk-hugging-face-dataset';

await using temporary = await mkdtempDisposable(join(tmpdir(), 'hub-cache-'));
const cache = join(temporary.path, 'hub');
const folder = join(cache, 'datasets--owner--searches');
const commit = '5a8a3b632e28582ab85087da984bef822e34e415';
const snapshot = join(folder, 'snapshots', commit);

const card = `---
configs:
  - config_name: corpus
    data_files: corpus/*.parquet
  - config_name: queries
    data_files:
      - split: dev
        path: queries/dev-*.parquet
      - split: test
        path: queries/test.parquet
---
`;
const files = {
  'README.md': card,
  'corpus/part-0.parquet': 'texts, part 0',
  'corpus/part-1.parquet': 'texts, part 1',
  'queries/dev-0.parquet': 'dev queries, part 0',
  'queries/dev-1.parquet': 'dev queries, part 1',
  'queries/test.parquet': 'test queries',
  'drafts/old-queries.parquet': 'queries that no config names',
};

async function write(path: string, text: string) {
  await mkdir(dirname(path), { recursive: true });
  await writeFile(path, text);
}

// The layout of `hf download`: the listing, the ref, then a blob and a link to
// it for each file.
await write(
  join(folder, 'trees', `${commit}.json`),
  JSON.stringify({
    format_version: 1,
    files: Object.fromEntries(Object.keys(files).map((path) => [path, {}])),
  }),
);
await write(join(folder, 'refs', 'main'), commit);
for (const [place, [path, text]] of Object.entries(files).entries()) {
  const blob = join(folder, 'blobs', `blob-${place}`);
  const link = join(snapshot, path);
  await write(blob, text);
  await mkdir(dirname(link), { recursive: true });
  await symlink(relative(dirname(link), blob), link);
}

function print(configs: readonly ResolvedConfig[]) {
  for (const { name, files } of configs) {
    console.log(`config ${name}`);
    const splits = Map.groupBy(files, ({ partition }) => partition.split);
    for (const [split, ofSplit] of splits)
      console.log(`  ${split}:`, ofSplit.map(({ path }) => path).join(', '));
  }
}

const dataset = new CachedDataset({
  cache,
  repository: 'owner/searches',
  revision: 'main',
});

const whole = await dataset.read();
console.log('commit', whole.listing.commit);
print(whole.select());
console.log('undeclared:', whole.undeclared);

await rm(join(snapshot, 'queries/dev-1.parquet'));

const incomplete = await dataset.read();
console.log('\nmissing:', incomplete.listing.missing);
try {
  incomplete.select();
} catch (error) {
  if (!(error instanceof IncompleteDatasetError)) throw error;
  console.log(`${error.name}: ${error.message}`);
  console.log('files:', error.files);
}

console.log('\nOnly corpus:');
print(incomplete.select(new ConfigSelection(['corpus'])));
```

Output (the path of the temporary folder, in the command of the error, changes from run to run):

```
commit 5a8a3b632e28582ab85087da984bef822e34e415
config corpus
  train: corpus/part-0.parquet, corpus/part-1.parquet
config queries
  dev: queries/dev-0.parquet, queries/dev-1.parquet
  test: queries/test.parquet
undeclared: [ 'drafts/old-queries.parquet' ]

missing: [ 'queries/dev-1.parquet' ]
IncompleteDatasetError: The dataset is not whole on this disk. Not downloaded yet, or changed during the read: "queries/dev-1.parquet". Wait for the download to end, or run `hf download owner/searches --repo-type dataset --revision 'main' --cache-dir '/tmp/hub-cache-bQVF30/hub'`
files: [ 'queries/dev-1.parquet' ]

Only corpus:
config corpus
  train: corpus/part-0.parquet, corpus/part-1.parquet
```

## What the output shows

- **The card gives the splits.** `queries` has the splits `dev` and `test`, as the card says. The card names no split for `corpus`, so its files are in `train`. The rules are those of [`@zukhruf/hugging-face`](https://github.com/JanuaryLabs/zukhruf/tree/main/packages/hugging-face#readme).
- **`undeclared` has the file that no config names.** No config has `drafts/old-queries.parquet`, so a program that reads only the configs does not see its rows. Here the file stops nothing.
- **The deleted file is missing, and not gone from the dataset.** The listing file `trees/<commit>.json` still names `queries/dev-1.parquet`. So `read()` gives the config `queries` with that file, and the listing has it in `missing`. See [ADR 0001](../adr/0001-the-listing-of-the-commit-is-the-manifest-and-a-commit-with-no-listing-is-unavailable.md).
- **`read()` does not throw for a missing data file, and `select()` does.** The error names each missing file of the selected configs, and gives the whole command with the name, the revision and the cache. The dataset of this program is not on the Hub, so do not run the command that it prints.
- **A missing file stops only a selection that has its config.** `corpus` has all its files, so its selection works. The test "a half download stops only a selection of the config that it has not brought" in [cached-dataset.test.ts](../../src/cached-dataset.test.ts) proves it.

## Read your own hub cache

Leave out the part of the program that writes the files, and the part that deletes one. Then give `CachedDataset` your cache, your dataset and your revision:

```ts
import { homedir } from 'node:os';
import { join } from 'node:path';

const dataset = new CachedDataset({
  cache: join(homedir(), '.cache', 'huggingface', 'hub'),
  repository: 'google-research-datasets/mbpp',
  revision: 'main',
});
```

- **Write the home folder out.** The path must be absolute. Node does not replace a `~`, so `~/.cache/huggingface/hub` is a relative path, and the constructor throws a `TypeError`.
- **The cache can be in another place.** `~/.cache/huggingface/hub` is the default. The variables `HF_HUB_CACHE`, `HF_HOME` and `XDG_CACHE_HOME` change it, as [the docs of `huggingface_hub`](https://huggingface.co/docs/huggingface_hub/package_reference/environment_variables) say, and so does the option `--cache-dir` of `hf download`.

## Things to know

- **A `DatasetRevision` is of one moment.** The program calls `read()` again after it deletes the file. The first `DatasetRevision` does not see the change.
- **Each `read()` resolves a branch or a tag again.** So a later `read()` of `main` can give another commit. Give a commit of 40 digits to stay on it. The tests "each pass resolves the ref … again" and "a commit stays when a branch moves" are in [cached-dataset.test.ts](../../src/cached-dataset.test.ts).
- **To open the files, call `listing.locate(paths)`.** It gives the absolute path of each file in `location`. It also throws an `IncompleteDatasetError` when a wanted file is missing.
- **A missing card stops `read()`.** With no card the dataset can have other configs, so `read()` throws an `IncompleteDatasetError` for a `README.md` or a `.huggingface.yaml` that is in the listing and not on the disk.
- **`select()` also throws a `RefusedDatasetError`.** It does so when a selected config is refused, for example because one of its files is no Parquet file, or when the dataset has no config with that name. The [README](../../README.md) lists the errors.
- **A file that you download by its name can give no listing.** `hf` writes the listing file for a whole download or one with `--include`, and not for one file by its name. With no listing file, `read()` throws a `DatasetUnavailableError`.

The [README](../../README.md) describes the package, and the [glossary](../../CONTEXT.md) gives the meaning of each word.
