import assert from 'node:assert/strict';
import { rename, rm, symlink, utimes, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { ChangeWatcher, type Check, Gauge, type Outcome } from '@zukhruf/async';
import { TemporaryFiles, isErrno } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';

import { ParquetFolder, ParquetFolderVersion } from './index.ts';

class KeptVersions extends ParquetFolderVersion {
  readonly values: (string | undefined)[] = [];

  protected override async read(check: Check): Promise<string | undefined> {
    const value = await super.read(check);
    this.values.push(value);
    return value;
  }
}

// The outcome of each check, after the step for that check, and the versions
// that the checks read: a Check cannot be built outside a watch, so the version
// is read through one.
async function checked(
  root: string,
  steps: readonly (() => Promise<void>)[],
): Promise<{ outcomes: Outcome[]; values: (string | undefined)[] }> {
  const version = new KeptVersions(
    new ParquetFolder({ root, globs: ['**/*.parquet'] }),
  );
  const stop = new AbortController();
  const checks = new ChangeWatcher([version], {
    interval: 1,
    timeout: 60_000,
    clock: globalThis,
  }).watch(stop.signal);
  try {
    const outcomes: Outcome[] = [];
    for (const step of steps) {
      await step();
      const { value } = await checks.next();
      const outcome = value?.get(version);
      assert.ok(outcome);
      outcomes.push(outcome);
    }
    return { outcomes, values: version.values };
  } finally {
    stop.abort();
    await checks.return();
  }
}

// Keeps the checks that a watch gives it, which have the signal of the watch.
class KeptChecks extends Gauge<number> {
  readonly checks: Check[] = [];

  protected async read(check: Check): Promise<number> {
    this.checks.push(check);
    return 0;
  }
}

const nothing = async () => {};

// Files that are not Parquet, so a read that opens one fails.
async function exported() {
  const folder = await new TemporaryFiles().directory('sdk-parquet-files-', {
    files: { 'export/a.parquet': 'a', 'export/2024/b.parquet': 'b' },
  });
  const root = join(folder.path, 'export');
  for (const path of ['a.parquet', '2024/b.parquet'])
    await utimes(join(root, path), 1_700_000_000, 1_700_000_000);
  return {
    root,
    [Symbol.asyncDispose]: () => folder[Symbol.asyncDispose](),
  };
}

// Breaks when a change of the folder starts no pass. The old file is the case
// that a mark of the newest time misses.
void test.each<[string, (root: string) => Promise<void>]>(
  [
    ['a file is added', (root) => writeFile(join(root, 'c.parquet'), 'c')],
    [
      'a file that is older than every other one is added',
      async (root) => {
        await writeFile(join(root, 'c.parquet'), 'c');
        await utimes(join(root, 'c.parquet'), 1_000_000_000, 1_000_000_000);
      },
    ],
    ['a file is removed', (root) => rm(join(root, '2024/b.parquet'))],
    [
      'a file gets another name',
      (root) => rename(join(root, 'a.parquet'), join(root, 'c.parquet')),
    ],
    [
      'a file is written with another size at the same time',
      async (root) => {
        await writeFile(join(root, 'a.parquet'), 'longer');
        await utimes(join(root, 'a.parquet'), 1_700_000_000, 1_700_000_000);
      },
    ],
    [
      'a file gets an older time',
      (root) => utimes(join(root, 'a.parquet'), 1_600_000_000, 1_600_000_000),
    ],
  ],
  ([name, change]) =>
    test(`the version changes when ${name}, and only then`, async () => {
      await using folder = await exported();

      const { outcomes } = await checked(folder.root, [
        nothing,
        nothing,
        () => change(folder.root),
        nothing,
      ]);

      assert.deepEqual(
        outcomes.map(({ state }) => state),
        ['changed', 'unchanged', 'changed', 'unchanged'],
      );
    }),
);

// Breaks when a file that no glob matches starts a pass.
test('the version does not change for a file that no glob matches', async () => {
  await using folder = await exported();

  const { outcomes } = await checked(folder.root, [
    nothing,
    () => writeFile(join(folder.root, '_SUCCESS'), ''),
  ]);

  assert.deepEqual(
    outcomes.map(({ state }) => state),
    ['changed', 'unchanged'],
  );
});

// Breaks when a folder that is away fails the gauge, which stops a watch for
// good, or when the files that are back with it start no pass.
void test.each<
  [string, (root: string) => Promise<void>, (root: string) => Promise<void>]
>(
  [
    [
      'the root is away',
      (root) => rename(root, `${root}-away`),
      (root) => rename(`${root}-away`, root),
    ],
    [
      'a link below the root leads to nothing',
      (root) => symlink(join(root, 'gone'), join(root, 'c.parquet')),
      (root) => rm(join(root, 'c.parquet')),
    ],
  ],
  ([name, leave, comeBack]) =>
    test(`the version changes when ${name}, and is the first one again after it`, async () => {
      await using folder = await exported();

      const { outcomes, values } = await checked(folder.root, [
        nothing,
        () => leave(folder.root),
        nothing,
        () => comeBack(folder.root),
      ]);

      assert.deepEqual(
        outcomes.map(({ state }) => state),
        ['changed', 'changed', 'unchanged', 'changed'],
      );
      assert.equal(values[3], values[0]);
    }),
);

// Breaks when a root that is away reads as one with no files.
test('the version of a root that is away is not that of an empty one', async () => {
  await using folder = await exported();
  const away = `${folder.root}-away`;

  const { outcomes } = await checked(folder.root, [
    async () => {
      await rm(join(folder.root, 'a.parquet'));
      await rm(join(folder.root, '2024/b.parquet'));
    },
    () => rename(folder.root, away),
    () => rename(away, folder.root),
  ]);

  assert.deepEqual(
    outcomes.map(({ state }) => state),
    ['changed', 'changed', 'changed'],
  );
});

// Breaks when the gauge reads the folder before a watch asks for it: a host that
// starts while the disk is away would then not start.
test('a gauge of a root that is not there is made, and changes when the root appears', async () => {
  await using folder = await exported();
  const away = `${folder.root}-away`;
  await rename(folder.root, away);

  const { outcomes } = await checked(folder.root, [
    nothing,
    () => rename(away, folder.root),
  ]);

  assert.deepEqual(
    outcomes.map(({ state }) => state),
    ['changed', 'changed'],
  );
});

// Breaks when every error reads as a folder that is away: the system refuses a
// name of 300 characters, which no wait heals.
test('a check fails with an error that is not of a folder that is away', async () => {
  await using folder = await exported();

  const { outcomes } = await checked(join(folder.root, 'x'.repeat(300)), [
    nothing,
  ]);

  const errors = outcomes.flatMap((outcome) =>
    outcome.state === 'failed' ? [outcome.error] : [],
  );
  assert.ok(isErrno(errors[0], 'ENAMETOOLONG'));
});

// Breaks when a watch that ended waits for the walk of a large folder.
test('a read stops with the watch that asks for it', async () => {
  await using folder = await exported();
  const kept = new KeptChecks();
  const stop = new AbortController();
  const checks = new ChangeWatcher([kept], {
    interval: 1,
    timeout: 60_000,
    clock: globalThis,
  }).watch(stop.signal);
  await checks.next();
  stop.abort();
  await checks.return();
  const [check] = kept.checks;
  assert.ok(check);

  const version = new ParquetFolderVersion(
    new ParquetFolder({ root: folder.root, globs: ['**/*.parquet'] }),
  );

  await assert.rejects(version.value(check), { name: 'AbortError' });
});
