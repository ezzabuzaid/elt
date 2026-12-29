# Recipe: Write a kind of derived dataset whose output is not one row for each key

**Use case.** A host loads notes, and a reader wants one row for each word of the notes, with the number of notes that have the word. A `View` cannot do this, because SQL alone cannot split a text into words. A `ComputedDataset` cannot do it either, because it keeps one output for each key: one row for each note, not one row for each word that many notes share. Without its own kind of derived dataset, the host counts the words after each run, and a reader sees counts that are not in step with the loaded notes.

**What you need.** `DerivedDataset` of `@eltjs/elt`, and the parts that elt-sqlite gives a kind in another package, `SQLiteDerivedStatus`, `holdClaim` and `recordSkipped`, and `quoteIdentifier` of `@zukhruf/sql/sqlite` for its names. `open` of `@zukhruf/sqlite-open` opens the file. See [Write a kind of derived dataset in another package](../../../destinations/sqlite/README.md#write-a-kind-of-derived-dataset-in-another-package) in elt-sqlite. `transaction` of `@zukhruf/sqlite-transaction` opens the transaction of the refresh.

## The steps

1. Extend `DerivedDataset<SQLiteTable>`. Give it a `name`, the tables that it reads, and `into`, the destination whose file holds its table. Give in `relations` each relation that the refresh makes, as SQLite names it: a `View` that reads one refreshes after the dataset, and waits while the relation is not there.
2. In `validate({ copies, configured })`, refuse with no I/O a declaration that the copies of the pipeline cannot feed, for example a name that a copy of the same file makes. `copies` holds every declared copy. Use `configured` only for a check that needs the schema of a stream.
3. In `reads({ among })`, give the derived datasets that this one reads, so that the pipeline refreshes them first. `knownReads` finds them by the file and the names of the relations that the dataset reads. `sameFile` of elt-sqlite tells whether two destinations write one file. It also names each relation that the dataset reads itself, here the table of the copy.
4. In `definition()`, give what decides the rows beside what the dataset reads, as text. The pipeline hashes it into the [fingerprint](../../README.md#derived-datasets-of-a-destination) of the dataset. `word_counts` counts words with code, so it gives a version, which you change when the code gives other rows for the same notes.
5. In `failureType(error)`, give the [failure type](../../README.md#failure-types) of an error of the refresh. A dataset that writes into a destination answers as that destination does: `this.into.failureType(error)`.
6. In `refresh({ clock, signal, trigger })`, open the file with `open(path, { timeout: 30_000 })`, so that the refresh waits for the commit of a load, and make a `SQLiteDerivedStatus` for the dataset with `trigger.claim`.
7. Read the inputs and write the output in one `immediate` transaction. Call `holdClaim(database, trigger.claim)` first in it, so that a run which another definition of the dataset took over writes nothing. Write only the rows that changed, and delete the rows that no input gives any more.
8. Run the refresh in `record(refresh, { signal })` of the derived status. It writes `failed` when the refresh throws, and the run rejects with that error. Inside it, write `current({ ...counts, rule })` when the refresh ends, with the fingerprint of the rule, or `null` when no `Rule` makes the rows, and `waiting()` when an input table is not there yet. Call `trigger.leavesForeignRow()` before `waiting()`, because the rows that stay can be of another definition. A clear has no such call.
9. In `skip({ by, claim, clock })`, write that a dataset that this one reads failed, with `recordSkipped` of elt-sqlite. The pipeline calls it in place of `refresh`, and the dataset keeps its rows.
10. Declare the dataset in `derived` of the `Pipeline`.

## The program

The program loads three notes through an `IterableSource` into a SQLite file, and the dataset `word_counts` counts their words. The second run changes one note and drops another. Then a pipeline that gives the dataset the name of the copy's table is refused. The program prints only the words that are in more than one note, and `bank` and `cheese`. Run it from a temporary file inside `packages/elt`, as [rule 7 of the docs guide](../../../../docs/writing-package-docs.md#recipe) says.

```ts title="word-counts.ts"
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import { quoteIdentifier } from '@zukhruf/sql/sqlite';
import { open } from '@zukhruf/sqlite-open';
import { transaction } from '@zukhruf/sqlite-transaction';

import {
  type Claim,
  Connection,
  type ConnectionCopy,
  Copy,
  DerivedDataset,
  IterableSource,
  Pipeline,
  type PipelineClock,
  type Reads,
  type RefreshTrigger,
  knownReads,
} from '@eltjs/elt';
import {
  SQLiteDerivedStatus,
  SQLiteDestination,
  SQLiteSyncHistory,
  type SQLiteTable,
  holdClaim,
  readDerivedStatus,
  recordSkipped,
  sameFile,
  warehouse,
} from '@eltjs/elt-sqlite';

// One row for each word of the notes, with the number of notes that have it.
// Many notes give one word, so this is not one output for each key, and SQL
// alone cannot split the text into words.
class WordCounts extends DerivedDataset<SQLiteTable> {
  readonly name: string;
  readonly into: SQLiteDestination;
  readonly #from: SQLiteTable;

  constructor(options: {
    into: SQLiteDestination;
    name: string;
    from: SQLiteTable;
  }) {
    super();
    this.name = options.name;
    this.into = options.into;
    this.#from = options.from;
  }

  get relations(): readonly string[] {
    return [this.name];
  }

  override validate({
    copies,
  }: {
    readonly copies: readonly ConnectionCopy<SQLiteTable>[];
  }): void {
    const made = copies
      .filter(({ connection }) => sameFile(connection.destination, this.into))
      .flatMap(({ copy: { to } }) => [to.name, to.raw])
      .map((name) => name.toLowerCase());
    if (made.includes(this.name.toLowerCase()))
      throw new TypeError(
        `Word counts ${this.name} has the name of a table that a copy makes`,
      );
  }

  // The dataset reads the table of a copy, which no derived dataset makes.
  override async reads({
    among,
  }: {
    readonly among: readonly DerivedDataset<SQLiteTable>[];
  }): Promise<Reads<SQLiteTable>> {
    return knownReads({
      into: this.into,
      inputs: [{ into: this.into, relations: [this.#from.name] }],
      among,
      sameStore: sameFile,
      key: (name) => name.toLowerCase(),
    });
  }

  override async definition() {
    return 'words of letters, lower case, 1';
  }

  override async skip({
    by,
    claim,
    clock,
  }: {
    readonly by: string;
    readonly claim: Claim;
    readonly clock: PipelineClock;
  }): Promise<void> {
    await recordSkipped(this.into, {
      dataset: this.name,
      kind: 'computed',
      by,
      claim,
      clock,
    });
  }

  override failureType(error: unknown) {
    return this.into.failureType(error);
  }

  override async refresh({
    clock,
    signal,
    trigger,
  }: {
    readonly clock: PipelineClock;
    readonly signal?: AbortSignal;
    readonly trigger: RefreshTrigger;
  }): Promise<void> {
    using database = open(this.into.path, { timeout: 30_000 });
    const status = new SQLiteDerivedStatus(
      database,
      this.name,
      'computed',
      clock,
      trigger.claim,
    );
    const table = quoteIdentifier(this.name);
    await status.record(
      async () => {
        let counts: { readonly inputs: number; readonly computed: number };
        try {
          counts = transaction(
            database,
            () => {
              // Throws once a run with another definition took the dataset.
              holdClaim(database, trigger.claim);
              database.exec(
                `CREATE TABLE IF NOT EXISTS ${table} ("word" TEXT PRIMARY KEY, "notes" INTEGER NOT NULL) STRICT`,
              );
              const notes = database
                .prepare(
                  `SELECT "text" FROM ${quoteIdentifier(this.#from.name)}`,
                )
                .all();
              const words = new Map<string, number>();
              for (const { text } of notes)
                for (const word of new Set(
                  String(text)
                    .toLowerCase()
                    .match(/\p{L}+/gu),
                ))
                  words.set(word, (words.get(word) ?? 0) + 1);
              const upsert = database.prepare(
                `INSERT INTO ${table} ("word", "notes") VALUES (?, ?) ON CONFLICT ("word") DO UPDATE SET "notes" = excluded."notes" WHERE "notes" IS NOT excluded."notes"`,
              );
              for (const [word, count] of words) upsert.run(word, count);
              const remove = database.prepare(
                `DELETE FROM ${table} WHERE "word" = ?`,
              );
              for (const { word } of database
                .prepare(`SELECT "word" FROM ${table}`)
                .all())
                if (!words.has(String(word))) remove.run(String(word));
              return { inputs: notes.length, computed: words.size };
            },
            { mode: 'immediate' },
          );
        } catch (error) {
          // The copy makes its table in its first commit; until then, wait.
          if (
            Error.isError(error) &&
            /^no such table: (?:main\.)?(.+)$/
              .exec(error.message)?.[1]
              ?.toLowerCase() === this.#from.name.toLowerCase()
          ) {
            // The counts that stay can be of another definition.
            if (trigger.kind !== 'clear') trigger.leavesForeignRow();
            await status.waiting();
            return;
          }
          throw error;
        }
        await status.current({
          ...counts,
          empty: 0,
          failed: 0,
          pending: 0,
          rule: null,
        });
      },
      { signal },
    );
  }
}

let notes = [
  { id: 'n1', text: 'Buy milk and bread.' },
  { id: 'n2', text: 'Bread for the picnic.' },
  { id: 'n3', text: 'Call the bank.' },
];
const source = new IterableSource({
  identity: 'notes',
  streams: {
    notes: {
      description: 'Each note that the host holds now.',
      jsonSchema: {
        type: 'object',
        description: 'A note.',
        properties: {
          id: { type: 'string', description: 'Id of the note.' },
          text: { type: 'string', description: 'Text of the note.' },
        },
        required: ['id', 'text'],
      },
      primaryKey: ['id'],
      deletions: 'closed-world',
      snapshot: () => notes,
    },
  },
});

const directory = await mkdtemp(join(tmpdir(), 'word-counts-'));
try {
  const sqlite = new SQLiteDestination({
    path: join(directory, 'notes.sqlite'),
  });
  // The host applies the warehouse declaration before the first pass.
  {
    using database = open(sqlite.path);
    warehouse.apply(database, { rows: 'keep' });
  }
  const table = sqlite.table('notes');
  const connection = new Connection({
    name: 'notes',
    source,
    destination: sqlite,
    steps: [
      new Copy(source.streams.notes, table, {
        syncMode: 'full_refresh',
        destinationSyncMode: 'overwrite_dedup',
      }),
    ],
  });
  const pipeline = new Pipeline({
    history: new SQLiteSyncHistory(),
    clock: globalThis,
    connections: [connection],
    derived: [
      new WordCounts({ into: sqlite, name: 'word_counts', from: table }),
    ],
    admission: new SemaphoreSlim(1),
  });

  const show = (label: string) => {
    using database = open(sqlite.path, { readOnly: true });
    const words = database
      .prepare(
        'SELECT word, notes FROM word_counts WHERE notes > 1 OR word IN (?, ?) ORDER BY word',
      )
      .all('bank', 'cheese')
      .map((row) => ({ ...row }));
    const status = database
      .prepare(
        'SELECT dataset, kind, state, inputs, computed, error FROM derived_status',
      )
      .get();
    console.log(label, words, { ...status });
    const { complete, datasets } = readDerivedStatus(sqlite.path, {
      of: ['word_counts'],
    });
    for (const { dataset, reads } of datasets)
      console.log(dataset, 'reads', reads, 'complete', complete);
  };

  await pipeline.run();
  show('first');

  // The host changes one note and stops holding another.
  notes = [
    { id: 'n1', text: 'Buy milk, bread and cheese.' },
    { id: 'n2', text: 'Bread for the picnic.' },
  ];
  await pipeline.run();
  show('second');

  // A dataset that has the name of the copy's table is refused before the
  // pipeline reads.
  const clash = new Pipeline({
    history: new SQLiteSyncHistory(),
    clock: globalThis,
    connections: [connection],
    derived: [new WordCounts({ into: sqlite, name: 'notes', from: table })],
    admission: new SemaphoreSlim(1),
  });
  await clash.run().catch((error: unknown) => {
    console.log('refused', String(error));
  });
} finally {
  await rm(directory, { recursive: true, force: true });
}
```

Output:

```
first [
  { word: 'bank', notes: 1 },
  { word: 'bread', notes: 2 },
  { word: 'the', notes: 2 }
] {
  dataset: 'word_counts',
  kind: 'computed',
  state: 'current',
  inputs: 3,
  computed: 9,
  error: null
}
word_counts reads [ 'notes' ] complete true
second [ { word: 'bread', notes: 2 }, { word: 'cheese', notes: 1 } ] {
  dataset: 'word_counts',
  kind: 'computed',
  state: 'current',
  inputs: 2,
  computed: 8,
  error: null
}
word_counts reads [ 'notes' ] complete true
refused TypeError: Word counts notes has the name of a table that a copy makes
```

## Why it works

- **The pipeline owns when, and the dataset owns how.** The pipeline calls `refresh` in the background after each commit of a copy, and one more time after the passes of a run ([ADR 0017](../adr/0017-each-commit-asks-for-a-refresh.md), [ADR 0002](../adr/0002-a-run-refreshes-its-derived-data-also-when-copies-failed.md)). `refresh` only brings the data in step with what the copies committed, so it is safe to repeat (`packages/elt/src/core/derived-dataset.ts`).
- **The refresh reads only what committed.** Each commit of a copy is one write transaction of the SQLite file ([Locks and commits](../../../destinations/sqlite/README.md#locks-and-commits) in elt-sqlite). The refresh opens its own connection, and SQLite shows that connection only committed rows. The `immediate` transaction takes the write lock before it reads, so no commit of a copy comes between the read of the notes and the write of the counts. A reader sees the counts of one refresh or of the next, never a part of one. The keyword index of [`@eltjs/vectorizer`](../../../vectorizer/src/sqlite/keyword-index.ts) does the same.
- **The output is not one row for each key.** `refresh` gets no inputs and no keys from the pipeline. It reads all of the notes, and it decides which rows its own table has. The second run shows this: the note with `bank` is gone, so `bank` leaves the output and `the` is in one note only; `cheese` comes from the changed note.
- **The dataset writes its own row of `derived_status`.** `SQLiteDerivedStatus` writes the row, with the kind `'computed'`, and readers see it in the view `derived_status`. `inputs` and `computed` are the counts that the refresh gives: 3 notes and 9 words, then 2 notes and 8 words.
- **The pipeline owns the order.** It asks each dataset what it reads, and refreshes a dataset after the ones that it reads ([ADR 0060](../adr/0060-the-pipeline-orders-its-derived-datasets-by-what-they-read.md)). `word_counts` reads the table of a copy only, so it follows no other dataset.
- **The pipeline records what the dataset is made from.** It takes the answer of `reads` and the text of `definition()`, and writes them for `word_counts` in `_elt_derived_lineage`. `readDerivedStatus` with `of` gives them, so a host learns that `word_counts` reads `notes` ([ADR 0065](../adr/0065-the-pipeline-records-what-each-derived-dataset-is-made-from.md)).
- **A run of an older version writes nothing over a newer one.** When you change the text of `definition()` and start the new program while the old one runs, `holdClaim` and the status of the old one throw a `TakenError`, and its transaction rolls back ([ADR 0067](../adr/0067-the-newest-definition-takes-a-derived-dataset-and-an-older-run-writes-nothing-more-to-it.md)).
- **`validate` refuses before the pipeline reads.** The third pipeline rejects with the `TypeError` of `validate`, and no copy runs.

## Things to know

- **The host applies the warehouse declaration before the first pass.** `warehouse.apply(database, { rows: 'keep' })` of elt-sqlite makes the fixed tables and views of the file: the commit numbering, the sync history and the catalog. The checkpoint store makes its own two tables at the first load. A load, the sync history and the refresh of a view or computed dataset only check them, and throw `SchemaDriftError` when one is missing or stale ([elt-sqlite](../../../destinations/sqlite/README.md#checkpoints)).
- **A table that is not there yet is no failure.** The copy makes its table in its first commit. Until then, the read fails with `no such table`, and the dataset writes `waiting()`. When the table is gone later, the counts stay. They can be of another definition, so `leavesForeignRow()` makes the pipeline record no fingerprint of `word_counts`. The keyword index waits for its parts table in the same way.
- **Any other error is a dataset failure.** Throw it: `record` writes `failed` with its message and rejects with the same error. When the status cannot be written, for example on a full disk, the process warning `ELT_UNRECORDED_REFRESH` says why. The pipeline gives the error as a `DerivedDatasetError`. When `failureType` says `transient`, for example a file that another writer held past the busy timeout, the run and the watch try the dataset again after a backoff; otherwise the refresh after the next pass tries it again ([ADR 0043](../adr/0043-a-transient-failure-is-retried-by-run-and-by-a-watch-and-a-system-failure-fails-at-once.md)). `record` writes nothing when `signal` aborted, because a stop is not a failure of the dataset. See [ADR 0031](../adr/0031-a-dataset-failure-fails-only-its-dataset-and-a-watch-gives-it-beside-its-passes.md).
- **`refresh` also gets `copies`, `earlier` and `trigger`.** Read the tables of the copies from `copies` when the dataset does not take them in its constructor. `earlier` holds the derived datasets that this refresh follows, so a dataset that reads one of their `relations` can wait while it is not there, as `View` of elt-sqlite does. `trigger` says what asks for the refresh: a commit, the end of the passes, or a clear. Its `claim` is the right of this run to write the dataset, which each transaction that writes checks first. Its `leavesForeignRow()`, which a clear does not have, tells the pipeline that a row of another definition may stay. `ComputedDataset` uses it to try a failed input at most once for each pass, and for `{ kind: 'clear' }` to only remove what it made of the rows that went. `word_counts` needs no test for a clear, because its refresh calls no model and keeps no history: it counts the notes that stay. See [ADR 0063](../adr/0063-a-clear-removes-what-the-derived-datasets-made-of-the-rows-it-removes.md).
- **Write only what changed.** The upsert changes a row only when its count is different, and the delete removes only the words that are gone. A refresh makes again only what changed, as the glossary says for [Refresh](../../CONTEXT.md).
- **The commits of this dataset take no commit number.** elt-sqlite does not export its load in `_elt_loads`; only its own `ComputedDataset` makes one (`packages/destinations/sqlite/src/computed-dataset.ts`). Thus a [position](../../../destinations/sqlite/README.md#commit-numbers-and-positions) of the file numbers no commit of `word_counts`.
- **A Postgres kind follows the same steps** with the parts of elt-postgresql, such as `PostgresDerivedStatus`, and gives its `relations` with their schema. See the keyword index of [`@eltjs/vectorizer` for Postgres](../../../vectorizer/src/postgresql/keyword-index.ts).
- **One rule for each key is a computed dataset, and one declaration that makes many derived datasets, its members, is a composite dataset.** See [Write a rule for a computed dataset](./write-a-rule-for-a-computed-dataset.md) and [Write a composite dataset](./write-a-composite-dataset.md).
