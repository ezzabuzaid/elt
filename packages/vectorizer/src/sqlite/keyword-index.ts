import type { DatabaseSync } from 'node:sqlite';

import { quoteIdentifier } from '@zukhruf/sql/sqlite';
import { open } from '@zukhruf/sqlite-open';
import { transaction } from '@zukhruf/sqlite-transaction';

import {
  type Claim,
  type ConnectionCopy,
  DerivedDataset,
  type FailureType,
  type PipelineClock,
  type Reads,
  type RefreshTrigger,
  knownReads,
} from '@eltjs/elt';
import {
  SQLiteDerivedStatus,
  type SQLiteDestination,
  type SQLiteTable,
  holdClaim,
  recordSkipped,
  sameFile,
} from '@eltjs/elt-sqlite';

import { copiesInto } from '../copies.ts';

// The keyword index of the passages of a vectorizer: the table <name> keeps
// the id, source, seq and text of each passage, and the FTS5 table <index>
// indexes its text, as @zukhruf/retrieval's SqliteBM25Retriever reads it
// (its ADR 0004). Triggers keep the index in step with the table. When one
// of the table, the index and the triggers is not stored as it is declared,
// all of them are made again, and the refill fills the index through the
// insert trigger; a missing one alone is made (ADR 0002). A refresh writes
// the passages that changed and removes the ones that are gone in one
// transaction, so a reader sees the index of one refresh or of the next,
// never a part of one.
export class KeywordIndex extends DerivedDataset<SQLiteTable> {
  readonly name: string;
  // The FTS5 table, which the passages view joins by rowid.
  readonly index: string;
  readonly into: SQLiteDestination;
  readonly #parts: string;
  // Each object of the index by its name and the CREATE that makes it, which
  // SQLite keeps as its text.
  readonly #objects: readonly {
    readonly name: string;
    readonly statement: string;
  }[];

  // name: the table of the passages' keywords. index: its FTS5 table. parts:
  // the raw parts table of the chunks, which keeps source, seq and text.
  // keywords: the tokenize argument of the FTS5 table, such as 'porter
  // unicode61' or 'trigram'; SQLite's own tokenizer, unicode61, when absent.
  // It is part of the statement of the FTS5 table, so a changed tokenize
  // makes the index again.
  constructor({
    into,
    name,
    index,
    parts,
    keywords,
  }: {
    into: SQLiteDestination;
    name: string;
    index: string;
    parts: string;
    keywords?: { readonly tokenize: string };
  }) {
    super();
    this.name = name;
    this.index = index;
    this.into = into;
    this.#parts = parts;
    const table = quoteIdentifier(name);
    const fts = quoteIdentifier(index);
    const removal = `INSERT INTO ${fts} (${fts}, "rowid", "text") VALUES ('delete', old."rowid", old."text");`;
    const addition = `INSERT INTO ${fts} ("rowid", "text") VALUES (new."rowid", new."text");`;
    const literal = (text: string) => `'${text.replaceAll("'", "''")}'`;
    const tokenize =
      keywords === undefined
        ? ''
        : `, tokenize = ${literal(keywords.tokenize)}`;
    this.#objects = [
      {
        name,
        statement: `CREATE TABLE ${table} ("rowid" INTEGER PRIMARY KEY, "id" TEXT NOT NULL UNIQUE, "source" TEXT NOT NULL, "seq" INTEGER NOT NULL, "text" TEXT NOT NULL, UNIQUE ("source", "seq")) STRICT`,
      },
      {
        name: index,
        statement: `CREATE VIRTUAL TABLE ${fts} USING fts5("text", content = ${literal(name)}${tokenize})`,
      },
      {
        name: `${name}_ai`,
        statement: `CREATE TRIGGER ${quoteIdentifier(`${name}_ai`)} AFTER INSERT ON ${table} BEGIN ${addition} END`,
      },
      {
        name: `${name}_ad`,
        statement: `CREATE TRIGGER ${quoteIdentifier(`${name}_ad`)} AFTER DELETE ON ${table} BEGIN ${removal} END`,
      },
      {
        name: `${name}_au`,
        statement: `CREATE TRIGGER ${quoteIdentifier(`${name}_au`)} AFTER UPDATE ON ${table} BEGIN ${removal} ${addition} END`,
      },
    ];
    Object.freeze(this);
  }

  // The table and its FTS5 table, which one transaction makes.
  get relations(): readonly string[] {
    return [this.name, this.index];
  }

  override validate({
    copies,
  }: {
    readonly copies: readonly ConnectionCopy<SQLiteTable>[];
  }): void {
    const made = copiesInto(copies, (destination) =>
      sameFile(destination, this.into),
    )
      .flatMap(({ copy: { to } }) => [to.name, to.raw])
      .map((name) => name.toLowerCase());
    for (const name of this.relations)
      if (made.includes(name.toLowerCase()))
        throw new TypeError(
          `Keyword index ${this.name} needs ${name}, which a copy of the pipeline makes`,
        );
  }

  override async reads({
    among,
  }: {
    readonly among: readonly DerivedDataset<SQLiteTable>[];
  }): Promise<Reads<SQLiteTable>> {
    return knownReads({
      into: this.into,
      inputs: [{ into: this.into, relations: [this.#parts] }],
      among,
      sameStore: sameFile,
      key: (name) => name.toLowerCase(),
    });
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

  override async definition(): Promise<string> {
    return JSON.stringify(this.#objects.map(({ statement }) => statement));
  }

  override failureType(error: unknown): FailureType {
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
    const index = quoteIdentifier(this.index);
    const parts = quoteIdentifier(this.#parts);
    await status.record(
      async () => {
        let counts: { readonly inputs: number; readonly computed: number };
        try {
          counts = transaction(
            database,
            () => {
              holdClaim(database, trigger.claim);
              this.#make(database);
              // SQLite parses the ON CONFLICT of an INSERT of a SELECT only after
              // a WHERE.
              database
                .prepare(
                  `INSERT INTO ${table} ("id", "source", "seq", "text") SELECT p."source" || ':' || p."seq", p."source", p."seq", p."text" FROM ${parts} AS p WHERE true ON CONFLICT ("id") DO UPDATE SET "text" = excluded."text" WHERE ${table}."text" IS NOT excluded."text"`,
                )
                .run();
              database
                .prepare(
                  `DELETE FROM ${table} WHERE NOT EXISTS (SELECT 1 FROM ${parts} AS p WHERE p."source" = ${table}."source" AND p."seq" = ${table}."seq")`,
                )
                .run();
              // FTS5 keeps the words of a deleted passage in its blocks until a
              // merge drops them, and a clear leaves none.
              if (trigger.kind === 'clear')
                database.exec(
                  `INSERT INTO ${index} (${index}) VALUES ('optimize')`,
                );
              const row = database
                .prepare(
                  `SELECT (SELECT count(*) FROM ${parts}) AS "inputs", (SELECT count(*) FROM ${table}) AS "computed"`,
                )
                .get();
              return {
                inputs: Number(row?.inputs),
                computed: Number(row?.computed),
              };
            },
            { mode: 'immediate' },
          );
        } catch (error) {
          // The chunks have no parts table yet while they wait for their input,
          // so the index waits with them.
          if (!this.#missingParts(error)) throw error;
          await status.waiting();
          return;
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

  #make(database: DatabaseSync): void {
    const stored = (name: string) =>
      database
        .prepare(
          'SELECT "type", "name", "sql" FROM sqlite_schema WHERE lower("name") = lower(?)',
        )
        .get(name);
    // An index or a trigger that someone else made on a table of the index
    // goes.
    const tables = new Set(this.relations.map((name) => name.toLowerCase()));
    const declared = new Set(
      this.#objects.map(({ name }) => name.toLowerCase()),
    );
    for (const { type, name, tbl_name } of database
      .prepare(
        `SELECT "type", "name", "tbl_name" FROM sqlite_schema WHERE "type" IN ('index', 'trigger') AND "sql" IS NOT NULL`,
      )
      .all())
      if (
        tables.has(String(tbl_name).toLowerCase()) &&
        !declared.has(String(name).toLowerCase())
      )
        database.exec(
          `DROP ${String(type).toUpperCase()} ${quoteIdentifier(String(name))}`,
        );
    if (
      this.#objects.some(({ name, statement }) => {
        const found = stored(name);
        return found !== undefined && found.sql !== statement;
      })
    )
      for (const { name } of this.#objects.toReversed()) {
        const found = stored(name);
        if (found !== undefined)
          database.exec(
            `DROP ${String(found.type).toUpperCase()} ${quoteIdentifier(String(found.name))}`,
          );
      }
    for (const { name, statement } of this.#objects)
      if (stored(name) === undefined) database.exec(statement);
  }

  #missingParts(error: unknown): boolean {
    return (
      Error.isError(error) &&
      /^no such table: (?:main\.)?(.+)$/
        .exec(error.message)?.[1]
        ?.toLowerCase() === this.#parts.toLowerCase()
    );
  }
}
