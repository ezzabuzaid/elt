import { hash } from 'node:crypto';

import { poll } from '@zukhruf/async';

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
  SqlServerDerivedStatus,
  type SqlServerDestination,
  SqlServerSetupError,
  type SqlServerTable,
  connectDestination,
  holdClaim,
  inMarts,
  inWarehouse,
  literal,
  marts,
  quote,
  recordSkipped,
  sameDatabase,
  warehouseSchema,
} from '@eltjs/elt-sqlserver';

import { copiesInto } from '../copies.ts';

type DataSource = ReturnType<typeof connectDestination>;

// The collation of every passage id and source: UTF-16 code units, so a and A
// are two passages under a case-insensitive database, as @zukhruf/retrieval
// compares them.
export const binary = 'Latin1_General_100_BIN2';

// The most characters of a passage id: a full-text key holds at most 900
// bytes, and NVARCHAR keeps two bytes for each UTF-16 unit. The chunks of the
// vectorizer fail an input whose ids are longer, so no part of it reaches
// the passages.
export const mostIdCharacters = 450;

// The error of a full-text statement on a server with no Full-Text Search
// (Microsoft, "Database engine events and errors 7000 to 7999": "Full-Text
// Search is not installed, or a full-text component cannot be loaded.").
const noFullTextSearch = 7609;

// The error of a relation that no schema has.
const invalidObject = 208;

// How long the member waits between two reads of the state of the full-text
// index.
const populationPoll = 250;

export const numberOf = (error: unknown) =>
  Error.isError(error) && 'number' in error ? error.number : undefined;

// The passages of a vectorizer on SQL Server and their keyword index: the
// base table marts.<name> keeps the id, source, seq, start, end and text of
// each passage and the metadata columns of its source row, which
// @zukhruf/retrieval's SqlServerPassageStore reads, and a full-text index on
// its text, with the id as its key, which SqlServerKeywordRetriever reads
// through CONTAINSTABLE (its ADR 0004). A base table keyed by id, not a view
// that computes the id and joins the parts to the source rows, is what a
// search joins its matches to at the cost of a seek (#6866 probe P-C: the view
// cost about 1.2 s for each search). The table is in marts, so a reader with
// SELECT on marts reads it (ADR 0002). SQL Server makes a full-text catalog
// and index only outside a transaction (error 574), so the member makes them
// as statements of their own, and the table keeps the hash of its declaration
// as the extended property elt_declaration: another declaration, such as
// another language or another type of a metadata column in the source, makes
// the table and its index again, and the refill gives each passage to the new
// index. A refresh writes the passages in one MERGE, then waits until the
// index has no population running and no change waiting, so current means
// that a search finds each passage.
export class Passages extends DerivedDataset<SqlServerTable> {
  readonly name: string;
  readonly qualifiedName: string;
  readonly into: SqlServerDestination;
  readonly #table: string;
  readonly #key: string;
  readonly #parts: string;
  readonly #partsName: string;
  readonly #catalog: string;
  readonly #language: number;
  readonly #source: string;
  readonly #sourceName: string;
  readonly #join: string;
  readonly #metadata: readonly string[];

  // name: the table of the passages in marts. parts: the raw parts table of
  // the chunks in _warehouse, which keeps source, seq, start, end and text.
  // source: the relation of the source rows, s in join, quoted, and
  // sourceName its name with its schema, as an error of SQL Server gives it.
  // join: the condition that joins a part p to its source row s. metadata:
  // the columns of the source row that each passage gives beside its text.
  // language: the LCID of the word breaker of the full-text index, such as
  // 1033 for English.
  constructor({
    into,
    name,
    parts,
    source,
    sourceName,
    join,
    metadata,
    language,
  }: {
    into: SqlServerDestination;
    name: string;
    parts: string;
    source: string;
    sourceName: string;
    join: string;
    metadata: readonly string[];
    language: number;
  }) {
    super();
    if (!Number.isSafeInteger(language) || language < 0)
      throw new RangeError(
        `Keyword index ${name} needs the LCID of a language, an integer of 0 or more; it got ${language}`,
      );
    this.name = name;
    this.qualifiedName = `${marts}.${name}`;
    this.into = into;
    this.#table = inMarts(name);
    this.#key = quote(
      `pk_elt_${hash('sha256', this.qualifiedName).slice(0, 16)}`,
    );
    this.#parts = inWarehouse(parts);
    this.#partsName = `${warehouseSchema}.${parts}`;
    this.#catalog = quote(name);
    this.#language = language;
    this.#source = source;
    this.#sourceName = sourceName;
    this.#join = join;
    this.#metadata = Object.freeze([...metadata]);
    Object.freeze(this);
  }

  get relations(): readonly string[] {
    return [this.qualifiedName];
  }

  override validate({
    copies,
  }: {
    readonly copies: readonly ConnectionCopy<SqlServerTable>[];
  }): void {
    const made = copiesInto(copies, (destination) =>
      sameDatabase(destination, this.into),
    ).map(({ copy: { to } }) => `${marts}.${to.name}`.toLowerCase());
    if (made.includes(this.qualifiedName.toLowerCase()))
      throw new TypeError(
        `Passages ${this.name} needs ${this.qualifiedName}, which a copy of the pipeline makes`,
      );
  }

  override async reads({
    among,
  }: {
    readonly among: readonly DerivedDataset<SqlServerTable>[];
  }): Promise<Reads<SqlServerTable>> {
    return knownReads({
      into: this.into,
      inputs: [
        { into: this.into, relations: [this.#partsName, this.#sourceName] },
      ],
      among,
      sameStore: sameDatabase,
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
      dataset: this.qualifiedName,
      kind: 'computed',
      by,
      claim,
      clock,
    });
  }

  override async definition(): Promise<string> {
    return JSON.stringify([this.#join, this.#metadata, this.#language]);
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
    await using dataSource = connectDestination(this.into);
    const status = new SqlServerDerivedStatus(
      dataSource,
      this.qualifiedName,
      'computed',
      clock,
      trigger.claim,
    );
    await status.record(
      async () => {
        // The chunks have no parts table yet while they wait for their first
        // input, and the source is not there while it is a view that waits or a
        // table that a person dropped. The passages then wait with what they
        // made. This read comes first, since the description of the metadata
        // columns does not fail for a missing source: it gives a row with no
        // name, which would count as another declaration and drop the passages.
        try {
          await dataSource.query(
            `SELECT TOP (0) 1 AS [part] FROM ${this.#parts}; SELECT TOP (0) 1 AS [row] FROM ${this.#source}`,
            {},
          );
        } catch (error) {
          if (!this.#missingInput(error)) throw error;
          await status.waiting();
          return;
        }
        // Two refreshes of one table take turns, so neither makes the table
        // while the other makes it. The lock is the session's, since the
        // full-text statements run outside a transaction. The refresh runs one
        // call at a time, and the pool of the data source lends the connection
        // that it freed last (tarn's free.pop()), so each call runs on the
        // session that holds the lock; the lock ends when the refresh disposes
        // the data source, which closes that session.
        await dataSource.query(
          `DECLARE @result int;
         EXEC @result = sp_getapplock @Resource = @resource, @LockMode = N'Exclusive', @LockOwner = N'Session', @LockTimeout = -1;
         IF @result < 0 THROW 50000, N'The lock was not granted', 1;`,
          { resource: `elt:${this.qualifiedName}` },
        );
        // Once is enough: a run that takes the dataset after this waits for the
        // lock, so it writes after this refresh.
        await holdClaim(dataSource, trigger.claim, this.qualifiedName);
        await this.#declare(dataSource, await this.#declaration(dataSource));
        const counts = await this.#write(dataSource);
        await status.refreshing({ ...counts, empty: 0, failed: 0, pending: 0 });
        await this.#populated(dataSource, clock, signal);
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

  // The statements that make the table and its full-text index. A metadata
  // column takes the type and the collation that the source gives it, as
  // SQL Server describes them, so the passages hold the values of the source
  // rows as they are.
  async #declaration(dataSource: DataSource): Promise<readonly string[]> {
    const metadata =
      this.#metadata.length === 0
        ? []
        : await dataSource.query(
            `SELECT [name], [system_type_name] AS [type], [collation_name] AS [collation] FROM sys.dm_exec_describe_first_result_set(@sql, NULL, 0) ORDER BY [column_ordinal]`,
            {
              sql: `SELECT ${this.#metadata.map((column) => `s.${quote(column)}`).join(', ')} FROM ${this.#source} AS s`,
            },
          );
    const columns = [
      `[id] NVARCHAR(${mostIdCharacters}) COLLATE ${binary} NOT NULL CONSTRAINT ${this.#key} PRIMARY KEY`,
      `[source] NVARCHAR(${mostIdCharacters}) COLLATE ${binary} NOT NULL`,
      '[seq] INT NOT NULL',
      '[start] INT NOT NULL',
      '[end] INT NOT NULL',
      '[text] NVARCHAR(MAX) NOT NULL',
      ...metadata.map(({ name, type, collation }) => {
        const collated =
          typeof collation === 'string' ? ` COLLATE ${collation}` : '';
        return `${quote(String(name))} ${String(type)}${collated} NULL`;
      }),
    ];
    return [
      `CREATE TABLE ${this.#table} (${columns.join(', ')})`,
      `CREATE FULLTEXT INDEX ON ${this.#table} ([text] LANGUAGE ${this.#language}) KEY INDEX ${this.#key} ON ${this.#catalog} WITH STOPLIST = OFF, CHANGE_TRACKING AUTO`,
    ];
  }

  // Makes the catalog when the database has none, and the table and its
  // full-text index again when the table does not keep the hash of this
  // declaration or has no full-text index. A server with no Full-Text Search
  // makes the catalog, which is only metadata, and refuses the full-text
  // index (probed on SQL Server 2022): the member then drops the table that
  // it made just before, so it leaves no passages table.
  async #declare(
    dataSource: DataSource,
    declaration: readonly string[],
  ): Promise<void> {
    const declared = hash('sha256', declaration.join(';\n'));
    await dataSource.query(
      `IF NOT EXISTS (SELECT 1 FROM sys.fulltext_catalogs WHERE [name] = ${literal(this.name)}) CREATE FULLTEXT CATALOG ${this.#catalog}`,
      {},
    );
    const [stored] = await dataSource.query(
      `SELECT (SELECT CAST([value] AS nvarchar(100)) FROM sys.extended_properties WHERE [class] = 1 AND [major_id] = OBJECT_ID(@table) AND [minor_id] = 0 AND [name] = N'elt_declaration') AS [declared],
              (SELECT COUNT(*) FROM sys.fulltext_indexes WHERE [object_id] = OBJECT_ID(@table)) AS [indexed]`,
      { table: this.#table },
    );
    if (stored?.declared === declared && Number(stored.indexed) === 1) return;
    await dataSource.query(
      `IF EXISTS (SELECT 1 FROM sys.fulltext_indexes WHERE [object_id] = OBJECT_ID(${literal(this.#table)})) DROP FULLTEXT INDEX ON ${this.#table}`,
      {},
    );
    await dataSource.query(`DROP TABLE IF EXISTS ${this.#table}`, {});
    try {
      for (const statement of declaration)
        await dataSource.query(statement, {});
    } catch (error) {
      if (numberOf(error) !== noFullTextSearch) throw error;
      await dataSource.query(`DROP TABLE IF EXISTS ${this.#table}`, {});
      throw new SqlServerSetupError(
        `Keyword index ${this.name} needs Full-Text Search, and the server has none: install it (on Linux, the package mssql-server-fts), or use Azure SQL Database, which has it`,
        { cause: error },
      );
    }
    // Last, so a make that stopped half way is made again by the next
    // refresh. The connection sends each parameter as nvarchar(max), which
    // the sql_variant value of a property refuses (error 206), so the hash
    // goes through a variable of a fixed length, as elt-sqlserver's
    // descriptions do.
    await dataSource.query(
      `DECLARE @value nvarchar(100) = @declared; EXEC sp_addextendedproperty @name = N'elt_declaration', @value = @value, @level0type = N'SCHEMA', @level0name = @schema, @level1type = N'TABLE', @level1name = @table`,
      { declared, schema: marts, table: this.name },
    );
  }

  // Writes each passage that is new or whose offsets, text or metadata
  // changed, and removes each one that no part has, in one MERGE, and gives
  // the parts and the passages. A passage changed when its row as JSON, the
  // form in which the store of @zukhruf/retrieval reads it, differs in a code
  // unit, so a metadata value that changes only its case under a
  // case-insensitive collation is written too, and two NULLs are equal.
  async #write(
    dataSource: DataSource,
  ): Promise<{ readonly inputs: number; readonly computed: number }> {
    const values = ['start', 'end', 'text', ...this.#metadata].map(quote);
    const row = (alias: string) =>
      `(SELECT ${values.map((column) => `${alias}.${column}`).join(', ')} FOR JSON PATH, WITHOUT_ARRAY_WRAPPER, INCLUDE_NULL_VALUES) COLLATE ${binary}`;
    const columns = ['[id]', '[source]', '[seq]', ...values];
    await dataSource.query(
      `MERGE ${this.#table} AS k
         USING (SELECT CAST(CONCAT(p.[source], N':', p.[seq]) AS NVARCHAR(${mostIdCharacters})) COLLATE ${binary} AS [id], p.[source], p.[seq], p.[start], p.[end], p.[text]${this.#metadata
           .map((column) => `, s.${quote(column)}`)
           .join(
             '',
           )} FROM ${this.#parts} AS p JOIN ${this.#source} AS s ON ${this.#join}) AS n
         ON k.[id] = n.[id]
         WHEN MATCHED AND ${row('k')} <> ${row('n')} THEN UPDATE SET ${values.map((column) => `${column} = n.${column}`).join(', ')}
         WHEN NOT MATCHED BY TARGET THEN INSERT (${columns.join(', ')}) VALUES (${columns.map((column) => `n.${column}`).join(', ')})
         WHEN NOT MATCHED BY SOURCE THEN DELETE;`,
      {},
    );
    const [counts] = await dataSource.query(
      `SELECT (SELECT COUNT_BIG(*) FROM ${this.#parts}) AS [inputs], (SELECT COUNT_BIG(*) FROM ${this.#table}) AS [computed]`,
      {},
    );
    return {
      inputs: Number(counts?.inputs),
      computed: Number(counts?.computed),
    };
  }

  // Waits on the clock of the pipeline, under the signal of the refresh,
  // until the full-text index has no population running and no change
  // waiting. Both are needed: no change waits while the first population
  // still runs. OBJECTPROPERTYEX gives a sql_variant, so each is cast.
  async #populated(
    dataSource: DataSource,
    clock: PipelineClock,
    signal: AbortSignal | undefined,
  ): Promise<void> {
    await poll(
      async () => {
        const [state] = await dataSource.query(
          `SELECT CAST(OBJECTPROPERTYEX(OBJECT_ID(@table), 'TableFulltextPopulateStatus') AS INT) AS [populating],
                  CAST(OBJECTPROPERTYEX(OBJECT_ID(@table), 'TableFulltextPendingChanges') AS INT) AS [pending]`,
          { table: this.#table },
          { signal },
        );
        return Number(state?.populating) === 0 && Number(state?.pending) === 0
          ? true
          : undefined;
      },
      { interval: populationPoll, signal, clock },
    );
  }

  #missingInput(error: unknown): boolean {
    if (numberOf(error) !== invalidObject || !Error.isError(error))
      return false;
    const message = error.message.toLowerCase();
    return [this.#partsName, this.#sourceName].some(
      (name) => message === `invalid object name '${name}'.`.toLowerCase(),
    );
  }
}
