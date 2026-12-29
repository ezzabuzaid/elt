import { hash } from 'node:crypto';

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
  type DiskAnn,
  SqlServerDerivedStatus,
  type SqlServerDestination,
  SqlServerSetupError,
  type SqlServerTable,
  TableIndexes,
  connectDestination,
  holdClaim,
  inMarts,
  inWarehouse,
  marts,
  quote,
  recordSkipped,
  sameDatabase,
  warehouseSchema,
} from '@eltjs/elt-sqlserver';

import { copiesInto } from '../copies.ts';
import { binary, mostIdCharacters, numberOf } from './passages.ts';

type DataSource = ReturnType<typeof connectDestination>;

// The most characters of a model identity: the rule identity of Embedding,
// <provider>/<model id> (<n> dimensions), which the column model keeps in a
// type that a MERGE compares, not NVARCHAR(MAX).
const mostModelCharacters = 400;

// The error of a relation that no schema has.
const invalidObject = 208;

// The errors of CREATE VECTOR INDEX on SQL Server 2025, which has only the
// preview version of the DiskANN index (#6866 probe P-B): 343 ("Unknown
// object type 'VECTOR'") with the database's PREVIEW_FEATURES off, and 42217
// (a vector index needs a clustered primary key of one INT column) with them
// on, since the passage id is NVARCHAR.
const previewVectorIndex = new Set([343, 42217]);

// The vector of each passage of a vectorizer on SQL Server: the base table
// marts.<name> keeps the id, the vector and the model identity of each
// computed row of the embeddings, and the commit that wrote it, keyed by
// passage id. A DiskANN index, which VECTOR_SEARCH of the approximate search
// of @zukhruf/retrieval reads, lives only on a base table, and a reader with
// SELECT on marts reads it there (elt-sqlserver ADR 0019), so the member keeps
// a second copy of each vector beside the embeddings in _warehouse, as the
// keyword index keeps the passages (ADR 0002). The table keeps the hash of its
// declaration as the extended property elt_declaration: another declaration,
// such as vectors of other dimensions, makes the table again, and the refill
// copies each vector with no call of the model. A refresh writes the vectors
// in one MERGE: the row of a passage whose embedding a later commit wrote, or
// whose model changed, is updated, a new one is inserted, and one with no
// computed embedding is deleted. Its indexes, a DiskANN index or none, are
// kept in place through TableIndexes, so a change of the index needs no
// refill.
export class PassageVectors extends DerivedDataset<SqlServerTable> {
  readonly name: string;
  readonly qualifiedName: string;
  readonly into: SqlServerDestination;
  readonly #table: string;
  readonly #embeddings: string;
  readonly #embeddingsName: string;
  readonly #declaration: string;
  readonly #declared: string;
  readonly #indexes: TableIndexes;
  readonly #build: DiskAnn | 'none';

  // name: the table of the vectors in marts. embeddings: the raw table of the
  // computed dataset of the embeddings in _warehouse, keyed by passage id.
  // dimensions: how many values each vector has. build: the vector index, a
  // DiskANN index or none.
  constructor({
    into,
    name,
    embeddings,
    dimensions,
    build,
  }: {
    into: SqlServerDestination;
    name: string;
    embeddings: string;
    dimensions: number;
    build: DiskAnn | 'none';
  }) {
    super();
    this.name = name;
    this.qualifiedName = `${marts}.${name}`;
    this.into = into;
    this.#table = inMarts(name);
    this.#embeddings = inWarehouse(embeddings);
    this.#embeddingsName = `${warehouseSchema}.${embeddings}`;
    this.#build = build;
    const key = quote(
      `pk_elt_${hash('sha256', this.qualifiedName).slice(0, 16)}`,
    );
    this.#declaration = `CREATE TABLE ${this.#table} ([id] NVARCHAR(${mostIdCharacters}) COLLATE ${binary} NOT NULL CONSTRAINT ${key} PRIMARY KEY, [vector] VECTOR(${dimensions}) NOT NULL, [model] NVARCHAR(${mostModelCharacters}) COLLATE ${binary} NOT NULL, [committed_in] BIGINT NOT NULL)`;
    this.#declared = hash('sha256', this.#declaration);
    this.#indexes = new TableIndexes({
      owner: `Passage vectors ${name}`,
      table: this.#table,
      columns: [
        { name: 'id', type: `nvarchar(${mostIdCharacters})` },
        { name: 'vector', type: `vector(${dimensions})` },
        { name: 'model', type: `nvarchar(${mostModelCharacters})` },
        { name: 'committed_in', type: 'bigint' },
      ],
      indexes:
        build === 'none'
          ? []
          : [{ type: 'vector', column: 'vector', metric: 'cosine', build }],
    });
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
        `Passage vectors ${this.name} needs ${this.qualifiedName}, which a copy of the pipeline makes`,
      );
  }

  override async reads({
    among,
  }: {
    readonly among: readonly DerivedDataset<SqlServerTable>[];
  }): Promise<Reads<SqlServerTable>> {
    return knownReads({
      into: this.into,
      inputs: [{ into: this.into, relations: [this.#embeddingsName] }],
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
    return this.#declared;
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
        // The embeddings have no table yet while they wait for their input, so
        // the vectors wait with them, and make nothing.
        try {
          await dataSource.query(
            `SELECT TOP (0) 1 AS [embedding] FROM ${this.#embeddings}`,
            {},
          );
        } catch (error) {
          if (!this.#missingEmbeddings(error)) throw error;
          await status.waiting();
          return;
        }
        // Two refreshes of one table take turns, so neither makes the table or
        // its index while the other makes them. The lock is the session's,
        // since a vector index is made only outside a transaction (error 574).
        // The lock ends when the refresh disposes the data source, which closes
        // the session that holds it (see Passages).
        await dataSource.query(
          `DECLARE @result int;
         EXEC @result = sp_getapplock @Resource = @resource, @LockMode = N'Exclusive', @LockOwner = N'Session', @LockTimeout = -1;
         IF @result < 0 THROW 50000, N'The lock was not granted', 1;`,
          { resource: `elt:${this.qualifiedName}` },
        );
        // Once is enough: a run that takes the dataset after this waits for the
        // lock, so it writes after this refresh.
        await holdClaim(dataSource, trigger.claim, this.qualifiedName);
        await this.#declare(dataSource);
        await this.#index(dataSource);
        const counts = await this.#write(dataSource);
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

  // Makes the table again when it does not keep the hash of this
  // declaration. Its indexes go with it, and #index makes them again.
  async #declare(dataSource: DataSource): Promise<void> {
    const [stored] = await dataSource.query(
      `SELECT CAST([value] AS nvarchar(100)) AS [declared] FROM sys.extended_properties WHERE [class] = 1 AND [major_id] = OBJECT_ID(@table) AND [minor_id] = 0 AND [name] = N'elt_declaration'`,
      { table: this.#table },
    );
    if (stored?.declared === this.#declared) return;
    await dataSource.query(`DROP TABLE IF EXISTS ${this.#table}`, {});
    await dataSource.query(this.#declaration, {});
    // Last, so a make that stopped half way is made again by the next
    // refresh. The connection sends each parameter as nvarchar(max), which
    // the sql_variant value of a property refuses (error 206), so the hash
    // goes through a variable of a fixed length.
    await dataSource.query(
      `DECLARE @value nvarchar(100) = @declared; EXEC sp_addextendedproperty @name = N'elt_declaration', @value = @value, @level0type = N'SCHEMA', @level0name = @schema, @level1type = N'TABLE', @level1name = @table`,
      { declared: this.#declared, schema: marts, table: this.name },
    );
  }

  // Brings the indexes of the table to the declared one. The index is made
  // with the table, before its rows: an index made on an empty table builds
  // its graph as the rows come, and a search gives the answers of an exact
  // one meanwhile (#6866 probe P-E). SQL Server 2025 refuses the index
  // (probe P-B), which is a setup error of the declaration.
  async #index(dataSource: DataSource): Promise<void> {
    try {
      await this.#indexes.reconcile(dataSource);
    } catch (error) {
      const number = numberOf(error);
      if (
        this.#build === 'none' ||
        typeof number !== 'number' ||
        !previewVectorIndex.has(number)
      )
        throw error;
      throw new SqlServerSetupError(
        `Passage vectors ${this.name} declare a DiskANN index, which this server refuses (error ${number}): the index of SQL Server 2025 is a preview that needs a key of one INT column and leaves its table read-only, and only Azure SQL Database, Fabric and Azure SQL Managed Instance with the Always-up-to-date policy have the version that the vectors need; declare indexing { vectors: 'none' } on this server`,
        { cause: error },
      );
    }
  }

  // Writes the vector of each passage whose embedding a later commit wrote
  // or whose model changed, adds each new one, and removes each one with no
  // computed embedding, in one MERGE, and gives the computed embeddings and
  // the vectors. The embeddings keep id and rule as NVARCHAR(MAX) in the
  // collation of the database, so each takes the binary collation of its
  // column, else the MERGE cannot compare them (error 468, probe P-A). Neither
  // is cast: a model identity longer than its column fails the MERGE with
  // error 2628, where a cast would cut it and no search would find its
  // vectors.
  async #write(
    dataSource: DataSource,
  ): Promise<{ readonly inputs: number; readonly computed: number }> {
    await dataSource.query(
      `MERGE ${this.#table} AS t
         USING (SELECT e.[id] COLLATE ${binary} AS [id], e.[vector], e.[rule] COLLATE ${binary} AS [model], e.[committed_in] FROM ${this.#embeddings} AS e WHERE e.[status] = N'computed') AS n
         ON t.[id] = n.[id]
         WHEN MATCHED AND (t.[committed_in] <> n.[committed_in] OR t.[model] <> n.[model]) THEN UPDATE SET [vector] = n.[vector], [model] = n.[model], [committed_in] = n.[committed_in]
         WHEN NOT MATCHED BY TARGET THEN INSERT ([id], [vector], [model], [committed_in]) VALUES (n.[id], n.[vector], n.[model], n.[committed_in])
         WHEN NOT MATCHED BY SOURCE THEN DELETE;`,
      {},
    );
    const [counts] = await dataSource.query(
      `SELECT (SELECT COUNT_BIG(*) FROM ${this.#embeddings} WHERE [status] = N'computed') AS [inputs], (SELECT COUNT_BIG(*) FROM ${this.#table}) AS [computed]`,
      {},
    );
    return {
      inputs: Number(counts?.inputs),
      computed: Number(counts?.computed),
    };
  }

  #missingEmbeddings(error: unknown): boolean {
    return (
      numberOf(error) === invalidObject &&
      Error.isError(error) &&
      error.message.toLowerCase() ===
        `invalid object name '${this.#embeddingsName}'.`.toLowerCase()
    );
  }
}
