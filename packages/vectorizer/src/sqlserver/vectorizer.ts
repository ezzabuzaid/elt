import {
  CompositeDataset,
  type ConfiguredCopy,
  type ConnectionCopy,
  type DerivedDataset,
  DocumentText,
} from '@eltjs/elt';
import {
  ComputedDataset,
  type DiskAnn,
  SqlServerDestination,
  SqlServerTable,
  View,
  inMarts,
  inWarehouse,
  literal,
  marts,
  quote,
  rawTable,
  sameDatabase,
  warehouseSchema,
} from '@eltjs/elt-sqlserver';
import { Embedding } from '@eltjs/embedding';

import { copiesInto } from '../copies.ts';
import { refuseUndeclaredColumns } from '../declared-columns.ts';
import {
  type ChunkingOptions,
  type EmbeddingOptions,
  type Loading,
  type SourceKey,
  keyColumns,
  refuseColumns,
} from '../options.ts';
import { passageRule } from '../passage-rules.ts';
import { FormerViews } from './former-views.ts';
import { PassageVectors } from './passage-vectors.ts';
import { Passages, mostIdCharacters } from './passages.ts';

// Where the source rows are: the target of a copy in the database into, or a
// View, which names its own database, so no second database can disagree
// with it.
type Origin =
  | { readonly into: SqlServerDestination; readonly from: SqlServerTable }
  | { readonly from: View };

// The relations of the contract, in the option shapes of the SQL Server
// store, vectors and keyword index of @zukhruf/retrieval:
// SqlServerPassageStore({ queryable, schema, passages }),
// SqlServerPassageVectors({ store, table: vectors }), which the search of
// SqlServerEmbeddingRetriever reads, and SqlServerKeywordIndex({ store,
// ...index }), which the matching of SqlServerKeywordRetriever is bound to.
// The full-text index sits on the passages table, so index.table is the
// passages, and a keyword search joins its matches to the table they come
// from.
export type SqlServerContract = {
  readonly schema: string;
  readonly passages: string;
  readonly vectors: string;
  readonly index: { readonly table: string };
};

// The columns of the passages of @zukhruf/retrieval on SQL Server, which no
// metadata column may take (its ADR 0001).
const contractColumns = [
  'id',
  'source',
  'seq',
  'start',
  'end',
  'text',
] as const;

// The collation of every passage id and source that the views compare:
// UTF-16 code units, so a and A are two sources under a case-insensitive
// database, as elt keeps them apart (elt-sqlserver ADR 0004).
const binary = 'COLLATE Latin1_General_100_BIN2';

// The language of the keyword index when the host names none: English, the
// LCID 1033, as the Postgres vectorizer reads English when it names none.
const english = 1033;

// One declaration that keeps the passage contract of @zukhruf/retrieval in
// step with what a pipeline loads into one SQL Server database: the passages
// of each source row with its metadata, the vector of each passage with the
// identity of its model, and a keyword index of the passages, a full-text
// index (ADR 0001). Each relation is a member that the pipeline refreshes in
// order, so a member's failure fails only the vectorizer (elt ADR 0034). The
// passages and the passage vectors are base tables in marts keyed by passage
// id, which their members keep in step with the raw tables in _warehouse:
// the full-text index and a DiskANN index live only on a base table, and a
// search joins its matches to the passages by a seek. A reader with SELECT on
// marts reads them. A member before the others keeps no relation: it
// withdraws a view that stands at the name of either base table. Every
// relation's name starts with name.
export class Vectorizer extends CompositeDataset<SqlServerTable> {
  readonly name: string;
  readonly members: readonly [
    DerivedDataset<SqlServerTable>,
    ...DerivedDataset<SqlServerTable>[],
  ];
  readonly contract: SqlServerContract;
  // The database of the relations, which a host connects to for the store.
  readonly into: SqlServerDestination;
  readonly #from: SqlServerTable | View;
  readonly #key: SourceKey;
  readonly #loading: Loading;
  readonly #metadata: readonly string[];

  // name: the start of the name of each relation. key: the column, or
  // columns, that identify a source row. loading: what text of a row the
  // passages cut. metadata: the columns of the source row that each passage
  // gives beside its text; none when absent (Airbyte metadata_fields).
  // keywords: the LCID of the language of the full-text index, 1033
  // (English) when absent. indexing: the index of the vectors, a DiskANN
  // index (diskAnn() of elt-sqlserver), which ApproximateSearch of
  // @zukhruf/retrieval reads, or none when absent, so a search compares every
  // vector with VECTOR_DISTANCE. Only Azure SQL Database, Fabric and Azure
  // SQL Managed Instance with the Always-up-to-date policy have the DiskANN
  // index that the vectors need; SQL Server 2025 refuses it, and a refresh
  // there fails with a SqlServerSetupError.
  constructor(
    options: Origin & {
      readonly name: string;
      readonly description: string;
      readonly key: SourceKey;
      readonly loading: Loading;
      readonly chunking: ChunkingOptions;
      readonly embedding: EmbeddingOptions;
      readonly metadata?: readonly string[];
      readonly keywords?: { readonly language?: number };
      readonly indexing?: { readonly vectors: DiskAnn | 'none' };
    },
  ) {
    super();
    const { name, description, key, loading, chunking, embedding } = options;
    const metadata = options.metadata ?? [];
    refuseColumns({
      vectorizer: name,
      key,
      metadata,
      contract: contractColumns,
    });
    this.name = name;
    this.into = 'into' in options ? options.into : options.from.into;
    this.#from = options.from;
    this.#key = key;
    this.#loading = loading;
    this.#metadata = Object.freeze([...metadata]);
    const into = this.into;
    const columns = keyColumns(key);
    const source =
      options.from instanceof SqlServerTable
        ? inWarehouse(options.from.raw)
        : inMarts(options.from.name);
    const keyDescriptions = Object.fromEntries(
      columns.map((column) => [
        column,
        `The ${column} column of the key of the source row.`,
      ]),
    );
    const names = {
      text: `${name}_text`,
      documents: `${name}_documents`,
      chunks: `${name}_chunks`,
      passages: `${name}_passages`,
      passageTexts: `${name}_passage_texts`,
      embeddings: `${name}_embeddings`,
      passageVectors: `${name}_passage_vectors`,
      status: `${name}_status`,
      formerViews: `${name}_former_views`,
    };
    const rawParts = rawTable(`${names.chunks}_parts`);
    const parts = inWarehouse(rawParts);

    // The text of a stored file is the input of the chunks through a view
    // keyed by the source key, since rows can share a file (elt ADR 0027).
    // Names of files compare by their bytes (elt-sqlserver ADR 0015).
    let files: readonly [] | readonly [ComputedDataset<string>, View] = [];
    let input: SqlServerTable | View = options.from;
    if ('file' in loading) {
      const text = new ComputedDataset({
        into,
        name: names.text,
        description: `The text of each file of the vectorizer ${name}. ${description}`,
        from: [options.from],
        compute: new DocumentText({
          parser: loading.parser,
          files: loading.files,
          column: loading.file,
        }),
      });
      input = new View({
        into,
        name: names.documents,
        description: `The text of the file of each source row of the vectorizer ${name}. ${description}`,
        columns: {
          ...keyDescriptions,
          content: 'The text the parser extracted from the file.',
        },
        sql: `SELECT ${columns.map((column) => `s.${quote(column)}`).join(', ')}, t.[content] FROM ${source} AS s JOIN ${inMarts(names.text)} AS t ON t.[ref] ${binary} = s.${quote(loading.file)} ${binary} WHERE t.[status] = N'computed'`,
      });
      files = [text, input];
    }
    const chunks = new ComputedDataset({
      into,
      name: names.chunks,
      description: `The passages of the vectorizer ${name}, one row for each source row. ${description}`,
      from: [input],
      // A passage id is the key of the keyword index, NVARCHAR(450), so an
      // input with a longer id is a rule failure of its own.
      compute: passageRule({
        key,
        fields: 'columns' in loading ? loading.columns : ['content'],
        chunking,
        maxIdLength: mostIdCharacters,
      }),
    });
    // The source joins as text, in binary: the source of a passage is the
    // text of the key value as the destination reads it back.
    const keyText = (column: string) =>
      `CONVERT(NVARCHAR(MAX), s.${quote(column)}) ${binary}`;
    const join =
      typeof key === 'string'
        ? `${keyText(key)} = p.[source] ${binary}`
        : columns
            .map(
              (column, index) =>
                `${keyText(column)} = JSON_VALUE(p.[source], '$[${index}]') ${binary}`,
            )
            .join(' AND ');
    const sourceName =
      options.from instanceof SqlServerTable
        ? `${warehouseSchema}.${options.from.raw}`
        : options.from.qualifiedName;
    const passages = new Passages({
      into,
      name: names.passages,
      parts: rawParts,
      source,
      sourceName,
      join,
      metadata,
      language: options.keywords?.language ?? english,
    });
    // The text of each passage by its id, the id of the passages table. The
    // embeddings are keyed by passage id, and a refresh takes the stored
    // vector of an identical text and rule for another passage (elt ADR
    // 0039), so a text that passages share is embedded once.
    const passageTexts = new View({
      into,
      name: names.passageTexts,
      description: `The text of each passage of the vectorizer ${name}, by its id. ${description}`,
      columns: {
        id: 'The id of the passage: its source, a colon and its seq.',
        text: 'The text of the passage.',
      },
      sql: `SELECT CONCAT([source], N':', [seq]) ${binary} AS [id], [text] FROM ${parts}`,
    });
    const embeddings = new ComputedDataset({
      into,
      name: names.embeddings,
      description: `The vector of each passage of the vectorizer ${name}. ${description}`,
      from: [passageTexts],
      compute: new Embedding({ ...embedding, key: 'id', fields: ['text'] }),
    });
    const passageVectors = new PassageVectors({
      into,
      name: names.passageVectors,
      embeddings: rawTable(names.embeddings),
      dimensions: embedding.dimensions,
      build: options.indexing?.vectors ?? 'none',
    });
    const leaves = [
      ...files,
      chunks,
      passages,
      passageTexts,
      embeddings,
      passageVectors,
    ] as const;
    // With no files, the text member is no member: the counts read 0.
    const [text] = files;
    const fileText = text ? literal(text.qualifiedName) : 'NULL';
    const status = new View({
      into,
      name: names.status,
      description: `How far the relations of the vectorizer ${name} are in step with their source. ${description}`,
      columns: {
        state:
          'failed when a relation failed, skipped when one was not refreshed because a dataset that it reads failed, waiting when one waits for its input, refreshing when one refreshes, else current.',
        as_of:
          'The earliest as_of of the relations: the data that every relation holds. NULL until each holds some.',
        pending_sources: 'The source rows that wait for their passages.',
        pending_vectors: 'The passages that wait for their vectors.',
        failed_sources:
          'The source rows whose passages failed: a search finds none of their passages until a refresh cuts them.',
        failed_vectors:
          'The passages whose vectors failed: a search by meaning misses them until a refresh embeds them.',
        pending_files:
          'The stored files that wait for their text. 0 when the vectorizer loads columns.',
        failed_files:
          'The stored files whose text failed: no search finds the source rows of a file until a refresh reads it. 0 when the vectorizer loads columns.',
      },
      sql: `WITH [members] ([dataset]) AS (SELECT [dataset] FROM (VALUES ${leaves
        .map((member) => `(${literal(member.qualifiedName)})`)
        .join(
          ', ',
        )}) AS v ([dataset])), [rows] AS (SELECT m.[dataset], COALESCE(d.[state], N'waiting') AS [state], d.[as_of], COALESCE(d.[pending], 0) AS [pending], COALESCE(d.[failed], 0) AS [failed] FROM [members] AS m LEFT JOIN ${inWarehouse('derived_status')} AS d ON d.[dataset] = m.[dataset]) SELECT CASE MAX(CASE [state] WHEN N'failed' THEN 4 WHEN N'skipped' THEN 3 WHEN N'waiting' THEN 2 WHEN N'refreshing' THEN 1 ELSE 0 END) WHEN 4 THEN N'failed' WHEN 3 THEN N'skipped' WHEN 2 THEN N'waiting' WHEN 1 THEN N'refreshing' ELSE N'current' END AS [state], CASE WHEN COUNT([as_of]) = COUNT(*) THEN MIN([as_of]) END AS [as_of], (SELECT [pending] FROM [rows] WHERE [dataset] = ${literal(chunks.qualifiedName)}) AS [pending_sources], (SELECT [pending] FROM [rows] WHERE [dataset] = ${literal(embeddings.qualifiedName)}) AS [pending_vectors], (SELECT [failed] FROM [rows] WHERE [dataset] = ${literal(chunks.qualifiedName)}) AS [failed_sources], (SELECT [failed] FROM [rows] WHERE [dataset] = ${literal(embeddings.qualifiedName)}) AS [failed_vectors], COALESCE((SELECT [pending] FROM [rows] WHERE [dataset] = ${fileText}), 0) AS [pending_files], COALESCE((SELECT [failed] FROM [rows] WHERE [dataset] = ${fileText}), 0) AS [failed_files] FROM [rows]`,
    });
    // First, so no member meets a view of the host at the name of a base
    // table, nor a view over the relations of the chunks that it remakes.
    const formerViews = new FormerViews({
      into,
      name: names.formerViews,
      tables: [names.passages, names.passageVectors],
      sourceName,
    });
    this.members = Object.freeze([formerViews, ...leaves, status]);
    this.contract = Object.freeze({
      schema: marts,
      passages: names.passages,
      vectors: names.passageVectors,
      index: Object.freeze({ table: names.passages }),
    });
    Object.freeze(this);
  }

  // A source table must be one that a copy loads into the database of the
  // vectorizer, and the copy's stream must declare each column that the
  // vectorizer reads, once a run knows that stream. A View's columns are its
  // own SQL's, so its first refresh tells, as for any view.
  override validate({
    copies,
    configured,
  }: {
    readonly copies: readonly ConnectionCopy<SqlServerTable>[];
    readonly configured: readonly ConfiguredCopy<SqlServerTable>[];
  }): void {
    const from = this.#from;
    if (!(from instanceof SqlServerTable)) return;
    refuseUndeclaredColumns({
      vectorizer: this.name,
      from,
      copies: copiesInto(copies, (destination) =>
        sameDatabase(destination, this.into),
      ),
      destination: 'its database',
      configured,
      key: this.#key,
      metadata: this.#metadata,
      loading: this.#loading,
    });
  }
}
