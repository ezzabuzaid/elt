import { hash } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';

import type {
  ParquetField,
  ParquetRow,
  ParquetType,
} from '@eltjs/codec-parquet';
import type { FieldSchema, Properties } from '@eltjs/elt';
import type {
  OpenParquetFolderFile,
  ParquetFolderColumns,
  ParquetFolderFile,
} from '@eltjs/sdk-parquet-files';

import { declaredMembers } from './declared-member.ts';
import { FieldNames } from './field-names.ts';
import { UnstorableValue } from './fields/field.ts';
import {
  type Member,
  type MemberReader,
  memberReaders,
} from './fields/member.ts';
import {
  ParquetFilesChangedError,
  UnstorableParquetValueError,
} from './parquet-files-errors.ts';
import type { ParquetTable } from './parquet-table.ts';

// The key of a row, after the partition keys that its table has in the key. A
// Parquet file enforces no key of its own (elt ADR 0022).
const rowFields = {
  file: {
    type: 'string',
    description:
      'The path of the file that has the row, below the folder of the source, with / between the names. A file that moves gets new rows.',
  },
  row: {
    type: 'integer',
    minimum: 0,
    description:
      'The place of the row in its file, from 0. It is another one after a rewrite that puts a row before it.',
  },
} as const satisfies Properties;

// It counts up when the same bytes give another record.
const readerVersion = 1;

// The fields of one stream, as a discovery of its files found them.
export class StreamFields {
  readonly #stream: string;
  readonly #table: ParquetTable;
  readonly #members: ReadonlyMap<string, Member>;
  readonly #types: ReadonlyMap<string, ParquetType>;
  readonly #partitionKeys: readonly string[];
  readonly #names: FieldNames;
  readonly #comments: ReadonlyMap<string, string>;

  constructor(
    stream: string,
    table: ParquetTable,
    { merged, byFile }: ParquetFolderColumns,
    partitionKeys: readonly string[],
  ) {
    this.#stream = stream;
    this.#table = table;
    this.#members = declaredMembers(merged);
    this.#types = new Map(merged.map(({ name, type }) => [name, type]));
    this.#partitionKeys = partitionKeys;
    this.#names = new FieldNames({
      ofRow: Object.keys(rowFields),
      partitionKeys,
      columns: merged.map(({ name }) => name),
    });
    this.#comments = table.columnComments([...byFile.values()]);
  }

  get primaryKey(): readonly string[] {
    return [
      ...this.#table.keyPartitions.map((key) => this.#names.ofPartition(key)),
      ...Object.keys(rowFields),
    ];
  }

  get properties(): Properties {
    const { keyPartitions } = this.#table;
    const partition = (key: string): [string, FieldSchema] => [
      this.#names.ofPartition(key),
      this.#table.partitionField(key),
    ];
    return Object.fromEntries<FieldSchema>([
      ...keyPartitions.map(partition),
      ...Object.entries(rowFields),
      ...[...this.#members].map(([name, member]): [string, FieldSchema] => [
        this.#names.ofColumn(name),
        {
          ...member.schema,
          description: this.#describe(name, member),
        },
      ]),
      ...this.#partitionKeys
        .filter((key) => !keyPartitions.includes(key))
        .map(partition),
    ]);
  }

  #describe(name: string, { field }: Member): string {
    const typed = `The column ${name} of the files: ${field.meaning}.`;
    const comment = this.#comments.get(name);
    return comment === undefined ? typed : `${typed} ${storableText(comment)}`;
  }

  // The rows of an open file. Throws a ParquetFilesChangedError for a file with
  // a value that the fields do not describe.
  rows(
    file: ParquetFolderFile,
    { fingerprint, parquet: { columns } }: OpenParquetFolderFile,
  ): FileRows {
    const keys = [...file.partition.keys()];
    if (!isDeepStrictEqual(keys, this.#partitionKeys))
      throw this.#changed(
        file,
        `it has the partition keys ${JSON.stringify(keys)}`,
      );
    const names = columns.map(({ name }) => name);
    const readers =
      new Set(names).size === names.length
        ? memberReaders(this.#members, columns)
        : undefined;
    if (readers === undefined)
      throw this.#changed(file, 'its columns are not those of the stream');
    return new FileRows(
      file,
      columns,
      readers,
      this.#names,
      hash(
        'sha256',
        JSON.stringify([
          readerVersion,
          fingerprint,
          keys.map((key) => this.#names.ofPartition(key)),
          names.map((name) => [
            this.#names.ofColumn(name),
            this.#types.get(name),
          ]),
        ]),
        'base64url',
      ),
    );
  }

  #changed(file: ParquetFolderFile, change: string): ParquetFilesChangedError {
    return new ParquetFilesChangedError(
      this.#stream,
      `${JSON.stringify(file.path)} is new or another one, and ${change}`,
    );
  }
}

// elt refuses a description with a NUL or a lone surrogate. The comment comes from
// whoever wrote the files, and a text that only describes must stop no load.
function storableText(comment: string): string {
  return comment.toWellFormed().replaceAll('\0', '\uFFFD');
}

// Where the rows of one file have the value of a column of the stream.
interface Cell {
  readonly column: string;
  readonly field: string;
  // Undefined for a file that does not have the column.
  readonly place: number | undefined;
  readonly read: MemberReader;
}

// How the rows of one file become records.
export class FileRows {
  // Another one when the content of the file is another, or when its columns
  // give other fields because another file widened a type or has a column with
  // the name that one of them got. A column that only other files have changes
  // nothing: it is null here, stored or not.
  readonly fingerprint: string;
  readonly #path: string;
  readonly #cells: readonly Cell[];
  readonly #partition: readonly (readonly [string, string | null])[];

  constructor(
    { path, partition }: ParquetFolderFile,
    columns: readonly ParquetField[],
    readers: ReadonlyMap<string, MemberReader>,
    names: FieldNames,
    fingerprint: string,
  ) {
    const places = new Map(columns.map(({ name }, place) => [name, place]));
    this.fingerprint = fingerprint;
    this.#path = path;
    this.#cells = Array.from(readers, ([column, read]) => ({
      column,
      field: names.ofColumn(column),
      place: places.get(column),
      read,
    }));
    this.#partition = Array.from(partition, ([key, value]) => [
      names.ofPartition(key),
      value,
    ]);
  }

  record(row: number, values: ParquetRow): Record<string, unknown> {
    return Object.fromEntries<unknown>([
      ['file', this.#path],
      ['row', row],
      ...this.#cells.map((cell): [string, unknown] => {
        const { column, field, place, read } = cell;
        const value = place === undefined ? null : (values[place] ?? null);
        try {
          return [field, read(value)];
        } catch (error) {
          if (!(error instanceof UnstorableValue)) throw error;
          throw new UnstorableParquetValueError(
            this.#path,
            row,
            column,
            error.message,
            { cause: error.cause },
          );
        }
      }),
      ...this.#partition,
    ]);
  }
}
