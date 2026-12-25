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
import { UnstorableValue } from './fields/field.ts';
import {
  type Member,
  type MemberReader,
  memberReaders,
} from './fields/member.ts';
import {
  ParquetFilesChangedError,
  TakenParquetNameError,
  UnstorableParquetValueError,
} from './parquet-files-errors.ts';

// The key of a row. A Parquet file enforces no key of its own (elt ADR 0022).
const keyFields = {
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

export const primaryKey = Object.keys(keyFields);

// It counts up when the same bytes give another record.
const readerVersion = 1;

// The fields of one stream, as a discovery of its files found them.
export class StreamFields {
  readonly #stream: string;
  readonly #members: ReadonlyMap<string, Member>;
  readonly #types: ReadonlyMap<string, ParquetType>;
  readonly #partitionKeys: readonly string[];

  constructor(
    stream: string,
    { merged, clashes }: ParquetFolderColumns,
    partitionKeys: readonly string[],
  ) {
    const [clash] = clashes;
    if (clash !== undefined)
      throw new TakenParquetNameError(
        stream,
        clash,
        `its files have a column of that name, and their folders are named "${clash}=…". Rename the column or the folders`,
      );
    const names = [...merged.map(({ name }) => name), ...partitionKeys];
    const taken = names.find((name) => Object.hasOwn(keyFields, name));
    if (taken !== undefined)
      throw new TakenParquetNameError(
        stream,
        taken,
        `its files or their folders give one, and the key of a row has one. A column or a folder key named ${JSON.stringify(taken)} cannot load into this stream: rename it, or select only files without it`,
      );
    this.#stream = stream;
    this.#members = declaredMembers(merged);
    this.#types = new Map(merged.map(({ name, type }) => [name, type]));
    this.#partitionKeys = partitionKeys;
  }

  get properties(): Properties {
    return Object.fromEntries<FieldSchema>([
      ...Object.entries(keyFields),
      ...[...this.#members].map(([name, member]): [string, FieldSchema] => [
        name,
        {
          ...member.schema,
          description: `The column ${name} of the files: ${member.field.meaning}.`,
        },
      ]),
      ...this.#partitionKeys.map((key): [string, FieldSchema] => [
        key,
        {
          type: ['string', 'null'],
          description: `The text after "${key}=" in the name of a folder that has the file.`,
        },
      ]),
    ]);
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
        `the folders give it the columns ${JSON.stringify(keys)}`,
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
      hash(
        'sha256',
        JSON.stringify([
          readerVersion,
          fingerprint,
          keys,
          names.map((name) => [name, this.#types.get(name)]),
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

// How the rows of one file become records.
export class FileRows {
  // Another one when the content of the file is another, or when its columns
  // give other values because another file widened a type. A column that only
  // other files have changes nothing: it is null here, stored or not.
  readonly fingerprint: string;
  readonly #file: ParquetFolderFile;
  readonly #places: ReadonlyMap<string, number>;
  readonly #readers: ReadonlyMap<string, MemberReader>;

  constructor(
    file: ParquetFolderFile,
    columns: readonly ParquetField[],
    readers: ReadonlyMap<string, MemberReader>,
    fingerprint: string,
  ) {
    this.fingerprint = fingerprint;
    this.#file = file;
    this.#places = new Map(columns.map(({ name }, place) => [name, place]));
    this.#readers = readers;
  }

  record(row: number, values: ParquetRow): Record<string, unknown> {
    const { path, partition } = this.#file;
    return Object.fromEntries<unknown>([
      ['file', path],
      ['row', row],
      ...[...this.#readers].map(([column, read]): [string, unknown] => {
        const place = this.#places.get(column);
        const value = place === undefined ? null : (values[place] ?? null);
        try {
          return [column, read(value)];
        } catch (error) {
          if (!(error instanceof UnstorableValue)) throw error;
          throw new UnstorableParquetValueError(
            path,
            row,
            column,
            error.message,
            { cause: error.cause },
          );
        }
      }),
      ...partition,
    ]);
  }
}
