import { hash } from 'node:crypto';
import { open } from 'node:fs/promises';

import {
  type ColumnMetaData,
  type FieldRepetitionType,
  type FileMetaData,
  type RowGroup,
  type SchemaElement,
  type SchemaTree,
  parquetMetadata,
  parquetSchema,
} from 'hyparquet';

import { isReadable } from './decompressors.ts';
import { canHaveBitPackedLevels, isReadableEncoding } from './encodings.ts';
import {
  DamagedParquetError,
  EncryptedParquetError,
  ParquetError,
  UnsupportedParquetError,
} from './errors.ts';
import { footerBytes } from './footer.ts';
import { OpenFile } from './open-file.ts';
import type { ParquetField } from './parquet-type.ts';
import { type ParquetReadOptions, ParquetRowGroup } from './row-group.ts';
import { type SchemaField, SchemaReader } from './schema.ts';
import { hasNewTimeUnit } from './time-unit.ts';

// The metadata of a writer. A key may repeat, and may have no value.
export interface ParquetKeyValue {
  readonly key: string;
  readonly value: string | null;
}

// One open Parquet file: what its footer says, and its rows, one row group at a
// time. It holds the file open until it is disposed.
export class ParquetFile implements AsyncDisposable {
  readonly path: string;
  // In the order of the file. Two columns may have one name.
  readonly columns: readonly ParquetField[];
  // In the order of the file.
  readonly rowGroups: readonly ParquetRowGroup[];
  // The rows of every group. The footer has a count of its own, which some
  // writers leave at 0.
  readonly rowCount: number;
  readonly keyValueMetadata: readonly ParquetKeyValue[];
  // The SHA-256, in base64url, of the footer: the metadata of the file, its
  // length and the magic bytes at the end. Other rows of the same sizes can have
  // the same footer, also with statistics, which give only the smallest and the
  // largest value of a column.
  readonly footerDigest: string;
  readonly #file: OpenFile;

  constructor(file: OpenFile, footer: Uint8Array) {
    const metadata = metadataIn(file.path, footer);
    refuseUnnamed(file.path, metadata);
    refuseUnreadable(file.path, metadata.row_groups);
    const columns = new SchemaReader(file.path).columns(
      parquetSchema(metadata),
    );
    this.path = file.path;
    this.columns = columns.map(({ field }) => field);
    this.rowGroups = rowGroups(
      file,
      columns,
      metadata,
      file.size - footer.length,
    );
    this.rowCount = this.rowGroups.reduce(
      (rows, group) => rows + group.rowCount,
      0,
    );
    this.keyValueMetadata = (metadata.key_value_metadata ?? []).map(
      ({ key, value = null }) => ({ key, value }),
    );
    this.footerDigest = hash('sha256', footer, 'base64url');
    this.#file = file;
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.#file.close();
  }
}

// Opens a file and reads its footer, and no row. The signal stops this and
// every later read of the file.
export async function openParquet(
  path: string,
  { signal }: ParquetReadOptions = {},
): Promise<ParquetFile> {
  await using opened = new AsyncDisposableStack();
  const handle = opened.use(await open(path));
  const { size } = await handle.stat();
  const file = new OpenFile(path, size, handle, signal);
  const footer = await footerBytes(file.buffer(), path);
  try {
    const parquet = new ParquetFile(file, footer);
    opened.move();
    return parquet;
  } catch (error) {
    if (error instanceof ParquetError) throw error;
    // hyparquet checks no field of a footer, so a damaged one fails at whatever
    // reads the field first.
    throw new DamagedParquetError(path, null, 'its footer does not decode', {
      cause: error,
    });
  }
}

function metadataIn(path: string, footer: Uint8Array): FileMetaData {
  try {
    // hyparquet turns a geometry column into an annotated one by the key-value
    // metadata of GeoParquet; the schema of the file says what it stores.
    return parquetMetadata(footer, { geoparquet: false });
  } catch (error) {
    if (hasNewTimeUnit(footer))
      throw new UnsupportedParquetError(
        path,
        'a column has a time in a unit that hyparquet does not know',
      );
    throw error;
  }
}

// The types of hyparquet say that each required field of the footer is there,
// and it checks none.
function refuseUnnamed(
  path: string,
  { schema, key_value_metadata = [] }: FileMetaData,
): void {
  const names = [
    ...schema.map(({ name }) => name),
    ...key_value_metadata.map(({ key }) => key),
  ];
  if (names.some((name) => typeof name !== 'string'))
    throw new DamagedParquetError(
      path,
      null,
      'a column or a key of its metadata has no name',
    );
}

// Refuses, before a row is read, a file that has a column chunk that this
// package cannot read.
function refuseUnreadable(path: string, groups: readonly RowGroup[]): void {
  for (const { columns } of groups)
    for (const [
      place,
      { crypto_metadata, meta_data, file_path },
    ] of columns.entries()) {
      if (crypto_metadata !== undefined)
        throw new EncryptedParquetError(
          path,
          `its column ${meta_data?.path_in_schema.join('.') ?? place}`,
        );
      if (file_path !== undefined)
        throw new UnsupportedParquetError(
          path,
          `its rows are in another file, ${file_path}`,
        );
      if (meta_data === undefined) continue;
      const { codec, encodings } = meta_data;
      if (!isReadable(codec))
        throw new UnsupportedParquetError(
          path,
          `${describeColumn(meta_data)} is compressed with ${codec}`,
        );
      if (!encodings.every(isReadableEncoding))
        throw new UnsupportedParquetError(
          path,
          `${describeColumn(meta_data)} is in an encoding that hyparquet does not decode`,
        );
    }
}

function describeColumn({ path_in_schema }: ColumnMetaData): string {
  return `its column ${path_in_schema.join('.')}`;
}

function rowGroups(
  file: OpenFile,
  columns: readonly SchemaField[],
  metadata: FileMetaData,
  dataEnd: number,
): ParquetRowGroup[] {
  const schema: SchemaElement[] = [
    { name: 'root', num_children: columns.length },
    ...columns.flatMap(({ elements }) => elements),
  ];
  const leaves = parquetSchema({ schema }).children.flatMap((column) =>
    leavesIn(column, []),
  );
  const groups: ParquetRowGroup[] = [];
  let firstRow = 0;
  for (const [index, group] of metadata.row_groups.entries()) {
    if (!isCount(group.num_rows))
      throw new DamagedParquetError(file.path, index, 'it has no row count');
    const rowGroup = new ParquetRowGroup(index, firstRow, file, columns, {
      ...metadata,
      schema,
      num_rows: group.num_rows,
      row_groups: [withLeaves(file.path, index, group, leaves, dataEnd)],
    });
    groups.push(rowGroup);
    firstRow += rowGroup.rowCount;
  }
  return groups;
}

// A column of the schema that has values of its own.
interface Leaf {
  readonly tree: SchemaTree;
  // Those of the groups above it, and its own.
  readonly repetitions: readonly (FieldRepetitionType | undefined)[];
}

function leavesIn(tree: SchemaTree, above: Leaf['repetitions']): Leaf[] {
  const repetitions = [...above, tree.element.repetition_type];
  return tree.children.length === 0
    ? [{ tree, repetitions }]
    : tree.children.flatMap((child) => leavesIn(child, repetitions));
}

// The row group with each column chunk under the leaf of the schema that
// hyparquet reads it by. The format gives the chunks in the order of the leaves.
function withLeaves(
  path: string,
  index: number,
  group: RowGroup,
  leaves: readonly Leaf[],
  dataEnd: number,
): RowGroup {
  if (group.columns.length !== leaves.length)
    throw new DamagedParquetError(
      path,
      index,
      `there are ${group.columns.length} column chunks for ${leaves.length} columns`,
    );
  return {
    ...group,
    columns: leaves.map(({ tree, repetitions }, place) => {
      const { path: path_in_schema, element } = tree;
      const chunk = group.columns[place];
      if (chunk?.meta_data === undefined || element.type === undefined)
        throw new UnsupportedParquetError(
          path,
          `column chunk ${place} of row group ${index} has no metadata`,
        );
      const { meta_data } = chunk;
      if (canHaveBitPackedLevels(meta_data.encodings, repetitions))
        throw new UnsupportedParquetError(
          path,
          `${describeColumn(meta_data)} can have its levels in BIT_PACKED, which hyparquet does not decode`,
        );
      if (!endsBeforeFooter(dataEnd, meta_data))
        throw new DamagedParquetError(
          path,
          index,
          `column chunk ${place} is not in the bytes before the footer`,
        );
      // A chunk counts each value of a row, and one for a null or an empty list.
      // hyparquet does not check it: it builds as many rows as the group counts,
      // so a count that is too high runs the memory out and ends the process.
      const { num_values: values } = meta_data;
      if (!isCount(values) || values < group.num_rows)
        throw new DamagedParquetError(
          path,
          index,
          `column chunk ${place} does not count a value for each of the ${group.num_rows} rows of the group`,
        );
      return {
        ...chunk,
        meta_data: { ...meta_data, path_in_schema, type: element.type },
      };
    }),
  };
}

// Whether a column chunk ends before the footer starts. hyparquet does not
// check it. A chunk that lacks only its offset or only its size is a TypeError
// that a caller can catch, thrown while hyparquet plans the read. For a chunk
// that lacks both, it asks for the bytes at NaN, in a promise that nothing
// awaits, so a rejection of it ends the process.
function endsBeforeFooter(
  dataEnd: number,
  {
    data_page_offset: data,
    dictionary_page_offset: dictionary = 0n,
    total_compressed_size: size,
  }: ColumnMetaData,
): boolean {
  if (!isCount(data) || !isCount(dictionary) || !isCount(size)) return false;
  // Some writers give the offset 0 for no dictionary.
  return data <= dataEnd && (dictionary || data) + size <= dataEnd;
}

function isCount(field: unknown): field is bigint {
  return typeof field === 'bigint' && field >= 0n;
}
