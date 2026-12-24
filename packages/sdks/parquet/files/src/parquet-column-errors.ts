import { inspect } from 'node:util';

import type { ParquetType } from '@eltjs/codec-parquet';

// A type, and the file of the set that gives it.
export interface ParquetTypeInFile {
  // Relative to the root.
  readonly file: string;
  readonly type: ParquetType;
}

// Two files give one column two types, and no type holds every value of both.
export class ParquetColumnConflictError extends Error {
  override readonly name = 'ParquetColumnConflictError';
  // The names from the column down to the value whose types differ, joined by a
  // dot: `items.element.price`.
  readonly column: string;
  readonly types: readonly [ParquetTypeInFile, ParquetTypeInFile];

  constructor(
    column: string,
    types: readonly [ParquetTypeInFile, ParquetTypeInFile],
  ) {
    const [one, other] = types;
    super(
      `No type holds every value of the column ${JSON.stringify(column)}: it is ${described(one)} and ${described(other)}`,
    );
    this.column = column;
    this.types = types;
  }
}

// One file has two columns of one name, so the name does not say which of them
// the column of another file is.
export class RepeatedParquetColumnError extends Error {
  override readonly name = 'RepeatedParquetColumnError';
  readonly column: string;
  // Relative to the root.
  readonly file: string;

  constructor(column: string, file: string) {
    super(
      `${JSON.stringify(file)} has more than one column named ${JSON.stringify(column)}`,
    );
    this.column = column;
    this.file = file;
  }
}

function described({ file, type }: ParquetTypeInFile): string {
  return `${inspect(type, { breakLength: Infinity, compact: true })} in ${JSON.stringify(file)}`;
}
