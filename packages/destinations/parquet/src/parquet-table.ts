import { Target } from '@eltjs/elt';

import { identifiers } from './parquet-identifiers.ts';

// The folder of the state, beside the table folders.
export const stateFolder = '_elt';

// A table folder: the Parquet files in it together are the table.
export class ParquetTable extends Target {
  // The name of the folder, under elt's naming rule.
  readonly name: string;

  constructor(name: string) {
    super();
    this.name = identifiers.reader(name);
    if (this.location === stateFolder)
      throw new TypeError(
        `A table cannot be named ${name}: the folder ${stateFolder} holds the state`,
      );
    Object.freeze(this);
  }

  // Two names that differ only in case are one folder on macOS and Windows,
  // so they are one location everywhere.
  get location(): string {
    return identifiers.key(this.name);
  }
}
