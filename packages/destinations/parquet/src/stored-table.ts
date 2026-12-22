import { TargetOwnedError } from '@eltjs/elt';

import type { FileLog } from './file-log.ts';
import type { LakeFolder } from './lake-folder.ts';
import type { ParquetTable } from './parquet-table.ts';
import { fileNumber } from './table-files.ts';

// The copy that committed to a table, also when it had no rows for it. folder
// is the name that the table folder has on the disk: Linux tells two names
// that differ in case apart, and one location names both.
type Owner = {
  readonly writer: string;
  readonly folder: string;
  // Whether a commit gave the table a file.
  readonly hasFiles: boolean;
};

// A table as its files and the state say it is now. Read it in a transaction
// of the state, which every rename of a draft takes too.
export class StoredTable {
  readonly folder: string;
  readonly files: readonly string[];
  // Whether the table has a file, or a finished draft that will become one.
  readonly holdsRows: boolean;
  // Whether a commit gave it a file, also when a person removed it since.
  readonly hadFiles: boolean;
  // The number of its last file.
  readonly last: number;
  readonly #name: string;
  readonly #writer: string | undefined;

  constructor(
    lake: LakeFolder,
    log: FileLog,
    table: ParquetTable,
    { owner, last }: { owner: Owner | undefined; last: number },
  ) {
    const folder = owner?.folder ?? table.name;
    this.files = lake.files(folder);
    this.holdsRows =
      this.files.length > 0 ||
      log.pending(table.location).some((draft) => lake.loads.holds(draft));
    this.hadFiles = this.holdsRows || owner?.hasFiles === true;
    this.folder = this.holdsRows ? folder : table.name;
    this.last = this.files.reduce(
      (last, file) => Math.max(last, fileNumber(file) ?? 0),
      last,
    );
    this.#name = table.name;
    // Nothing that the owner wrote remains once a person removed the files.
    this.#writer = this.removed ? undefined : owner?.writer;
  }

  // Whether a person removed the files that commits gave the table.
  get removed(): boolean {
    return this.hadFiles && !this.holdsRows;
  }

  // Whether nobody owns the table: no copy committed to it since the last
  // clear, or a person removed its files.
  get fresh(): boolean {
    return this.#writer === undefined;
  }

  // Refuses a writer that does not own the table.
  refuse(writer: string): void {
    if (this.#writer !== undefined && this.#writer !== writer)
      throw new TargetOwnedError(this.#name, this.#writer, writer);
  }
}
