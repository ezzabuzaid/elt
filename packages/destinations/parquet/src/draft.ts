import { open, rm } from 'node:fs/promises';
import { basename } from 'node:path';

import { ParquetWriter, fileWriter } from 'hyparquet-writer';

import type { ParquetColumn } from './parquet-column.ts';
import { RowGroup } from './row-group.ts';

// A Parquet file that is being written, one row group at a time, so the
// memory of a load does not grow with the table.
export class Draft {
  readonly #path: string;
  readonly #columns: readonly ParquetColumn[];
  readonly #writer: ParquetWriter;
  #group: RowGroup;
  #rows = 0;

  constructor(path: string, columns: readonly ParquetColumn[]) {
    this.#path = path;
    this.#columns = columns;
    this.#writer = new ParquetWriter({
      writer: fileWriter(path),
      schema: [
        { name: 'root', num_children: columns.length },
        ...columns.flatMap((column) => column.elements),
      ],
    });
    this.#group = new RowGroup(columns);
  }

  get name(): string {
    return basename(this.#path);
  }

  get empty(): boolean {
    return this.#rows === 0;
  }

  async add(record: unknown): Promise<void> {
    if (record === null || typeof record !== 'object' || Array.isArray(record))
      throw new TypeError('A record must be an object');
    this.#group.add(record);
    this.#rows += 1;
    if (this.#group.full) await this.#write();
  }

  // Ends the file and puts it on the disk.
  async finish(): Promise<void> {
    if (this.#group.rows > 0) await this.#write();
    await this.#writer.finish();
    await using file = await open(this.#path, 'r+');
    await file.sync();
  }

  async remove(): Promise<void> {
    await rm(this.#path, { force: true });
  }

  async #write(): Promise<void> {
    await this.#writer.write({
      columnData: this.#group.columnData,
      rowGroupSize: this.#group.rows,
    });
    this.#group = new RowGroup(this.#columns);
  }
}
