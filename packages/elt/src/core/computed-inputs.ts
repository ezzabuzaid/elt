import type { DatabaseSync, StatementSync } from 'node:sqlite';
import { deserialize, serialize } from 'node:v8';

import { open } from '@zukhruf/sqlite-open';

import type { LoadedRow } from './rule.ts';

// Gives take each row of each relation that a computed dataset reads, in the
// order of its relations, with the columns of the row that the rule reads.
// Gives false, and takes no more rows, once a relation that the dataset reads
// is gone.
export type InputRows = (
  take: (row: LoadedRow<string>) => void,
) => Promise<boolean>;

// What a refresh asks of its rule to turn a loaded row into its input.
type Reads<Input> = {
  read(
    row: LoadedRow<string>,
  ): { readonly key: string; readonly input: Input } | null;
};

// The rows that one refresh read, by key, in a TEMP table of SQLite, which
// SQLite keeps in an anonymous temporary file that the system removes when the
// connection closes or the process dies (ADR 0051). The heap holds one row
// while the refresh reads, and the rows of the inputs that the rule computes
// at once. Each row is kept as V8 serializes it, so the rule reads it again
// as the relation gave it, Buffers and Dates too. A key read twice keeps its
// first row.
export class ReadInputs<Input> implements Disposable {
  readonly #rule: Reads<Input>;
  readonly #database: DatabaseSync;
  readonly #insert: StatementSync;
  readonly #byKey: StatementSync;
  readonly #inOrder: StatementSync;

  constructor(rule: Reads<Input>) {
    this.#rule = rule;
    this.#database = open(':memory:');
    this.#database.exec('PRAGMA temp_store = FILE');
    this.#database.exec(
      'CREATE TEMP TABLE inputs (key TEXT PRIMARY KEY, row BLOB NOT NULL)',
    );
    this.#insert = this.#database.prepare(
      'INSERT OR IGNORE INTO inputs (key, row) VALUES (?, ?)',
    );
    this.#byKey = this.#database.prepare(
      'SELECT row FROM inputs WHERE key = ?',
    );
    this.#inOrder = this.#database.prepare(
      'SELECT key, row FROM inputs ORDER BY rowid',
    );
  }

  // Keeps the row of each input that rows gives, in one transaction. Gives
  // false when a relation was gone, and keeps no row then.
  async fill(rows: InputRows): Promise<boolean> {
    this.#database.exec('BEGIN');
    try {
      const read = await rows((row) => {
        const input = this.#rule.read(row);
        if (input !== null) this.#insert.run(input.key, serialize(row));
      });
      this.#database.exec(read ? 'COMMIT' : 'ROLLBACK');
      return read;
    } catch (error) {
      // SQLite ends the transaction itself on some errors, as on a full disk.
      if (this.#database.isTransaction) this.#database.exec('ROLLBACK');
      throw error;
    }
  }

  // Each input, in the order the relations gave them.
  *entries(): Generator<{ readonly key: string; readonly input: Input }> {
    for (const { key, row } of this.#inOrder.iterate())
      yield { key: String(key), input: this.#input(row) };
  }

  // The input of key, which fill kept.
  input(key: string): Input {
    const found = this.#byKey.get(key);
    if (found === undefined)
      throw new TypeError(`The refresh read no input of the key ${key}`);
    return this.#input(found.row);
  }

  [Symbol.dispose](): void {
    this.#database.close();
  }

  #input(row: unknown): Input {
    if (!(row instanceof Uint8Array))
      throw new TypeError('A kept row is not the bytes that fill wrote');
    const kept: unknown = deserialize(row);
    if (typeof kept !== 'object' || kept === null)
      throw new TypeError('A kept row is not the row that fill wrote');
    const loaded: LoadedRow<string> = { ...kept };
    const input = this.#rule.read(loaded);
    // read gave an input for this row when fill kept it.
    if (input === null)
      throw new TypeError(
        'The rule read no input of a row that it read an input of before',
      );
    return input.input;
  }
}
