import type { DatabaseSync } from 'node:sqlite';

import type { DraftFile } from './drafts-folder.ts';
import type { LakeFolder, TableFile } from './lake-folder.ts';

// A change belongs to a target, the location of a table.
type Targeted = { readonly target: string };
export type PendingFile = Targeted & TableFile & DraftFile;
export type Removal = Targeted & TableFile & { readonly id: number };

// The changes of files that commits decided, and that a crash can keep from
// happening: a write-ahead log (ADR 0002). Each change happens in a
// transaction of the state, and doing it twice does no harm. No removal takes
// the id of another, so to forget one never forgets a later one of its file.
export class FileLog {
  readonly #connection: DatabaseSync;
  readonly #lake: LakeFolder;

  constructor(connection: DatabaseSync, lake: LakeFolder) {
    this.#connection = connection;
    this.#lake = lake;
  }

  // The drafts that wait for their rename, of one table or of all. A draft
  // that was renamed stays here until the next commit or load forgets it.
  pending(target: string | null = null): readonly PendingFile[] {
    return this.#connection
      .prepare(
        'SELECT "draft", "load", "target", "folder", "file" FROM "_elt_pending" WHERE ?1 IS NULL OR "target" = ?1',
      )
      .all(target)
      .map((row) => ({
        draft: String(row.draft),
        load: String(row.load),
        target: String(row.target),
        folder: String(row.folder),
        file: String(row.file),
      }));
  }

  // The files that are no longer part of a table.
  #removals(target: string): readonly Removal[] {
    return this.#connection
      .prepare(
        'SELECT "id", "target", "folder", "file" FROM "_elt_removals" WHERE "target" = ?',
      )
      .all(target)
      .map((row) => ({
        id: Number(row.id),
        target: String(row.target),
        folder: String(row.folder),
        file: String(row.file),
      }));
  }

  // A removal of the same file of the table is forgotten, since it would take
  // the new file: every overwrite uses one name. The folder does not count:
  // two spellings of it can be one folder.
  addPending({ draft, load, target, folder, file }: PendingFile): void {
    this.#connection
      .prepare('DELETE FROM "_elt_removals" WHERE "target" = ? AND "file" = ?')
      .run(target, file);
    this.#connection
      .prepare(
        'INSERT INTO "_elt_pending" ("draft", "load", "target", "folder", "file") VALUES (?, ?, ?, ?, ?)',
      )
      .run(draft, load, target, folder, file);
  }

  addRemoval({ target, folder, file }: Omit<Removal, 'id'>): void {
    this.#connection
      .prepare(
        'INSERT INTO "_elt_removals" ("target", "folder", "file") VALUES (?, ?, ?)',
      )
      .run(target, folder, file);
  }

  // Removes the files of a table that are no longer part of it, and gives
  // them. A power loss can bring them back until their folder is synced, so
  // forget none before that. While a draft waits for its rename none goes,
  // since the draft may be what replaces them.
  remove(target: string): readonly Removal[] {
    if (this.pending(target).some((file) => this.#lake.loads.holds(file)))
      return [];
    const removals = this.#removals(target);
    for (const removal of removals) this.#lake.remove(removal);
    return removals;
  }

  forgetPending({ draft }: Pick<PendingFile, 'draft'>): void {
    this.#connection
      .prepare('DELETE FROM "_elt_pending" WHERE "draft" = ?')
      .run(draft);
  }

  forgetRemoval({ id }: Pick<Removal, 'id'>): void {
    this.#connection
      .prepare('DELETE FROM "_elt_removals" WHERE "id" = ?')
      .run(id);
  }
}
