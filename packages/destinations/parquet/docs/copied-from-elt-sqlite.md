# Code copied from elt-sqlite

`src/failure-type.ts` is a copy of `packages/destinations/sqlite/src/sqlite-failure-type.ts`. The state of a lake folder is a SQLite file too ([ADR 0003](./adr/0003-the-state-of-the-folder-is-a-sqlite-file-beside-the-tables.md)), so the same SQLite and file system codes tell whose failure it is.

These are the first two places that hold this rule. Until a third one appears, mirror every fix in both files, and name both in the commit (#9655).

## Copied with no change to the code

**elt-sqlite `failureType(error)` → `src/failure-type.ts` `failureType(error)`.** Only the comments differ: they speak of a lake folder.
