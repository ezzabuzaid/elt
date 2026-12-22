import { SchemaDriftError } from '@zukhruf/schema-drift';
import {
  SQLITE_BUSY,
  UnavailableError,
  sqliteResultCode,
} from '@zukhruf/sqlite-open';

import type { FailureType } from '@eltjs/elt';

// Copied from packages/destinations/sqlite/src/sqlite-failure-type.ts, the
// first copy: the state of a lake folder is a SQLite file too. The rule is the
// same; only the comments differ. Mirror every fix in both files, and name
// both in the commit, until a third consumer extracts it.

// SQLite's READONLY (8), a file that this process may not write, and NOTADB
// (26), a file at the path that is not a database.
const sqliteCodes = new Set([8, 26]);

// A folder that this process may not write (EACCES, EPERM) or that is on a
// read-only file system (EROFS), such as a table folder.
const fileSystemCodes = new Set(['EACCES', 'EPERM', 'EROFS']);

// What kind of failure an error of a lake folder is: config where a person
// must change the folder or its state file, transient where another connection
// kept the state locked for longer than the busy timeout, and system for every
// other error.
export function failureType(error: unknown): FailureType {
  if (
    error instanceof UnavailableError ||
    error instanceof SchemaDriftError ||
    (Error.isError(error) &&
      (('errcode' in error &&
        typeof error.errcode === 'number' &&
        sqliteCodes.has(error.errcode)) ||
        ('code' in error &&
          typeof error.code === 'string' &&
          fileSystemCodes.has(error.code))))
  )
    return 'config';
  return sqliteResultCode(error)?.code === SQLITE_BUSY ? 'transient' : 'system';
}
