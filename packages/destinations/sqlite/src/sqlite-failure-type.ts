import { SchemaDriftError } from '@zukhruf/schema-drift';
import {
  SQLITE_BUSY,
  UnavailableError,
  sqliteResultCode,
} from '@zukhruf/sqlite-open';

import type { FailureType } from '@eltjs/elt';

// SQLite's READONLY (8), a file that this process may not write, and NOTADB
// (26), a file at the path that is not a database: a person must change the
// file or the path.
const sqliteCodes = new Set([8, 26]);

// The codes of the file system for a folder that this process may not write
// (EACCES, EPERM) or that is on a read-only file system (EROFS), such as the
// folder of the locks beside a checkpoint file.
const fileSystemCodes = new Set(['EACCES', 'EPERM', 'EROFS']);

// What kind of failure an error of a SQLite file that the destination or the
// checkpoint store writes is: config for a file that cannot be opened, which
// @zukhruf/sqlite-open gives as an UnavailableError, and for an error with
// one of sqliteCodes or fileSystemCodes, and for a store whose tables the host
// has not applied (SchemaDriftError); transient for SQLite's BUSY (5), with
// each extended code, a file that another connection kept locked for longer
// than the busy timeout, since the lock ends with the other writer; system for
// every other error, LOCKED (6) included: without a shared cache SQLite gives
// it only for a conflict inside one connection, such as a DROP of a table
// that a statement of the same connection still reads, a bug that no later
// try heals. A dataset that writes a SQLite file of its own classifies its
// errors with it, as sqliteFailureType.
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
