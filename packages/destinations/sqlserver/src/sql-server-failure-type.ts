import { SchemaDriftError } from '@zukhruf/schema-drift';
import {
  SqlServerAuthenticationFailedError,
  SqlServerConnectionClosedError,
  SqlServerDatabaseDoesNotExistError,
  SqlServerDatabaseNotReachableError,
  SqlServerError,
  SqlServerLockTimeoutError,
  SqlServerPermissionDeniedError,
} from '@zukhruf/sql/sqlserver';

import type { FailureType } from '@eltjs/elt';

import { SqlServerSetupError } from './sql-server-setup-error.ts';

// What kind of failure an error of the database that the destination or the
// checkpoint store writes is: config for a database that is not set up as the
// destination needs it (SqlServerSetupError), for a login that the server
// refuses (SqlServerAuthenticationFailedError) or a database it may not open
// (SqlServerDatabaseDoesNotExistError), and for a login without a permission
// (SqlServerPermissionDeniedError), as elt-postgresql calls a wrong password
// config, and for tables the host has not applied (SchemaDriftError);
// transient for a server that cannot be reached
// (SqlServerDatabaseNotReachableError), a session it ended
// (SqlServerConnectionClosedError) and an error whose number is on EF Core's
// list of transient errors, such as a deadlock (1205) or an Azure SQL
// database that is not available now (40613); system for every other error,
// such as SQL that the server refuses. A lock timeout
// (SqlServerLockTimeoutError) is system, though EF Core's list holds 1222:
// the writer sets one on the swap of a rebuilt target and on a change of a
// target's shape in place, so that a reader that holds the target defers
// either to the next run (sql-server-writer.ts).
export function failureType(error: unknown): FailureType {
  if (
    error instanceof SqlServerSetupError ||
    error instanceof SchemaDriftError ||
    error instanceof SqlServerAuthenticationFailedError ||
    error instanceof SqlServerDatabaseDoesNotExistError ||
    error instanceof SqlServerPermissionDeniedError
  )
    return 'config';
  if (error instanceof SqlServerLockTimeoutError) return 'system';
  return error instanceof SqlServerDatabaseNotReachableError ||
    error instanceof SqlServerConnectionClosedError ||
    (error instanceof SqlServerError && error.isTransient)
    ? 'transient'
    : 'system';
}
