import { SchemaDriftError } from '@zukhruf/schema-drift';

import type { FailureType } from '@eltjs/elt';
import {
  SqlServerLoginError,
  SqlServerPermissionError,
  SqlServerUnavailableError,
} from '@eltjs/sdk-microsoft-sql-server';

import { SqlServerSetupError } from './sql-server-setup-error.ts';

// The numbers of the errors of SQL Server for a login without a permission
// that a statement needs: on an object (229) or a column (230), or in the
// database, such as CREATE TABLE (262).
const permissionNumbers = new Set([229, 230, 262]);

// The numbers of the errors of SQL Server that heal by themselves: a
// transaction chosen as the victim of a deadlock (1205), and a database of
// Azure SQL that is not available now (40613) or that throttles the requests
// of its service (40501).
const transientNumbers = new Set([1205, 40613, 40501]);

// The number of a server error, else undefined.
function errorNumber(error: unknown): number | undefined {
  return Error.isError(error) &&
    'number' in error &&
    typeof error.number === 'number'
    ? error.number
    : undefined;
}

// What kind of failure an error of the database that the destination or the
// checkpoint store writes is: config for a database that is not set up as the
// destination needs it (SqlServerSetupError), for a login that the server
// refuses (SqlServerLoginError: wrong credentials, a disabled login, a
// database it may not open) and for a login without a permission
// (SqlServerPermissionError, or an error with one of permissionNumbers), as
// elt-postgresql calls a wrong password config, and for tables the host has not
// applied (SchemaDriftError); transient for a server that cannot be reached
// or a session it ended (SqlServerUnavailableError) and for an error with one
// of transientNumbers; system for every other error, such as SQL that the
// server refuses. A lock timeout (SqlServerLockTimeoutError) is system: the
// writer sets one only on the swap of a rebuilt target, so that a reader that
// holds it defers the swap to the next run (sql-server-writer.ts).
export function failureType(error: unknown): FailureType {
  const number = errorNumber(error);
  if (
    error instanceof SqlServerSetupError ||
    error instanceof SchemaDriftError ||
    error instanceof SqlServerLoginError ||
    error instanceof SqlServerPermissionError ||
    (number !== undefined && permissionNumbers.has(number))
  )
    return 'config';
  return error instanceof SqlServerUnavailableError ||
    (number !== undefined && transientNumbers.has(number))
    ? 'transient'
    : 'system';
}
