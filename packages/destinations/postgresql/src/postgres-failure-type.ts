import { SchemaDriftError } from '@zukhruf/schema-drift';
import {
  PostgresConnectionClosedError,
  PostgresError,
} from '@zukhruf/sql/postgres';
import postgres from 'postgres';

import type { FailureType } from '@eltjs/elt';

import { PostgresSetupError } from './postgres-setup-error.ts';

// The SQLSTATE codes of a setup that a person must change: a role without
// the privilege that a statement needs (42501), a password the server
// refuses (28P01), a role that may not log in (28000), and a database that
// is not there (3D000).
const configCodes = new Set(['42501', '28P01', '28000', '3D000']);

// The SQLSTATE codes of a failure that heals by itself: a connection that
// failed (08000, 08001, 08003, 08004, 08006, 08007 of the class 08, but not
// 08P01 protocol_violation, which a bind-parameter count that does not match
// gives, a bug), a server that ended the session as it shut down, crashed or
// could not start yet (57P01, 57P02, 57P03), a server with no free connection
// slot (53300, which postgres.js also tries again), a transaction that
// conflicted with another one (40001 serialization_failure, 40P01
// deadlock_detected). Not 55P03 lock_not_available: elt sets a lock timeout
// on the swap of a rebuilt target and on a change of a target's shape in
// place, so that a reader that holds the target defers either to the next run
// (postgres-writer.ts); a retry would rebuild or change the target again while
// the reader still holds it.
const transientCodes = new Set([
  '08000',
  '08001',
  '08003',
  '08004',
  '08006',
  '08007',
  '57P01',
  '57P02',
  '57P03',
  '53300',
  '40001',
  '40P01',
]);

// The codes that postgres.js and Node.js give a connection that was closed,
// refused, reset or timed out, a network that cannot be reached, and a host
// name that the resolver did not find (ENOTFOUND) or asked to look up again
// (EAI_AGAIN), as got's default retry.errorCodes do. A name can stop
// resolving for a while, as a Tailscale MagicDNS name does during a change
// of network. QUERY_TIMEOUT is a statement that ran out of the session's
// statement limit (statementLimit), which ends a statement whose network
// path went silent, so a later pass on a new connection succeeds (ADR 0019).
// A fetch of a cursor that ran out of it on a silent path fails with
// CONNECTION_DESTROYED. Not CONNECTION_ENDED: postgres.js gives it for a
// query on a client whose end() ran, which the host ended, so no later try on
// that client succeeds.
// https://github.com/sindresorhus/got/blob/4167819633e1f340d1279e35a9996676dcbbc35f/source/core/options.ts#L1483-L1492
const connectionCodes = new Set([
  'CONNECTION_CLOSED',
  'CONNECTION_DESTROYED',
  'CONNECT_TIMEOUT',
  'QUERY_TIMEOUT',
  'ECONNRESET',
  'ECONNREFUSED',
  'ETIMEDOUT',
  'EPIPE',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'ENOTFOUND',
  'EAI_AGAIN',
]);

// What kind of failure an error of the database that the destination or the
// checkpoint store writes is: config for a PostgresSetupError, for tables the
// host has not applied (SchemaDriftError) and for an error of the server with
// one of configCodes; transient for a connection that failed and for an error
// of the server with one of transientCodes; system for every other error,
// such as SQL that the server refuses. The checkpoint store and the
// warehouse declaration run on the port of @zukhruf/sql, which gives an error
// of its own with the error of postgres.js as its cause (mapDriverError), so
// that cause tells the failure. When a connection closes, each statement that
// was sent on it fails with a copy that postgres.js makes of the error with
// Object.create (copy in its connection.js), which Error.isError does not
// know, so the code alone tells a failed connection.
export function failureType(error: unknown): FailureType {
  if (
    error instanceof PostgresError ||
    error instanceof PostgresConnectionClosedError
  )
    return failureType(error.cause);
  if (
    error instanceof PostgresSetupError ||
    error instanceof SchemaDriftError ||
    (error instanceof postgres.PostgresError && configCodes.has(error.code))
  )
    return 'config';
  if (error instanceof postgres.PostgresError)
    return transientCodes.has(error.code) ? 'transient' : 'system';
  return typeof error === 'object' &&
    error !== null &&
    'code' in error &&
    typeof error.code === 'string' &&
    connectionCodes.has(error.code)
    ? 'transient'
    : 'system';
}
