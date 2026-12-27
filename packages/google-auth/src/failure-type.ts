import { GoogleGrantRevokedError, GoogleUnreachableError } from './errors.ts';
import { statusOf, withoutRequest } from './platform/google/google-errors.ts';
import { isRateLimit } from './rate-limit.ts';

/**
 * Whose failure an answer of Google is. `config`: only the user can fix it,
 * because Google refused the grant (401), refused what the grant may read (a
 * 403 that is not a rate limit) or will no longer refresh the grant.
 * `transient`: Google did not answer, so the same request can pass later.
 * `system`: everything else.
 *
 * A caller that adds its own text wraps the answer in an `Error` with
 * `{ cause }`, so an error without a status is judged by its cause.
 */
export function googleFailureType(
  error: unknown,
): 'config' | 'transient' | 'system' {
  if (GoogleGrantRevokedError.matches(withoutRequest(error))) return 'config';
  const answer =
    statusOf(error) === undefined && Error.isError(error) ? error.cause : error;
  const status = statusOf(answer);
  const refused = status === 401 || (status === 403 && !isRateLimit(answer));
  if (refused) return 'config';
  const unanswered = [error, answer].some(
    (failure) => withoutRequest(failure) instanceof GoogleUnreachableError,
  );
  return unanswered ? 'transient' : 'system';
}
