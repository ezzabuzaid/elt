import { GoogleClientError } from './errors.ts';
import { errorName } from './platform/google/google-errors.ts';

// How google-auth-library starts the message of each check of an ID token
// (oauth2client.js `verifySignedJwtWithCertsAsync`), and what this package
// says for it. The library throws a plain error, so its text is the only name
// of the check, and the rest of that text is the token or its claims.
const CHECKS: readonly (readonly [says: string, failed: string])[] = [
  ['Wrong number of segments in token', 'It is not a signed token.'],
  ["Can't parse token envelope", 'Its header is not JSON.'],
  ["Can't parse token payload", 'Its claims are not JSON.'],
  ['No pem found for envelope', 'Google publishes no key with its key ID.'],
  ['Invalid token signature', 'Its signature is wrong.'],
  ['No issue time in token', 'It has no issue time.'],
  ['iat field using invalid format', 'Its issue time is not a number.'],
  ['No expiration time in token', 'It has no expiration time.'],
  ['exp field using invalid format', 'Its expiration time is not a number.'],
  ['Expiration time too far in future', 'It expires too far in the future.'],
  ['Token used too', 'Check the date and time of this computer.'],
  ['Invalid issuer', 'Its issuer is not Google.'],
  ['Wrong recipient', 'It is for another client.'],
];

/**
 * The error for an ID token whose check failed with `error`. It names the
 * check. An error that no check throws, such as a key that OpenSSL cannot
 * read, is a defect and gives its name.
 */
export function unverified(error: unknown): GoogleClientError {
  const said = Error.isError(error) ? error.message : '';
  const failed = CHECKS.find(([says]) => said.startsWith(says))?.[1];
  return new GoogleClientError(
    failed === undefined
      ? `The check of the ID token that Google returned failed: ${errorName(error)}.`
      : `The ID token that Google returned did not verify. ${failed}`,
  );
}
