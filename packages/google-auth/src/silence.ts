import { type Readable, Transform, pipeline } from 'node:stream';

import { type Clock, type Timeout, timeout } from '@zukhruf/async';

import { GoogleUnreachableError } from './errors.ts';

/**
 * How long Google can say nothing before a request fails: the
 * `_DEFAULT_TIMEOUT` of Google's own library for Python, 120 s
 * (google/auth/transport/requests.py, google-auth-library-python 2ea24b0).
 * The library for Node.js has no limit.
 */
export const SILENCE_LIMIT_MS = 120_000;

/** The error of a request on which Google said nothing for that long. */
export const silent = (host: string) =>
  new GoogleUnreachableError(host, { attempts: 1, code: 'ETIMEDOUT' });

/**
 * `body`, which fails when no part of it arrives for `SILENCE_LIMIT_MS`. The
 * whole can take any time. The time in which the reader has a part and does
 * not take it is not a silence of Google.
 */
export function untilSilent(
  body: Readable,
  host: string,
  clock: Clock,
): Readable {
  const listen = (): Timeout => {
    const next = timeout(SILENCE_LIMIT_MS, { clock });
    next.signal.addEventListener('abort', () => {
      if (heard.readableLength > 0) limit = listen();
      else heard.destroy(silent(host));
    });
    return next;
  };
  const heard = new Transform({
    transform(part, _encoding, done) {
      limit[Symbol.dispose]();
      limit = listen();
      done(null, part);
    },
  });
  let limit = listen();
  pipeline(body, heard, () => limit[Symbol.dispose]());
  return heard;
}
