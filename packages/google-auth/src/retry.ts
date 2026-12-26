import { type WallClock, delay } from '@zukhruf/async';

import {
  GaxiosError,
  attemptsOf,
  statusOf,
} from './platform/google/google-errors.ts';
import { isRateLimit } from './rate-limit.ts';

/** Total tries, including the first. */
const ATTEMPTS = 5;
const BASE_DELAY_MS = 1000;
/**
 * The longest single wait. A Retry-After beyond it fails the call at once
 * rather than stalling a pipeline for longer than anyone would wait.
 */
const MAX_DELAY_MS = 60_000;
const TRANSIENT_STATUSES = [408, 500, 502, 503, 504];

/**
 * The fields that turn on the retry of gaxios for one request, spread into
 * the request: `requester.request({ url, ...googleRetry({ clock, signal }) })`.
 *
 * A rate limit (`isRateLimit` with `rateLimitReasons`) and a transient
 * status are sent again, five times in all. The Retry-After of
 * Google is the wait; without one the wait doubles from 1 s to at most 60 s
 * with full jitter, so concurrent callers do not retry in lockstep. The wait
 * runs on `clock`. `signal` is one of the fields: it stops the request and the
 * wait, and the request then rejects with its reason.
 *
 * `shouldRetry` takes the place of every check of gaxios, so its limits are
 * stated here. gaxios's limit on methods has no line: a requester sends only
 * GET and POST, and the policy sends both again. Its abort check has none
 * either: an aborted request has no response, so no status, and a wait on an
 * aborted signal rejects before it starts.
 */
export function googleRetry({
  clock,
  signal,
  rateLimitReasons,
}: {
  readonly clock: WallClock;
  readonly signal?: AbortSignal;
  readonly rateLimitReasons?: readonly string[];
}): {
  readonly signal?: AbortSignal;
  readonly retry: true;
  readonly retryConfig: {
    shouldRetry(error: unknown): boolean;
    retryBackoff(error: unknown): Promise<void>;
  };
} {
  return {
    ...(signal === undefined ? {} : { signal }),
    retry: true,
    retryConfig: {
      // gaxios counts the next try before it asks for the wait, so the try
      // that failed is one less than the count.
      retryBackoff: (error) =>
        delay(
          retryAfterMs(error, clock.Date.now()) ??
            Math.random() *
              Math.min(
                MAX_DELAY_MS,
                BASE_DELAY_MS * 2 ** (attemptsOf(error) - 2),
              ),
          { clock, signal },
        ),
      shouldRetry(error) {
        const status = statusOf(error);
        return (
          attemptsOf(error) < ATTEMPTS &&
          (isRateLimit(error, rateLimitReasons) ||
            (status !== undefined && TRANSIENT_STATUSES.includes(status))) &&
          (retryAfterMs(error, clock.Date.now()) ?? 0) <= MAX_DELAY_MS
        );
      },
    },
  };
}

// Retry-After is either whole seconds or an HTTP date (RFC 9110 section
// 10.2.3), which counts from now.
function retryAfterMs(error: unknown, now: number): number | undefined {
  if (!(error instanceof GaxiosError)) return undefined;
  const value = error.response?.headers.get('retry-after')?.trim();
  if (value === undefined || value === '') return undefined;
  if (/^\d+$/.test(value)) return Number(value) * 1000;
  const at = Date.parse(value);
  return Number.isFinite(at) ? Math.max(0, at - now) : undefined;
}
