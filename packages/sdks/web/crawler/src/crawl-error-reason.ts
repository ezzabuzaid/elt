import { HTTPError, ReadError, RequestError, TimeoutError } from 'got';

/**
 * Why the crawl could not read a URL, told by its last request. A status is
 * the HTTP status that the site answered with; code is the error code that
 * the client gives, such as ENOTFOUND, ECONNREFUSED or ETIMEDOUT.
 */
export type CrawlErrorReason =
  /** The site answered with a status that the crawl cannot use. */
  | { readonly kind: 'http-status'; readonly status: number }
  /** The site answered with one redirect more than the crawl follows. */
  | { readonly kind: 'too-many-redirects'; readonly status: number }
  /** The site began to answer, but the body broke off, timed out or could not be decompressed. */
  | { readonly kind: 'incomplete-response'; readonly status: number }
  /** The site answered, and a reader could not read the answer. */
  | { readonly kind: 'parse-failed'; readonly status: number }
  /** A connection opened, but no HTTP response came. */
  | { readonly kind: 'no-response'; readonly code: string }
  /** No connection opened: the host name did not resolve, or nothing accepted the connection. */
  | { readonly kind: 'connection-failed'; readonly code: string }
  /** The crawl cannot tell; the error's cause has what is known, such as an error of a hook or of the cache of the host's client. */
  | { readonly kind: 'unknown' };

/**
 * The reason that the error of a request gives. Got's timings are those of the
 * last request that it sent, but its response can be the redirect before that
 * request, so the timings decide (got 16.1.0 source/core/index.ts, the timings
 * getter of Request and _onResponse).
 */
export function requestErrorReason(error: unknown): CrawlErrorReason {
  if (error instanceof HTTPError)
    return { kind: 'http-status', status: error.response.statusCode };
  if (!(error instanceof RequestError)) return { kind: 'unknown' };
  const { response, timings, code } = error;
  // No request got a socket, as when a hook of the client threw before it.
  if (timings?.socket === undefined) return { kind: 'unknown' };
  if (timings.response === undefined)
    // An HTTP/2 request has no connect time, but it has an upload time.
    return (timings.connect ?? timings.upload) === undefined
      ? { kind: 'connection-failed', code }
      : { kind: 'no-response', code };
  return response?.timings === timings &&
    (error instanceof ReadError || error instanceof TimeoutError)
    ? { kind: 'incomplete-response', status: response.statusCode }
    : { kind: 'unknown' };
}
