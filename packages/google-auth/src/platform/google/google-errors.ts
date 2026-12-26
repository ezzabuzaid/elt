import { gaxios } from 'google-auth-library';

import {
  GoogleClientError,
  GoogleRefusalError,
  GoogleUnreachableError,
} from '../../errors.ts';

// The class of the library that sends the requests, never one of a gaxios that
// this package asks for itself: `instanceof` of gaxios compares the version, so
// the class of another version recognizes no error of the library.
export const { GaxiosError } = gaxios;

const fieldsOf = (value: unknown): Readonly<Record<string, unknown>> =>
  typeof value === 'object' && value !== null ? { ...value } : {};

const textOf = (value: unknown) =>
  typeof value === 'string' && value !== '' ? value : undefined;

// The shape of a code of Node.js, such as `ECONNREFUSED` and
// `ERR_SSL_TLSV1_ALERT_PROTOCOL_VERSION`, and of the name of a class of
// errors. No token has one of them.
const SYSTEM_CODE = /^(?:[A-Z][A-Z_]+|(?:UND_)?ERR_[A-Z0-9_]+)$/;
const ERROR_CLASS = /^[A-Za-z]*Error$/;

/**
 * What an error is called, for an error whose text can hold a secret: the code
 * of the system, such as `ECONNREFUSED`, or the name of its class. Any code can
 * set both fields to any text, so a value of another shape is not used.
 */
export function errorName(error: unknown): string {
  if (!Error.isError(error)) return typeof error;
  const code: unknown = 'code' in error ? error.code : undefined;
  if (typeof code === 'string' && SYSTEM_CODE.test(code)) return code;
  const name: unknown = error.name;
  return typeof name === 'string' && ERROR_CLASS.test(name) ? name : 'Error';
}

/**
 * What `step` returns. For a step of the library that puts a value into a
 * `URL` or a `Headers`: the error of both shows the value that they refuse, so
 * `words` take its place. A promise that the step returns is not waited for,
 * and its error passes.
 */
export function inFixedWords<T>(step: () => T, words: string): T {
  try {
    return step();
  } catch {
    throw new GoogleClientError(words);
  }
}

// The names under which a request holds a credential, in its headers, its
// address and its body: those of OAuth (RFC 6749, 7009, 7521, 7636 and 8693), of
// an API key, of a signed address and of a cookie. A token that names a place in
// a list is none: `pageToken`, `next_page_token`, `sync_token`.
const CREDENTIAL =
  /^(?:access|refresh|id)?token$|(?<!page|sync)[_-]token$|^code$|keys?$|authorization|secret|password|assertion|verifier|cookie|signature|credential/i;

/**
 * What to look for in the text of an answer to `request`, to find a text that
 * repeats one of its credentials. An answer can repeat a part of the address or
 * write a sign such as `/` in another way, so this gives the start of each
 * credential and of each run of its letters and digits. Below eight characters
 * a run is as good as a word of the text.
 */
export function credentialsIn(
  request: gaxios.GaxiosOptionsPrepared,
): readonly string[] {
  const secrets: string[] = [];
  const collect = (name: string, value: unknown) => {
    if (typeof value === 'string' && CREDENTIAL.test(name))
      secrets.push(value, ...value.split(/[^\w.-]+/));
    return value;
  };
  const collectAll = (entries: Iterable<[string, unknown]>) => {
    for (const [name, value] of entries) collect(name, value);
  };
  collectAll(request.headers);
  collectAll(request.url.searchParams);
  const { body } = request;
  if (body instanceof URLSearchParams) collectAll(body);
  else if (typeof body === 'string') {
    const json = parsed(body);
    if (json === undefined) collectAll(new URLSearchParams(body));
    else JSON.stringify(json, collect);
  }
  return secrets
    .filter((secret) => secret.length >= 8)
    .map((secret) => secret.slice(0, 12));
}

const reasonsIn = (entries: unknown) =>
  Array.isArray(entries)
    ? entries.flatMap((entry) => textOf(fieldsOf(entry).reason) ?? [])
    : [];

// The fields that this package reads from the body of a failed call. An API
// answers, as observed live, a 429 with { error: { code, message: "Quota
// exceeded for sc-domain:limerence.sh.", errors: [{ reason:
// "rateLimitExceeded" }], status: "RESOURCE_EXHAUSTED" } }, or, on the newer
// error model (AIP-193), the reason in an ErrorInfo detail: { error: {
// details: [{ "@type": "type.googleapis.com/google.rpc.ErrorInfo", reason:
// "DISALLOWED_OAUTH_SCOPES", metadata: {...} }] } } (Google Health,
// 2026-10-15). An OAuth endpoint answers { error: "invalid_grant",
// error_description: "Token has been expired or revoked." } (RFC 6749 §5.2).
function saidIn(body: unknown): {
  readonly code: string | undefined;
  readonly message: string | undefined;
  readonly reasons: readonly string[];
} {
  const { error, error_description } = fieldsOf(body);
  const oauthCode = textOf(error);
  if (oauthCode !== undefined) {
    const description = textOf(error_description);
    return {
      code: oauthCode,
      message:
        description === undefined ? oauthCode : `${oauthCode}: ${description}`,
      reasons: [],
    };
  }
  const { status, message, errors, details } = fieldsOf(error);
  return {
    code: textOf(status),
    message: textOf(message),
    reasons: [...reasonsIn(errors), ...reasonsIn(details)],
  };
}

/**
 * The value of a JSON text, or undefined when the text is not JSON. The error
 * of `JSON.parse` quotes the text, which can hold a token, so it goes no
 * further.
 */
export function parsed(text: string): unknown {
  try {
    const body: unknown = JSON.parse(text);
    return body;
  } catch (error) {
    if (error instanceof SyntaxError) return undefined;
    throw error;
  }
}

/**
 * What a caller gets in place of an error of gaxios: this package's own error,
 * with none of the request in it, or the reason of the signal that stopped the
 * request. Every other error is returned as it is.
 *
 * A body that is not the JSON of Google, such as the page of a proxy or
 * Google's own 404 page, gives nothing but its status, because it can repeat
 * the request. Nor is a text of the JSON kept that holds one of `secrets`.
 */
export function withoutRequest(
  error: unknown,
  secrets: readonly string[] = [],
): unknown {
  if (!(error instanceof GaxiosError)) return error;
  const attempts = attemptsOf(error);
  const { config, response } = error;
  if (response === undefined) {
    if (config.signal?.aborted === true) return config.signal.reason;
    // A failure to which the system gave no code, such as an endless redirect,
    // is named by its class. The text of fetch's error holds the address, so
    // it is not used.
    return new GoogleUnreachableError(config.url.host, {
      attempts,
      code: errorName(Error.isError(error.cause) ? error.cause : error),
    });
  }
  // gaxios parses the body of a failed request, except for a streamed one: it
  // reads that body as text and keeps the text only as the message of the
  // error (gaxios.js `_request`, `extractAPIErrorFromResponse`).
  // `response.data` is then undefined on node-fetch and the same text on
  // Node's fetch.
  const { code, message, reasons } = saidIn(
    config.responseType === 'stream' ? parsed(error.message) : response.data,
  );
  const { status } = response;
  const safe = (text: string | undefined) =>
    text === undefined || secrets.some((secret) => text.includes(secret))
      ? undefined
      : text;
  const said = safe(message);
  return new GoogleRefusalError(
    said === undefined ? `Google answered ${status}.` : said,
    {
      attempts,
      code: safe(code),
      reasons: reasons.filter((reason) => safe(reason) !== undefined),
      status,
    },
  );
}

/**
 * What a request rejects with when it failed with `error`. The rule of the
 * package fails closed. A request of a client of this package rejects with one
 * of these, and with nothing else:
 *
 * - an error of this package, built from the error of gaxios or from fixed
 *   words;
 * - the reason of the signal of the request;
 * - the host's own error, such as that of its store, from an interceptor that
 *   runs on an accepted answer. It does not come here (`GoogleTransporter`).
 *
 * The README names the calls of google-auth-library that this package does not
 * guard.
 *
 * Every other value, known or not, can hold the request, so an error that gives
 * only its name takes its place. One such value is the error that `shouldRetry`
 * of the caller throws with the error of gaxios as its `cause`. An error of
 * this package that a callback throws is another: it can have any text and any
 * `cause`.
 */
export function safeError(
  error: unknown,
  request: {
    readonly host: string;
    readonly secrets: readonly string[];
    readonly signal: AbortSignal | null | undefined;
  },
): unknown {
  try {
    if (error instanceof GaxiosError)
      return withoutRequest(error, request.secrets);
    if (request.signal?.aborted === true && error === request.signal.reason)
      return error;
    return new GoogleClientError(
      `The request to ${request.host} failed: ${errorName(error)}`,
    );
  } catch {
    // A getter of the error throws, and what it throws can hold the request.
    return new GoogleClientError(`The request to ${request.host} failed.`);
  }
}

/** The refusal of Google in an error of this package or of gaxios. */
export function refusalOf(error: unknown): GoogleRefusalError | undefined {
  const safe = withoutRequest(error);
  return safe instanceof GoogleRefusalError ? safe : undefined;
}

export function statusOf(error: unknown): number | undefined {
  return refusalOf(error)?.status;
}

// Every reason the error names, in the legacy `errors` list and in ErrorInfo
// details alike.
export function reasonsOf(error: unknown): readonly string[] {
  return refusalOf(error)?.reasons ?? [];
}

// Google's own explanation of a failed call, falling back to the error text.
export function messageOf(error: unknown): string {
  const safe = withoutRequest(error);
  return Error.isError(safe) && safe.message !== ''
    ? safe.message
    : String(safe);
}

/**
 * How many times a failed request was sent. gaxios counts the retries on the
 * request of the error, and only for a request with its retry on (retry.js
 * `getRetryConfig` returns before it sets the count otherwise).
 */
export function attemptsOf(error: unknown): number {
  if (error instanceof GaxiosError)
    return 1 + (error.config.retryConfig?.currentRetryAttempt ?? 0);
  return error instanceof GoogleRefusalError ||
    error instanceof GoogleUnreachableError
    ? error.attempts
    : 1;
}
