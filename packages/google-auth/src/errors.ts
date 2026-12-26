/**
 * Google answered a request with an error. `message` is Google's own text, or
 * the status when Google gave none or its text repeats a credential of the
 * request. No part of it holds the request, so it is safe to log.
 */
export class GoogleRefusalError extends Error {
  override readonly name = 'GoogleRefusalError';
  readonly status: number;
  /**
   * Google's name for the error, when the body has one: `invalid_grant` from
   * an OAuth endpoint, `PERMISSION_DENIED` from an API.
   */
  readonly code: string | undefined;
  /** The reasons that an API gives, such as `rateLimitExceeded`. */
  readonly reasons: readonly string[];
  /** How many times the request was sent. */
  readonly attempts: number;

  constructor(
    message: string,
    answer: {
      readonly status: number;
      readonly code: string | undefined;
      readonly reasons: readonly string[];
      readonly attempts: number;
    },
  ) {
    super(message);
    this.status = answer.status;
    this.code = answer.code;
    this.reasons = answer.reasons;
    this.attempts = answer.attempts;
  }
}

/**
 * No answer came from Google, as on a Mac that is offline: the same request
 * can pass later. No part of it holds the request, so it is safe to log.
 */
export class GoogleUnreachableError extends Error {
  override readonly name = 'GoogleUnreachableError';
  /**
   * The code of the system, such as `ECONNREFUSED`, or the class of the
   * failure when the system gave no code.
   */
  readonly code: string;
  /** How many times the request was sent. */
  readonly attempts: number;

  constructor(
    host: string,
    failure: { readonly code: string; readonly attempts: number },
  ) {
    super(`${host} did not answer: ${failure.code}`);
    this.code = failure.code;
    this.attempts = failure.attempts;
  }
}

/**
 * The client failed, not Google: a request could not be made, a callback of the
 * request threw, or an answer, or the address that ends a sign-in, has nothing
 * to use. The text is fixed words, and at most the host and the name of the
 * failure, because the failure itself can show a token, so it is safe to log.
 */
export class GoogleClientError extends Error {
  override readonly name = 'GoogleClientError';
}

/**
 * Google refused to refresh the grant. `invalid_grant` covers revoked
 * consent, an expired refresh token, and the `invalid_rapt` re-authentication
 * demand some Workspace session policies impose. It is the one refusal the
 * user can act on by connecting again. Every other token-endpoint code
 * (`invalid_request`, `invalid_client`) reports a defect in how this app asks
 * for the token and keeps surfacing as the refusal.
 */
export class GoogleGrantRevokedError extends Error {
  override readonly name = 'GoogleGrantRevokedError';

  /**
   * True for this error and for the token endpoint's refusal it wraps, whose
   * OAuth error code is the same for the plain refusal and the
   * re-authentication one.
   */
  static matches(error: unknown): boolean {
    return (
      error instanceof GoogleGrantRevokedError ||
      (error instanceof GoogleRefusalError && error.code === 'invalid_grant')
    );
  }

  constructor(options: { readonly cause: GoogleRefusalError }) {
    super('Google will no longer refresh this grant.', options);
  }
}

/** The store holds nothing under `ref`, or holds something that is not a grant. */
export class GoogleGrantMissingError extends Error {
  override readonly name = 'GoogleGrantMissingError';
  readonly ref: string;

  constructor(ref: string) {
    super(`No Google grant is stored under ${ref}.`);
    this.ref = ref;
  }
}
