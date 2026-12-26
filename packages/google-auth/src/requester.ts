/**
 * The one method a Google product call needs from an authenticated client.
 * `OAuth2Client` satisfies it as written (`requester.test.ts` pins that against
 * the real class), so production passes the client and a test passes a stub
 * without either side knowing about the other.
 *
 * Deliberately not generic in the response. A generic `request<T>` forces every
 * stub to assert its return value into `T`, and
 * `@typescript-eslint/consistent-type-assertions` bans assertions repo-wide.
 * Each product module narrows the `unknown` body with its own guard at the one
 * place it reads it.
 */
export interface GoogleRequester {
  request(options: {
    readonly url: string;
    readonly method?: 'GET' | 'POST';
    readonly data?: Record<string, unknown>;
    readonly signal?: AbortSignal;
    readonly headers?: Readonly<Record<string, string>>;
    // 'arraybuffer' returns a file download's bytes instead of parsed JSON,
    // and 'stream' returns them as they arrive.
    readonly responseType?: 'json' | 'arraybuffer' | 'stream';
    readonly retry?: boolean;
    // When a failed request is sent again, in the shape of gaxios's
    // `RetryConfig` and without its types, so a stub can read it:
    // `shouldRetry` decides for one failure, and `retryBackoff` is the wait
    // before the next try. Both get the raw error of the HTTP client, which
    // shows the access token: do not log it. An error that one of them throws
    // does not leave, unless it is the reason of `signal`: the request rejects
    // with a `GoogleClientError` that gives only its name.
    readonly retryConfig?: {
      shouldRetry(error: unknown): boolean;
      retryBackoff(error: unknown): Promise<void>;
    };
  }): Promise<{ readonly data: unknown }>;
}
