import { type Clock, untilAborted } from '@zukhruf/async';
import {
  type LoginTicket,
  OAuth2Client,
  type gaxios,
} from 'google-auth-library';

import { GoogleClientError } from './errors.ts';
import { GoogleTransporter } from './google-transporter.ts';
import { unverified } from './id-token.ts';
import { inFixedWords } from './platform/google/google-errors.ts';

// The library exports no type for the callback of its `request`.
type ResponseCallback<T> = (
  error: Error | null,
  response?: gaxios.GaxiosResponse<T> | null,
) => void;

/**
 * The OAuth client of google-auth-library, safe for a host to log. Every
 * request of the library, to an API and to Google's OAuth endpoints, goes
 * through its transporter, so `GoogleTransporter` keeps the request out of
 * each error and hides it in each response, where its headers show the access
 * token. The methods below guard what the library does before its transporter:
 * it puts the credentials and the headers of the caller into a `Headers`,
 * whose error shows the value that it refuses.
 *
 * The library repeats a request with a new token after a 401 or a 403, when
 * `forceRefreshOnFailure` is set or Google's token answer had no
 * `expires_in`. That repeat is off here: the library decides it from the
 * `response` of the error, which an error without the request does not have
 * (oauth2client.js `requestAsync`). The 401 or 403 reaches the caller.
 */
export class GoogleClient extends OAuth2Client {
  constructor(options: {
    readonly clientId: string;
    readonly clientSecret: string;
    readonly redirectUri?: string;
    /** The clock that the limit of each request runs on. */
    readonly clock: Clock;
  }) {
    const { clock, ...oauth } = options;
    super({
      ...oauth,
      transporter: new GoogleTransporter({ clock }),
      // The library's own interceptors write each answer of the token endpoint
      // and the address of a revocation, with their tokens, to stderr when
      // `GOOGLE_SDK_NODE_LOGGING` is set (authclient.js
      // `DEFAULT_REQUEST_INTERCEPTOR`, `DEFAULT_RESPONSE_INTERCEPTOR`). Without
      // them the library also sends no `x-goog-api-client` and no `User-Agent`
      // of its own. Both only tell Google which client library calls.
      useAuthRequestParameters: false,
    });
    // The library keeps the access token and the client secret as plain
    // fields, which `inspect` and `JSON.stringify` show. No field is shown, so
    // a secret in a field that a later version adds stays hidden too.
    for (const key of Object.keys(this))
      Object.defineProperty(this, key, { enumerable: false });
  }

  override request<T>(
    options: gaxios.GaxiosOptions,
  ): Promise<gaxios.GaxiosResponse<T>>;
  override request<T>(
    options: gaxios.GaxiosOptions,
    callback: ResponseCallback<T>,
  ): void;
  override request<T>(
    options: gaxios.GaxiosOptions,
    callback?: ResponseCallback<T>,
  ): Promise<gaxios.GaxiosResponse<T>> | void {
    const response = this.#request<T>(options);
    if (callback === undefined) return response;
    response.then((answer) => callback(null, answer), callback);
  }

  /**
   * The signal ends the wait of its caller at once, also while the client
   * refreshes the access token. The token request itself goes on, to its answer
   * or its limit: it can bring a new refresh token, which the store must get,
   * and the access token serves the other callers of this client.
   */
  async #request<T>(options: gaxios.GaxiosOptions) {
    const signal = options.signal ?? undefined;
    signal?.throwIfAborted();
    this.#checkCredentials();
    const headers = inFixedWords(
      () => new Headers(options.headers),
      'A header of a request to Google is not valid.',
    );
    return untilAborted(super.request<T>({ ...options, headers }), signal);
  }

  override async fetch<T>(
    ...args: Parameters<gaxios.Gaxios['fetch']>
  ): Promise<gaxios.GaxiosResponse<T>> {
    return inFixedWords(
      () => super.fetch<T>(...args),
      'The address or a header of a request to Google is not valid.',
    );
  }

  override async getRequestHeaders(url?: string | URL): Promise<Headers> {
    this.#checkCredentials();
    return super.getRequestHeaders(url);
  }

  // `GoogleOAuthApp.client` gives this client no refresh token, so the library's
  // own refresh has nothing to send. With one that the host sets, its error can
  // show the text of the answer.
  override async refreshAccessToken(): Promise<never> {
    throw new GoogleClientError(
      'The Google client refreshes its access token itself. Call getAccessToken.',
    );
  }

  // The library writes the token, or its claims, into the message of a check
  // that fails.
  override async verifySignedJwtWithCertsAsync(
    ...args: Parameters<OAuth2Client['verifySignedJwtWithCertsAsync']>
  ): Promise<LoginTicket> {
    try {
      return await super.verifySignedJwtWithCertsAsync(...args);
    } catch (error) {
      throw unverified(error);
    }
  }

  // The host can set these fields. A token of Google is checked where it
  // arrives (`GoogleOAuthApp.client`).
  #checkCredentials(): void {
    const { access_token, token_type } = this.credentials;
    inFixedWords(
      () =>
        new Headers({
          authorization: [token_type, access_token].join(' '),
          ...(this.apiKey === undefined
            ? {}
            : { 'x-goog-api-key': this.apiKey }),
        }),
      'A credential of the Google client cannot be sent in a header.',
    );
  }
}
