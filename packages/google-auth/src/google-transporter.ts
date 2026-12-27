import { Readable } from 'node:stream';

import { type Clock, timeout } from '@zukhruf/async';
import { gaxios } from 'google-auth-library';

import { GoogleClientError } from './errors.ts';
import {
  credentialsIn,
  inFixedWords,
  safeError,
} from './platform/google/google-errors.ts';
import { SILENCE_LIMIT_MS, silent, untilSilent } from './silence.ts';

// What gaxios accepts without a `validateStatus` of the caller.
const isSuccess = (status: number) => status >= 200 && status < 300;

/**
 * The transporter of google-auth-library, whose errors and responses do not
 * show the request. gaxios hides some secrets of a request in its error, and
 * leaves a refresh token, a code and a verifier in clear text (gaxios
 * common.js `defaultErrorRedactor`).
 *
 * No request waits for ever: each try has `SILENCE_LIMIT_MS` for its answer,
 * and a streamed body has it again after each part. The `timeout` option of
 * gaxios 7.3.1 does not do this: from the second try on it loses the signal of
 * the caller or ends the try with the timer of the first, and it counts a
 * streamed body as a whole (gaxios.js `#appendTimeoutToSignal`).
 */
export class GoogleTransporter extends gaxios.Gaxios {
  readonly #clock: Clock;

  constructor({ clock }: { readonly clock: Clock }) {
    super();
    this.#clock = clock;
  }

  /**
   * Every failure of the request leaves as `safeError` says, from the first
   * step of gaxios on: it reads the headers, the address and the proxy of the
   * computer before it sends, and its error shows them.
   *
   * One error passes unchanged: that of an interceptor that runs on an accepted
   * answer. It is not a failure of the request, but the host's own, such as the
   * error of the store in `GoogleGrantOpener`. The `validateStatus` of the
   * request is the last step before those interceptors, so it tells the two
   * apart. A retry sends again, and asks it again.
   */
  override async request<T>(
    options: gaxios.GaxiosOptions = {},
  ): Promise<gaxios.GaxiosResponse<T>> {
    const url = options.url ?? this.defaults.url;
    const address =
      url === undefined
        ? null
        : URL.parse(url, options.baseURL ?? this.defaults.baseURL);
    if (address === null)
      throw new GoogleClientError(
        'The address of a request to Google is not a URL.',
      );
    const { host } = address;
    const adapter = options.adapter ?? this.defaults.adapter;
    const accepts =
      options.validateStatus ?? this.defaults.validateStatus ?? isSuccess;
    const sending: {
      accepted: boolean;
      request?: gaxios.GaxiosOptionsPrepared;
      secrets: readonly string[];
    } = { accepted: false, secrets: [] };
    try {
      return await super.request<T>({
        ...options,
        adapter: async (prepared, send) => {
          sending.request = prepared;
          sending.accepted = false;
          const response = await this.#answer(prepared, (limited) =>
            adapter === undefined ? send(limited) : adapter(limited, send),
          );
          return Object.defineProperty(response, 'config', {
            enumerable: false,
          });
        },
        validateStatus: (status) => {
          sending.accepted = accepts(status);
          // gaxios writes over some of the credentials before its error leaves.
          if (!sending.accepted && sending.request !== undefined)
            sending.secrets = credentialsIn(sending.request);
          return sending.accepted;
        },
      });
    } catch (error) {
      if (sending.accepted) throw error;
      throw safeError(error, {
        host,
        secrets: sending.secrets,
        signal: sending.request?.signal ?? options.signal,
      });
    }
  }

  /**
   * The answer to one try. gaxios tries one that took too long again when the
   * retry of the request is on, as it does each failure without an answer.
   */
  async #answer(
    request: gaxios.GaxiosOptionsPrepared,
    send: (
      limited: gaxios.GaxiosOptionsPrepared,
    ) => Promise<gaxios.GaxiosResponse>,
  ): Promise<gaxios.GaxiosResponse> {
    using limit = timeout(SILENCE_LIMIT_MS, { clock: this.#clock });
    const { signal } = request;
    try {
      const response = await send({
        ...request,
        signal: signal ? AbortSignal.any([signal, limit.signal]) : limit.signal,
      });
      const body: unknown = response.data;
      if (body instanceof Readable)
        response.data = untilSilent(body, request.url.host, this.#clock);
      return response;
    } catch (error) {
      // node-fetch gives an error of its own for each signal that aborts.
      if (limit.signal.aborted && signal?.aborted !== true)
        throw silent(request.url.host);
      throw error;
    }
  }

  // gaxios reads the address and the headers before it calls `request`.
  override async fetch<T>(
    ...args: Parameters<gaxios.Gaxios['fetch']>
  ): Promise<gaxios.GaxiosResponse<T>> {
    return inFixedWords(
      () => super.fetch<T>(...args),
      'The address or a header of a request to Google is not valid.',
    );
  }
}
