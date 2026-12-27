import { randomUUID } from 'node:crypto';

import type { Clock } from '@zukhruf/async';
import {
  CodeChallengeMethod,
  type Credentials,
  type OAuth2Client,
} from 'google-auth-library';

import type { GoogleOAuthCredential } from './credential.ts';
import { GoogleClientError } from './errors.ts';
import { GoogleClient } from './google-client.ts';
import { GoogleAccountGrant, type GoogleGrant } from './grant.ts';
import { inFixedWords } from './platform/google/google-errors.ts';
import { GOOGLE_IDENTITY_SCOPES } from './scopes.ts';

/**
 * Everything the consent flow needs to finish the exchange. It stays with the
 * process that opened the browser and never leaves it.
 */
export interface PendingGoogleOAuthFlow {
  readonly codeVerifier: string;
  readonly redirectUri: string;
  readonly dataScopes: readonly string[];
  readonly state: string;
}

export type GoogleOAuthAccountPrompt =
  | { readonly kind: 'current'; readonly googleAccountId: string }
  | { readonly kind: 'initial' }
  | { readonly kind: 'select' };

/**
 * The installed-app OAuth client Google issued to this app, and every
 * operation that needs its secret: the consent leg, a client over a grant,
 * and revocation. Google's token endpoint rejects a secret-less PKCE exchange
 * for Desktop-type clients (`invalid_request: client_secret is missing.`);
 * only Android, iOS, and Chrome client types are exempt. The installed-app
 * secret is "obviously not treated as a secret" per Google's OAuth docs;
 * gcloud embeds its own as CLOUDSDK_CLIENT_NOTSOSECRET.
 */
export class GoogleOAuthApp {
  readonly #clientId: string;
  readonly #clientSecret: string;
  readonly #clock: Clock;

  constructor(options: {
    readonly clientId: string;
    readonly clientSecret: string;
    /** The clock that the limit of each request runs on: an app gives globalThis. */
    readonly clock: Clock;
  }) {
    this.#clientId = options.clientId;
    this.#clientSecret = options.clientSecret;
    this.#clock = options.clock;
  }

  async authorize(
    redirectUri: string,
    dataScopes: readonly string[],
    accountPrompt: GoogleOAuthAccountPrompt,
  ): Promise<{ flow: PendingGoogleOAuthFlow; url: string }> {
    const oauth = this.#oauth(redirectUri);
    const { codeVerifier, codeChallenge } =
      await oauth.generateCodeVerifierAsync();
    const state = randomUUID();
    const requestedScopes = [
      ...new Set([...GOOGLE_IDENTITY_SCOPES, ...dataScopes]),
    ];

    return {
      flow: { codeVerifier, dataScopes, redirectUri, state },
      url: oauth.generateAuthUrl({
        access_type: 'offline',
        code_challenge: codeChallenge,
        code_challenge_method: CodeChallengeMethod.S256,
        ...(accountPrompt.kind === 'current' && {
          login_hint: accountPrompt.googleAccountId,
        }),
        prompt:
          accountPrompt.kind === 'select'
            ? 'consent select_account'
            : 'consent',
        scope: requestedScopes,
        state,
      }),
    };
  }

  /**
   * Exchanges and verifies the callback. The grant describes the permissions
   * Google actually issued; data consent checks coverage before activating it.
   */
  async complete(
    callbackUrl: string,
    flow: PendingGoogleOAuthFlow,
  ): Promise<{ grant: GoogleAccountGrant; idToken: string }> {
    // The error of `new URL` holds the text it was given, and with it the code.
    const callback = URL.parse(callbackUrl);
    if (callback === null)
      throw new GoogleClientError('The callback of Google is not a URL.');
    const oauthError = callback.searchParams.get('error');
    if (oauthError !== null && oauthError !== '') {
      const detail = callback.searchParams.get('error_description')?.trim();
      throw new Error(
        `Google authorization failed: ${detail === undefined || detail === '' ? oauthError : detail}`,
      );
    }
    if (callback.searchParams.get('state') !== flow.state) {
      throw new GoogleClientError(
        'Google authorization returned an invalid state.',
      );
    }
    const code = callback.searchParams.get('code');
    if (code === null || code === '')
      throw new GoogleClientError('Google authorization returned no code.');

    const oauth = this.#oauth(flow.redirectUri);
    // The library gives the body of the answer, which can be `null`.
    const exchange: { readonly tokens: Credentials | null } =
      await oauth.getToken({
        code,
        codeVerifier: flow.codeVerifier,
        redirect_uri: flow.redirectUri,
      });
    const { tokens } = exchange;
    const refreshToken = tokens?.refresh_token;
    const idToken = tokens?.id_token;
    const scope = tokens?.scope;
    if (!hasText(refreshToken) || !hasText(idToken) || !hasText(scope)) {
      throw new GoogleClientError(
        'Google did not return durable authorization.',
      );
    }
    const ticket = await oauth.verifyIdToken({
      audience: this.#clientId,
      idToken,
    });
    const identity = ticket.getPayload();
    if (!hasText(identity?.sub) || !hasText(identity.email)) {
      throw new GoogleClientError(
        'Google did not return the authorized account identity.',
      );
    }

    return {
      idToken,
      grant: new GoogleAccountGrant({
        clientId: this.#clientId,
        refreshToken,
        googleAccountEmail: identity.email,
        googleAccountId: identity.sub,
        kind: 'GOOGLE_BIGQUERY_OAUTH',
        scope,
      }),
    };
  }

  /**
   * An authenticated client over a grant whose access tokens carry only
   * `scopes`, never the grant's other scopes: an API such as Google Health
   * refuses a token that also carries Drive, Gmail or Search Console
   * (`DISALLOWED_OAUTH_SCOPES`). A refresh may name a subset of the granted
   * scopes (RFC 6749 §6), and the library's refresh request cannot, so the
   * client holds no refresh token of its own and every refresh, the first
   * included, runs through `refreshHandler` (google-auth-library
   * oauth2client.js `getAccessTokenAsync`, `getRequestMetadataAsync`). The
   * grant keeps every scope it was granted; `onRotated` receives it when
   * Google issues a new refresh token, so the caller can persist it.
   */
  client(
    grant: GoogleGrant,
    scopes: readonly string[],
    onRotated?: (rotated: GoogleOAuthCredential) => void,
  ): OAuth2Client {
    let { credential } = grant;
    const oauth = new GoogleClient({
      clientId: credential.clientId,
      clientSecret: this.#clientSecret,
      clock: this.#clock,
    });
    oauth.refreshHandler = async () => {
      const { data } = await oauth.transporter.request<{
        readonly access_token: string;
        readonly expires_in: number;
        readonly refresh_token?: string;
      } | null>({
        data: new URLSearchParams({
          client_id: credential.clientId,
          client_secret: this.#clientSecret,
          grant_type: 'refresh_token',
          refresh_token: credential.refreshToken,
          scope: scopes.join(' '),
        }),
        method: 'POST',
        retry: true,
        retryConfig: { httpMethodsToRetry: ['POST'] },
        url: oauth.endpoints.oauth2TokenUrl.toString(),
      });
      if (
        hasText(data?.refresh_token) &&
        data.refresh_token !== credential.refreshToken
      ) {
        credential = { ...credential, refreshToken: data.refresh_token };
        onRotated?.(credential);
      }
      if (!hasText(data?.access_token))
        throw new GoogleClientError(
          'Google answered the refresh without an access token.',
        );
      const { access_token } = data;
      inFixedWords(
        () => new Headers({ authorization: access_token }),
        'Google answered the refresh with an access token that cannot be sent in a header.',
      );
      return {
        access_token,
        // google-auth-library compares expiry_date with its own Date.now(),
        // so only the real clock gives an expiry it reads right; no caller
        // has another correct value.
        expiry_date: expiryDate(data.expires_in, globalThis),
      };
    };
    return oauth;
  }

  // A consented grant keeps no secret of its own, so it refreshes with this
  // app's; only a grant this client issued can pair with it.
  issued(grant: GoogleGrant): boolean {
    return grant.credential.clientId === this.#clientId;
  }

  async revoke(grant: GoogleGrant): Promise<void> {
    await new GoogleClient({
      clientId: grant.credential.clientId,
      clientSecret: this.#clientSecret,
      clock: this.#clock,
    }).revokeToken(grant.credential.refreshToken);
  }

  #oauth(redirectUri: string): OAuth2Client {
    return new GoogleClient({
      clientId: this.#clientId,
      clientSecret: this.#clientSecret,
      clock: this.#clock,
      redirectUri,
    });
  }
}

// Google leaves a value out, or sends it empty.
function hasText(value: string | null | undefined): value is string {
  return typeof value === 'string' && value !== '';
}

// When a token that expires in expiresIn seconds from now on clock expires.
function expiryDate(
  expiresIn: number,
  clock: { readonly Date: { now(): number } },
): number {
  return clock.Date.now() + expiresIn * 1000;
}
