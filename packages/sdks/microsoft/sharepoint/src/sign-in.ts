import type { AccessToken, TokenCredential } from '@azure/core-auth';
import { ConfidentialClientApplication, ServerError } from '@azure/msal-node';
import { type WallClock, untilAborted } from '@zukhruf/async';

import { SharePointCredentialsError } from './errors.ts';

const GRAPH_SCOPE = 'https://graph.microsoft.com/.default';

// The renewal offset of MSAL, so both kinds of sign-in renew alike.
const RENEWAL_OFFSET_MS = 5 * 60_000;

const refusedCredentials: ReadonlySet<string> = new Set([
  'invalid_client',
  'unauthorized_client',
]);

/**
 * How the app gets its token for Graph: the client secret of its app
 * registration, or a credential that the host makes, such as the
 * `ManagedIdentityCredential` of `@azure/identity`.
 */
export type SharePointSignIn =
  | {
      readonly kind: 'clientSecret';
      readonly clientId: string;
      readonly clientSecret: string;
    }
  | { readonly kind: 'credential'; readonly credential: TokenCredential };

/** The app-only token for Graph, kept until it is near its end. */
export interface GraphTokens {
  token(signal: AbortSignal): Promise<string>;
}

/** MSAL gets the token with the client credentials and keeps it. */
export class ClientSecretTokens implements GraphTokens {
  readonly #app: ConfidentialClientApplication;

  constructor(tenantId: string, clientId: string, clientSecret: string) {
    this.#app = new ConfidentialClientApplication({
      auth: {
        clientId,
        clientSecret,
        authority: `https://login.microsoftonline.com/${tenantId}`,
      },
    });
  }

  async token(signal: AbortSignal): Promise<string> {
    const result = await untilAborted(
      this.#app
        .acquireTokenByClientCredential({ scopes: [GRAPH_SCOPE] })
        .catch((error: unknown) => {
          // A wrong secret answers invalid_client (AADSTS7000215, live
          // 2026-11-17); an app the tenant lacks, unauthorized_client.
          if (
            error instanceof ServerError &&
            refusedCredentials.has(error.errorCode)
          )
            throw new SharePointCredentialsError({ cause: error });
          throw error;
        }),
      signal,
    );
    if (result === null)
      throw new Error('MSAL gave no token for the client credentials');
    return result.accessToken;
  }
}

/** The host's credential gets the token, and this keeps it. */
export class CredentialTokens implements GraphTokens {
  readonly #credential: TokenCredential;
  readonly #clock: WallClock;
  #held: HeldToken = noToken;

  constructor(credential: TokenCredential, clock: WallClock) {
    this.#credential = credential;
    this.#clock = clock;
  }

  async token(signal: AbortSignal): Promise<string> {
    const held = this.#held.at(this.#clock.Date.now());
    if (held !== undefined) return held;
    const given = await untilAborted(
      this.#credential.getToken(GRAPH_SCOPE, { abortSignal: signal }),
      signal,
    );
    if (given === null)
      throw new Error('The credential gave no token for Microsoft Graph');
    this.#held = new KeptToken(given);
    return given.token;
  }
}

/** The token to send at the time `now`, or undefined when a new one is due. */
interface HeldToken {
  at(now: number): string | undefined;
}

const noToken: HeldToken = { at: () => undefined };

class KeptToken implements HeldToken {
  readonly #token: string;
  readonly #renewAt: number;

  constructor({
    token,
    expiresOnTimestamp,
    refreshAfterTimestamp = Infinity,
  }: AccessToken) {
    this.#token = token;
    this.#renewAt = Math.min(
      refreshAfterTimestamp,
      expiresOnTimestamp - RENEWAL_OFFSET_MS,
    );
  }

  at(now: number): string | undefined {
    return now < this.#renewAt ? this.#token : undefined;
  }
}
