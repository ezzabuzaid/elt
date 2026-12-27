import { type Clock, untilAborted } from '@zukhruf/async';

import { GoogleOAuthApp } from '../../app.ts';
import { GoogleConsent } from '../../consent.ts';
import { GoogleGrantRevokedError } from '../../errors.ts';
import { GoogleGrantOpener } from '../../grant-opener.ts';
import { GoogleGrantVault } from '../../grant-vault.ts';
import type { GoogleRequester } from '../../requester.ts';
import { GrantFiles } from './grant-files.ts';
import { listenForCallback } from './loopback-callback.ts';
import { openBrowser as openInBrowser } from './open-browser.ts';

// The grant directory already belongs to one OS user, so one local user id is
// enough; the vault hashes it before it reaches a file name.
const USER = 'local';

export type GoogleSessionOptions = {
  /** A Desktop-type OAuth client; its project is billed for API quota. */
  readonly clientId: string;
  readonly clientSecret: string;
  readonly scopes: readonly string[];
  /** Where the host keeps this user's grants. */
  readonly directory: string;
  readonly openBrowser?: (url: string) => Promise<void>;
  readonly timeoutMs?: number;
  /**
   * The clock that the sign-in and each request of the session time out on: an
   * app gives globalThis.
   */
  readonly clock: Clock;
  /**
   * Stops the session: it rejects with the signal's reason, and the wait for
   * the browser ends with it. A request that Google already has ends by itself,
   * so a consent that the user gave before the stop can be stored after it.
   */
  readonly signal?: AbortSignal;
};

/**
 * An authenticated requester for the stored Google grant. Consent runs only
 * when no stored grant covers the scopes, or when Google no longer honors the
 * stored one; every refresh is written back before the call that caused it
 * returns.
 */
export async function googleSession({
  clientId,
  clientSecret,
  scopes,
  directory,
  openBrowser = openInBrowser,
  timeoutMs,
  clock,
  signal,
}: GoogleSessionOptions): Promise<GoogleRequester> {
  if (!clientId || !clientSecret)
    throw new TypeError('A Google session needs an OAuth client id and secret');
  const app = new GoogleOAuthApp({ clientId, clientSecret, clock });
  const store = new GrantFiles(directory);
  const consent = new GoogleConsent({ app, vault: vaultOver(store) });
  const opener = new GoogleGrantOpener({ app, store });

  const open = async (ref: string): Promise<GoogleRequester> => {
    signal?.throwIfAborted();
    return (await untilAborted(opener.open(ref, scopes), signal)).client;
  };

  const authorize = async (): Promise<string> => {
    using listener = await listenForCallback({
      ...(timeoutMs === undefined ? {} : { timeoutMs }),
      clock,
    });
    const { ticket, url } = await consent.begin(USER, scopes, {
      differentAccount: false,
      redirectUri: listener.redirectUri,
    });
    signal?.throwIfAborted();
    // The wait can end while the browser still opens, by the signal or by the
    // timeout, so both are waited for as one.
    const [callbackUrl] = await untilAborted(
      Promise.all([listener.callback(ticket.flow.state), openBrowser(url)]),
      signal,
    );
    const finished = consent.finish(ticket, callbackUrl);
    return (await untilAborted(finished, signal)).ref;
  };

  const current = await consent.current(USER, scopes, {
    differentAccount: false,
  });
  if (!current) return open(await authorize());
  try {
    return await open(current.ref);
  } catch (error) {
    // Revoked consent, an expired refresh token, or a Workspace
    // re-authentication demand: the only remedy is to connect again.
    if (!(error instanceof GoogleGrantRevokedError)) throw error;
    return open(await authorize());
  }
}

/**
 * What the grant files say of a sign-in, which is not what Google says:
 * `stored` is a grant of this client that covers the scopes, and Google can
 * have revoked it since. Each other answer means that `googleSession` asks for
 * consent: `fewer-scopes` is a grant of this client that does not cover them
 * all, `other-client` a grant that another client got, and `none` no grant.
 */
export type StoredGoogleGrant =
  | {
      readonly kind: 'stored';
      /** The Google account that signed in. */
      readonly account: { readonly email: string; readonly id: string };
    }
  | { readonly kind: 'fewer-scopes' }
  | { readonly kind: 'other-client' }
  | { readonly kind: 'none' };

/**
 * Whether `googleSession` has a stored grant for the same client, scopes and
 * directory. It looks at the files only: Google gets no request and no browser
 * opens. It rejects when a file holds something that is not a grant.
 */
export async function storedGoogleGrant({
  clientId,
  scopes,
  directory,
}: Pick<
  GoogleSessionOptions,
  'clientId' | 'scopes' | 'directory'
>): Promise<StoredGoogleGrant> {
  const active = await vaultOver(new GrantFiles(directory)).active(USER);
  if (active === undefined) return { kind: 'none' };
  const { grant } = active;
  if (grant.credential.clientId !== clientId) return { kind: 'other-client' };
  return grant.covers(scopes)
    ? { kind: 'stored', account: grant.account }
    : { kind: 'fewer-scopes' };
}

function vaultOver(store: GrantFiles): GoogleGrantVault {
  return new GoogleGrantVault({ directory: 'google', store });
}
