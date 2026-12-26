import { Lock } from '@zukhruf/async';
import type { OAuth2Client } from 'google-auth-library';
import pMemoize from 'p-memoize';

import type { GoogleOAuthApp } from './app.ts';
import type { GoogleOAuthCredential } from './credential.ts';
import {
  GoogleGrantMissingError,
  GoogleGrantRevokedError,
  GoogleRefusalError,
} from './errors.ts';
import { GoogleGrantSession } from './grant-session.ts';
import type { GoogleGrantStore } from './grant-store.ts';
import { GoogleGrant } from './grant.ts';

/**
 * Opens sessions over stored grants. One instance per process; the host
 * constructs it with its store and the installed app.
 *
 * A refresh token Google rotates is written back through the store. Writes
 * run one at a time in order, and the client's own transporter waits for the
 * writes in line before it returns any response (gaxios response
 * interceptors, `node_modules/gaxios/build/cjs/src/gaxios.js`
 * `#applyResponseInterceptors`). A failed write rejects the next response,
 * which is the request that triggered the rotation, with the write error; the
 * writes after it still run (#4525). Nothing is logged or swallowed.
 */
export class GoogleGrantOpener {
  readonly #app: GoogleOAuthApp;
  readonly #store: GoogleGrantStore;

  constructor(options: {
    readonly app: GoogleOAuthApp;
    readonly store: GoogleGrantStore;
  }) {
    this.#app = options.app;
    this.#store = options.store;
  }

  /**
   * The session for the grant stored under `ref`, whose tokens carry only
   * `scopes`. Concurrent callers for one ref and the same scopes share a
   * single read and refresh. The first refresh has run before this resolves.
   */
  readonly open = pMemoize(
    (ref: string, scopes: readonly string[]) => this.#open(ref, scopes),
    // Nothing is kept: only concurrent opens share one, and the next open
    // reads the grant again.
    { cache: false, cacheKey: (key) => JSON.stringify(key) },
  );

  revoke(credential: GoogleOAuthCredential): Promise<void> {
    return this.#app.revoke(new GoogleGrant(credential));
  }

  async #open(
    ref: string,
    scopes: readonly string[],
  ): Promise<GoogleGrantSession> {
    const grant = GoogleGrant.parse(await this.#store.read(ref));
    if (!grant) throw new GoogleGrantMissingError(ref);
    const writes = new Lock();
    let failed: { readonly error: unknown } | undefined;
    const client = this.#app.client(grant, scopes, (rotated) => {
      // The failure is kept inside the work, so it is set before the lock
      // passes to the wait in line below.
      void writes.run(
        async () => {
          try {
            await this.#store.write(ref, rotated);
          } catch (error) {
            failed = { error };
          }
        },
        { signal: undefined },
      );
    });
    const persisted = async () => {
      // FIFO: this runs after every write queued before it.
      await writes.run(async () => {}, { signal: undefined });
      if (!failed) return;
      const { error } = failed;
      failed = undefined;
      throw error;
    };
    client.transporter.interceptors.response.add({
      resolved: async (response) => {
        await persisted();
        return response;
      },
    });
    try {
      await this.#assertUsable(client);
    } finally {
      // An answer that is refused can still have rotated the refresh token. Its
      // write ends before this settles, and the error of the store wins: a
      // rotated token that is not stored is the more serious failure.
      await persisted();
    }
    return new GoogleGrantSession(grant, client);
  }

  /** Proves the grant still refreshes before any work is queued on it. */
  async #assertUsable(client: OAuth2Client): Promise<void> {
    try {
      await client.getAccessToken();
    } catch (error) {
      if (
        error instanceof GoogleRefusalError &&
        GoogleGrantRevokedError.matches(error)
      ) {
        throw new GoogleGrantRevokedError({ cause: error });
      }
      throw error;
    }
  }
}
