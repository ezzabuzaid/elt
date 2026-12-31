import { type WallClock, delay } from '@zukhruf/async';
import { z } from 'zod';

import type { CollectionPage } from './collection-page.ts';
import { GraphError, SharePointAccessError } from './errors.ts';
import { retryWait } from './graph-retry.ts';
import {
  ClientSecretTokens,
  CredentialTokens,
  type GraphTokens,
  type SharePointSignIn,
} from './sign-in.ts';

const GRAPH = 'https://graph.microsoft.com/v1.0';

/**
 * The Microsoft Entra tenant that owns the sites, how the app signs in to it,
 * and the clock that the retries wait on: `globalThis` in production, a fake
 * clock in a test.
 */
export type SharePointClientOptions = {
  readonly tenantId: string;
  readonly signIn: SharePointSignIn;
  readonly clock: WallClock;
};

/** The GET requests of one app to Microsoft Graph, with its app-only token. */
export class Graph {
  readonly #tokens: GraphTokens;
  readonly #clock: WallClock;

  constructor({ tenantId, signIn, clock }: SharePointClientOptions) {
    this.#tokens =
      signIn.kind === 'clientSecret'
        ? new ClientSecretTokens(tenantId, signIn.clientId, signIn.clientSecret)
        : new CredentialTokens(signIn.credential, clock);
    this.#clock = clock;
  }

  /**
   * A GET of `target`: a path under v1.0, or a link that Graph gave, such as
   * a nextLink. A 401 or 403 fails with a SharePointAccessError that names
   * `resource`; every other refusal fails with a GraphError.
   */
  async get(
    target: string,
    resource: string,
    signal: AbortSignal,
  ): Promise<Response> {
    const url = graphUrl(target);
    for (let attempt = 1; ; attempt += 1) {
      const response = await fetch(url, {
        headers: {
          authorization: `Bearer ${await this.#tokens.token(signal)}`,
        },
        signal,
      });
      if (response.ok) return response;
      const wait = retryWait(response, attempt, this.#clock.Date.now());
      if (wait === undefined) {
        const cause = await GraphError.of(response);
        if (cause.status === 401 || cause.status === 403)
          throw new SharePointAccessError(resource, { cause });
        throw cause;
      }
      await response.body?.cancel();
      await delay(wait, { clock: this.#clock, signal });
    }
  }

  async json<T>(
    target: string,
    schema: z.ZodType<T>,
    resource: string,
    signal: AbortSignal,
  ): Promise<T> {
    return schema.parse(
      await (await this.get(target, resource, signal)).json(),
    );
  }

  /**
   * The pages of a collection from `first`, a path under v1.0 or the
   * `@odata.nextLink` of an earlier page, until the page with no next link.
   */
  async *pages<T>(
    first: string,
    item: z.ZodType<T>,
    resource: string,
    signal: AbortSignal,
  ): AsyncGenerator<CollectionPage<T>, void, undefined> {
    const page = z.object({
      value: z.array(item),
      '@odata.nextLink': z.string().optional(),
    });
    for (let next: string | undefined = first; next !== undefined;) {
      const body: z.infer<typeof page> = await this.json(
        next,
        page,
        resource,
        signal,
      );
      next = body['@odata.nextLink'];
      yield next === undefined
        ? { items: body.value }
        : { items: body.value, nextLink: next };
    }
  }

  /** Every item of a collection, page after page of `@odata.nextLink`. */
  async collection<T>(
    path: string,
    item: z.ZodType<T>,
    resource: string,
    signal: AbortSignal,
  ): Promise<readonly T[]> {
    const items: T[] = [];
    for await (const page of this.pages(path, item, resource, signal))
      items.push(...page.items);
    return items;
  }
}

// The bearer token goes only to Graph: a link from anywhere else is refused
// before a request is sent.
function graphUrl(target: string): string {
  if (target.startsWith('/')) return `${GRAPH}${target}`;
  if (target.startsWith(`${GRAPH}/`)) return target;
  throw new TypeError(`${target} is not a Microsoft Graph v1.0 link`);
}
