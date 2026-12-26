import { createWriteStream } from 'node:fs';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';

import { GoogleClientError } from './errors.ts';
import type { GoogleRequester } from './requester.ts';

/**
 * Writes the body of a GET to `path` as it arrives, so a large file is never
 * held in memory. A refusal rejects with the error of the requester before
 * any file is made; `statusOf`, `reasonsOf` and `messageOf` read it. An
 * abort rejects with the reason of the signal, also while the body arrives.
 */
export async function download(
  requester: GoogleRequester,
  request: {
    readonly url: string;
    readonly headers?: Readonly<Record<string, string>>;
    readonly signal?: AbortSignal;
  },
  path: string,
): Promise<void> {
  const { data } = await requester.request({
    ...request,
    responseType: 'stream',
  });
  if (!(data instanceof Readable)) {
    // The path and the query of the address can hold a secret.
    const address = URL.parse(request.url);
    throw new GoogleClientError(
      address === null
        ? 'Google returned no content for an address that is not a URL'
        : `Google returned no content for a file on ${address.host}`,
    );
  }
  try {
    await pipeline(data, createWriteStream(path), { signal: request.signal });
  } catch (error) {
    // The stream of the body gives an AbortError of its own.
    request.signal?.throwIfAborted();
    throw error;
  }
}
