import { mkdir, readFile, rm } from 'node:fs/promises';
import { dirname, isAbsolute, relative, resolve } from 'node:path';

import { atomicWrite, isErrno } from '@zukhruf/fs';

import type { GoogleOAuthCredential } from '../../credential.ts';
import type {
  GoogleActiveGrantPointer,
  GoogleGrantVaultStore,
} from '../../grant-store.ts';
import { parsed } from './google-errors.ts';

/**
 * Grants as owner-only JSON files under one directory, the same posture gcloud
 * uses for its own refresh token. A write replaces the file in one step, so a
 * crash leaves the previous grant rather than a torn one.
 */
export class GrantFiles implements GoogleGrantVaultStore {
  readonly directory: string;

  constructor(directory: string) {
    if (!directory) throw new TypeError('Grant files need a directory');
    this.directory = resolve(directory);
    Object.freeze(this);
  }

  async read(ref: string): Promise<unknown> {
    let text: string;
    try {
      text = await readFile(this.#path(ref), 'utf8');
    } catch (error) {
      if (isErrno(error, 'ENOENT')) return undefined;
      throw error;
    }
    const value = parsed(text);
    if (value === undefined)
      throw new Error(`The stored Google grant is not JSON: ${ref}`);
    return value;
  }

  async write(
    ref: string,
    value: GoogleOAuthCredential | GoogleActiveGrantPointer,
  ): Promise<void> {
    const path = this.#path(ref);
    await mkdir(dirname(path), { mode: 0o700, recursive: true });
    // The write retries only a busy file on Windows: real time, as no caller
    // has another correct value.
    await atomicWrite(path, JSON.stringify(value), {
      clock: globalThis,
      mode: 0o600,
    });
  }

  async remove(ref: string): Promise<void> {
    await rm(this.#path(ref), { force: true });
  }

  #path(ref: string): string {
    const path = resolve(this.directory, ref);
    const inside = relative(this.directory, path);
    if (!inside || inside.startsWith('..') || isAbsolute(inside))
      throw new TypeError(`Grant ref escapes the grant directory: ${ref}`);
    return path;
  }
}
