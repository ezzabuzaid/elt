import { type FileHandle, open, stat } from 'node:fs/promises';

import { isErrno } from '@zukhruf/fs';

import {
  type FailureType,
  type FileContent,
  FileStorage,
  StoredFileMissingError,
} from '@eltjs/elt';

import type { Folder } from './folder.ts';

// The files of a DirectorySource where the user keeps them. It saves no
// bytes: a ref is the file state and the path of the original, so an original
// that changed is not the file of its earlier ref (ADR 0005).
export class OriginalFiles extends FileStorage {
  readonly identity = JSON.stringify({ type: 'original-files' });
  readonly reference =
    'State and path of the original file, which stays where the user keeps it. A file that changes gets a new reference. Not a URL or extracted text.';
  readonly #folders: readonly Folder[];

  constructor(folders: readonly Folder[]) {
    super();
    this.#folders = folders;
  }

  override async save(_scope: string, { path }: FileContent): Promise<string> {
    if (!this.#folders.some((folder) => folder.holds(path)))
      throw new TypeError(
        `${path} is in no folder of the source, so it is not an original`,
      );
    return `${await fileState(path)}${path}`;
  }

  // The original itself, so its dispose does nothing.
  override async open(
    ref: string,
  ): Promise<{ readonly path: string } & AsyncDisposable> {
    const { path, file } = await this.#original(ref);
    await file.close();
    return { path, [Symbol.asyncDispose]: async () => {} };
  }

  override async head(ref: string, length: number): Promise<Uint8Array> {
    const original = await this.#original(ref);
    await using file = original.file;
    const bytes = new Uint8Array(length);
    const { bytesRead } = await file.read(bytes, 0, length, 0);
    return bytes.subarray(0, bytesRead);
  }

  // A file that went away before its save heals at the next listing.
  override failureType(error: unknown): FailureType {
    if (isErrno(error, 'ENOENT')) return 'transient';
    return isRefusal(error) ? 'config' : 'system';
  }

  override async flush(): Promise<void> {}

  // The originals are the user's, so no original is ever removed.
  override async retain(): Promise<void> {}

  override async [Symbol.asyncDispose](): Promise<void> {}

  async #original(
    ref: string,
  ): Promise<{ readonly path: string; readonly file: FileHandle }> {
    const path = ref.slice(ref.indexOf('/'));
    try {
      // The state comes first: an open of a pipe that took the place of the
      // file waits for a writer.
      if (`${await fileState(path)}${path}` === ref)
        return { path, file: await open(path) };
    } catch (cause) {
      throw missing(path, cause);
    }
    throw new StoredFileMissingError(
      `${path} changed after it was loaded, so the next run reads it again.`,
    );
  }
}

async function fileState(path: string): Promise<string> {
  const { size, mtimeNs, ctimeNs } = await stat(path, { bigint: true });
  return `${size}:${mtimeNs}:${ctimeNs}`;
}

// The error of an original that is gone or refused, and cause itself for a
// failure that is not of this one file, such as too many open files.
function missing(path: string, cause: unknown): unknown {
  if (isErrno(cause, 'ENOENT') || isErrno(cause, 'ENOTDIR'))
    return new StoredFileMissingError(
      `${path} was deleted or moved after it was loaded.`,
      { cause },
    );
  if (isRefusal(cause))
    return new StoredFileMissingError(
      `${path} cannot be read, because this process has no access to it.`,
      { cause },
    );
  return cause;
}

function isRefusal(error: unknown): boolean {
  return isErrno(error, 'EACCES') || isErrno(error, 'EPERM');
}
