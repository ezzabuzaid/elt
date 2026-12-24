import { Command, ExitError } from '@zukhruf/process';

import { ContainerFormat, type PartReader } from './container-format.ts';
import type { FileHead } from './file-head.ts';

// An archive bigger than this, unpacked, fails its file instead of filling
// the disk, as Apache Tika stops a zip bomb.
const largest = 2 * 1024 ** 3;

// The archives that libarchive, macOS's /usr/bin/tar, unpacks: zip and the
// formats built on it, such as an EPUB book, tar, and 7z. Every regular file
// in one is content. A zip whose format names its content parts, such as an
// Office file or a Wallet pass, is a PackageFormat.
export class ArchiveFormat extends ContainerFormat {
  readonly identity = 'archive-v1';
  protected override readonly extensions = ['zip', 'epub', 'tar', 'tgz', '7z'];

  protected override hasSignature(head: FileHead): boolean {
    return (
      head.startsWith(0x50, 0x4b, 0x03, 0x04) ||
      head.startsWith(0x37, 0x7a, 0xbc, 0xaf, 0x27, 0x1c) ||
      head.ascii.slice(257, 262) === 'ustar'
    );
  }

  override unpack(
    path: string,
    folder: string,
    signal?: AbortSignal,
  ): Promise<void> {
    return unpackArchive(path, folder, signal);
  }

  override reader(): PartReader {
    return 'found';
  }
}

// Writes the files of the archive at path into folder. bsdtar refuses an
// entry with an absolute path or `..`, so nothing lands outside the folder.
export async function unpackArchive(
  path: string,
  folder: string,
  signal?: AbortSignal,
): Promise<void> {
  const size = await unpackedSize(path, signal);
  if (size > largest)
    throw new Error(
      `The archive unpacks to ${size} bytes, more than the ${largest} it may.`,
    );
  await tar(['-x', '-f', path, '-C', folder], signal);
}

// The size of the entries, as the archive declares them: the fifth column of
// bsdtar's verbose list, as ls -l prints it.
async function unpackedSize(
  path: string,
  signal?: AbortSignal,
): Promise<number> {
  const stdout = await tar(['-t', '-v', '-f', path], signal);
  let size = 0;
  for (const line of stdout.split('\n'))
    size += Number(line.trim().split(/\s+/)[4] ?? 0) || 0;
  return size;
}

// Runs tar to its end and gives what it printed.
async function tar(
  args: readonly string[],
  signal: AbortSignal | undefined,
): Promise<string> {
  const run = await new Command('/usr/bin/tar', args, {
    name: 'tar',
    env: {},
    clock: globalThis,
  }).run({ signal });
  if (run.exitCode !== 0) throw new ExitError('tar', run);
  return run.stdout;
}
