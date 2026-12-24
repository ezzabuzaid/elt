import { createHash } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { copyFile, readFile, readdir, stat } from 'node:fs/promises';
import { basename, join, relative, sep } from 'node:path';

import { FileStamp } from '@zukhruf/fs';

import { type PlistValue, readPlist } from '@eltjs/codec-plist';

import type { IndexedAttachment } from './envelope-index.ts';
import { MailChangingError, MailSchemaError } from './errors.ts';
import { plistList, plistObject, requiredString } from './mail-plists.ts';

// One file of Mail's store as it stood when the store was listed. Every read
// of a message or an attachment compares the file's stamp before and after, so
// a file Mail changes or removes while it is read fails the read. Its fingerprint is what a copy of
// the store on another disk or Mac keeps: size and mtime, as rsync's quick
// check and git's core.checkStat=minimal compare files. A stamp holds the
// device, inode and ctime too, which a copy changes.
export class MailFile {
  readonly path: string;
  readonly size: number;
  readonly fingerprint: string;
  readonly #stamp: FileStamp;

  private constructor(
    path: string,
    size: number,
    stamp: FileStamp,
    fingerprint: string,
  ) {
    this.path = path;
    this.size = size;
    this.#stamp = stamp;
    this.fingerprint = fingerprint;
  }

  // The stamp comes first: a change after it fails the first read, so the
  // size and fingerprint are never older than the stamp that read compares.
  static async inspect(path: string): Promise<MailFile> {
    const stamp = await FileStamp.read(path);
    const info = await stat(path, { bigint: true });
    if (!info.isFile())
      throw new MailSchemaError(`Mail content is not a regular file: ${path}`);
    return new MailFile(
      path,
      Number(info.size),
      stamp,
      `${info.size}:${info.mtimeNs}`,
    );
  }

  async assertUnchanged(): Promise<void> {
    const current = await FileStamp.read(this.path);
    if (current.modifiedAt === undefined)
      throw new MailChangingError(
        `Mail removed a file during extraction: ${this.path}`,
      );
    if (!current.equals(this.#stamp))
      throw new MailChangingError(
        `Mail changed a file during extraction: ${this.path}`,
      );
  }

  // SHA-256 of the bytes as lowercase hexadecimal.
  async hash(): Promise<string> {
    await this.assertUnchanged();
    const hash = createHash('sha256');
    const chunks: AsyncIterable<Buffer> = createReadStream(this.path);
    for await (const chunk of chunks) hash.update(chunk);
    await this.assertUnchanged();
    return hash.digest('hex');
  }

  async copyTo(target: string): Promise<void> {
    await this.assertUnchanged();
    await copyFile(this.path, target);
    await this.assertUnchanged();
  }
}

// What read makes of the file as it stands now, not as it was listed: a
// property list or a signature stands alone, so a newer version is as good,
// and while Mail is open it often writes the Info.plist of a mailbox again. A
// file that changes while it is read, which can also give read half a file, is
// read again; one that changes in each of three reads fails.
async function readCurrent<T>(
  path: string,
  read: (path: string) => Promise<T>,
): Promise<T> {
  for (let attempt = 1; ; attempt++) {
    const before = await FileStamp.read(path);
    if (before.modifiedAt === undefined)
      throw new MailChangingError(
        `Mail removed a file during extraction: ${path}`,
      );
    const [result] = await Promise.allSettled([read(path)]);
    const after = await FileStamp.read(path);
    if (after.equals(before)) {
      if (result.status === 'rejected') throw result.reason;
      return result.value;
    }
    if (attempt === 3)
      throw new MailChangingError(
        `Mail changed a file during each of ${attempt} reads: ${path}`,
      );
  }
}

// A rule in MailData/SyncedRules.plist or UnsyncedRules.plist. The file is
// an array that enforces no identity, so a rule is its scope and its place in
// that array; two rules can share a RuleId.
type MailRule = {
  readonly scope: 'Synced' | 'Unsynced';
  readonly position: number;
  readonly ruleId: string;
  readonly dictionary: Readonly<Record<string, PlistValue>>;
  // The value MailData/RulesActiveState.plist stores for the rule, as stored;
  // null when that file is absent or has no entry for it.
  readonly enabled: PlistValue | null;
  // Its Criteria list, checked only when asked.
  conditions(): PlistValue[];
};

// A smart mailbox in MailData/SyncedSmartMailboxes.plist, nested ones
// included. The tree enforces no identity, so a smart mailbox is its path:
// the position in each list from the top, joined by slashes ("0/1"). Two
// smart mailboxes can share a MailboxID.
type SmartMailbox = {
  readonly path: string;
  // The path of the smart mailbox whose MailboxChildren holds this one; null
  // at the top.
  readonly parentPath: string | null;
  readonly mailboxId: string;
  readonly dictionary: Readonly<Record<string, PlistValue>>;
  // Its MailboxCriteria list, checked only when asked.
  conditions(): PlistValue[];
};

type MailSignature = { readonly name: string; readonly content: string };

// Code-unit order, not locale order, so the listing is the same everywhere.
function compareCodeUnits(a: string, b: string): number {
  if (a < b) return -1;
  if (a > b) return 1;
  return 0;
}

const criteria =
  (dictionary: Record<string, PlistValue>, key: string) => () => {
    const value = dictionary[key];
    return value === undefined ? [] : plistList(value);
  };

// Pre-order: each smart mailbox before its children, which are checked only
// once it has been read.
function* smartMailboxTree(
  entries: PlistValue[],
  parentPath: string | null,
): Generator<SmartMailbox, void, undefined> {
  for (const [position, entry] of entries.entries()) {
    const dictionary = plistObject(entry);
    const path =
      parentPath === null ? String(position) : `${parentPath}/${position}`;
    yield {
      path,
      parentPath,
      mailboxId: requiredString(dictionary, 'MailboxID'),
      dictionary,
      conditions: criteria(dictionary, 'MailboxCriteria'),
    };
    if (dictionary.MailboxChildren !== undefined)
      yield* smartMailboxTree(plistList(dictionary.MailboxChildren), path);
  }
}

// The files of one Mail version folder, listed once: each indexed message's
// .emlx, the attachments Mail downloads apart from their message, property
// lists and signatures. A file listed here that later changes or disappears
// fails its read; one that was absent is absent for the whole read.
export class MailFiles {
  readonly directory: string;
  // By message ROWID: <id>.emlx, or <id>.partial.emlx when its attachments
  // are downloaded apart.
  readonly messages: ReadonlyMap<string, MailFile>;
  // By "<message>:<part>": the files under Attachments/<message>/<part>/, in
  // listing order.
  readonly attachments: ReadonlyMap<string, readonly MailFile[]>;
  readonly signatures: readonly MailFile[];
  // By path relative to the version folder.
  readonly #plists: ReadonlyMap<string, MailFile>;

  private constructor(
    directory: string,
    messages: ReadonlyMap<string, MailFile>,
    attachments: ReadonlyMap<string, readonly MailFile[]>,
    plists: ReadonlyMap<string, MailFile>,
    signatures: readonly MailFile[],
  ) {
    this.directory = directory;
    this.messages = messages;
    this.attachments = attachments;
    this.#plists = plists;
    this.signatures = signatures;
  }

  static async read(directory: string): Promise<MailFiles> {
    const messages = new Map<string, MailFile>();
    const attachments = new Map<string, MailFile[]>();
    const plists = new Map<string, MailFile>();
    const signatures: MailFile[] = [];
    const entries = await readdir(directory, {
      recursive: true,
      withFileTypes: true,
    });
    for (const entry of entries) {
      if (!entry.isFile()) continue;
      const filePath = join(entry.parentPath, entry.name);
      const segments = relative(directory, filePath).split(sep);
      const attachment = segments.indexOf('Attachments');
      if (/^\d+(?:\.partial)?\.emlx$/.test(entry.name)) {
        const id = entry.name.slice(0, entry.name.indexOf('.'));
        if (messages.has(id))
          throw new MailSchemaError(
            `Mail has more than one file for indexed message ${id}`,
          );
        messages.set(id, await MailFile.inspect(filePath));
      } else if (attachment !== -1 && segments.length >= attachment + 4) {
        const key = segments.slice(attachment + 1, attachment + 3).join(':');
        const files = attachments.get(key);
        const file = await MailFile.inspect(filePath);
        if (files === undefined) attachments.set(key, [file]);
        else files.push(file);
      } else if (entry.name.endsWith('.plist')) {
        plists.set(
          relative(directory, filePath),
          await MailFile.inspect(filePath),
        );
      } else if (entry.name.endsWith('.mailsignature')) {
        signatures.push(await MailFile.inspect(filePath));
      }
    }
    return new MailFiles(directory, messages, attachments, plists, signatures);
  }

  // The file's path relative to the version folder.
  relative(file: MailFile): string {
    return relative(this.directory, file.path);
  }

  // The Info.plist of each .mbox folder, by relative path.
  mailboxProperties(): MailFile[] {
    return this.#plistsWhere(
      (path) =>
        path.endsWith('/Info.plist') &&
        path.split('/').some((part) => part.endsWith('.mbox')),
    );
  }

  // The property lists under a MailData or Signatures folder, by relative
  // path, except caches: RemoteContentURLCache and BiomeStream.
  configuration(): MailFile[] {
    return this.#plistsWhere(
      (path) =>
        /(?:^|\/)(?:Signatures|MailData)\//.test(path) &&
        !/(?:RemoteContentURLCache|BiomeStream)\//.test(path),
    );
  }

  async plist(file: MailFile): Promise<PlistValue> {
    return readCurrent(file.path, readPlist);
  }

  async signature(file: MailFile): Promise<MailSignature> {
    const content = await readCurrent(file.path, (path) =>
      readFile(path, 'utf8'),
    );
    return { name: basename(file.path, '.mailsignature'), content };
  }

  // The file Mail downloaded for an attachment its index records, or
  // undefined before it arrives.
  indexedFile(attachment: IndexedAttachment): MailFile | undefined {
    const { message, attachmentId } = attachment;
    if (
      typeof attachmentId !== 'string' ||
      !/^\d+(?:\.\d+)*$/.test(attachmentId)
    )
      throw new MailSchemaError(
        `Invalid indexed Mail attachment part ${message}:${String(attachmentId)}`,
      );
    const key = `${message}:${attachmentId}`;
    const candidates = this.attachments.get(key);
    if (candidates !== undefined && candidates.length !== 1)
      throw new MailSchemaError(`Ambiguous indexed Mail attachment ${key}`);
    return candidates?.[0];
  }

  // Synced rules, then unsynced ones, each with its active state. The
  // active-state file is checked before the first rule.
  async *rules(): AsyncGenerator<MailRule, void, undefined> {
    const activeValue = await this.#plistAt('MailData/RulesActiveState.plist');
    const active = activeValue === null ? null : plistObject(activeValue);
    for (const scope of ['Synced', 'Unsynced'] as const) {
      const value = await this.#plistAt(`MailData/${scope}Rules.plist`);
      if (value === null) continue;
      for (const [position, entry] of plistList(value).entries()) {
        const dictionary = plistObject(entry);
        const ruleId = requiredString(dictionary, 'RuleId');
        yield {
          scope,
          position,
          ruleId,
          dictionary,
          enabled: active?.[ruleId] ?? null,
          conditions: criteria(dictionary, 'Criteria'),
        };
      }
    }
  }

  async *smartMailboxes(): AsyncGenerator<SmartMailbox, void, undefined> {
    const value = await this.#plistAt('MailData/SyncedSmartMailboxes.plist');
    if (value === null) return;
    yield* smartMailboxTree(plistList(value), null);
  }

  // A property list by relative path. One that did not exist when the store
  // was listed holds no entries; one that disappears or fails parsing since
  // is an error.
  async #plistAt(path: string): Promise<PlistValue | null> {
    const file = this.#plists.get(path);
    return file === undefined ? null : this.plist(file);
  }

  #plistsWhere(matches: (path: string) => boolean): MailFile[] {
    return [...this.#plists]
      .filter(([path]) => matches(path))
      .sort(([a], [b]) => compareCodeUnits(a, b))
      .map(([, file]) => file);
  }
}
