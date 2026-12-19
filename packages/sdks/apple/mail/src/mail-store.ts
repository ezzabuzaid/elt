import { StoreUnavailableError } from '@eltjs/sdk-macos-app-database';

import { appDatabase, mailStore } from './app-database.ts';
import { EnvelopeIndex } from './envelope-index.ts';
import { MailFiles } from './mail-files.ts';
import { MailVersionDirectory, envelopeIndexPath } from './mail-location.ts';
import { MailVersion } from './mail-version.ts';

// One read of Mail's current version folder: its index pinned to one moment,
// and its files listed once. The two are separate: Mail writes files apart
// from the index, so a file read checks the file's version around it.
export class MailSnapshot implements Disposable {
  readonly directory: string;
  readonly index: EnvelopeIndex;
  readonly files: MailFiles;

  constructor(directory: string, index: EnvelopeIndex, files: MailFiles) {
    this.directory = directory;
    this.index = index;
    this.files = files;
  }

  [Symbol.dispose](): void {
    this.index[Symbol.dispose]();
  }
}

// Mail's store under its root, such as ~/Library/Mail, read without Mail,
// which need not run.
export class MailStore {
  readonly root: string;
  readonly #versionDirectory: MailVersionDirectory;

  constructor(root: string) {
    this.root = root;
    this.#versionDirectory = new MailVersionDirectory(root);
  }

  // The current version folder, such as ~/Library/Mail/V10.
  directory(): Promise<string> {
    return this.#versionDirectory.read();
  }

  async open(): Promise<MailSnapshot> {
    const directory = await this.directory();
    const index = this.#atRoot(
      () => new EnvelopeIndex(envelopeIndexPath(directory)),
    );
    try {
      return new MailSnapshot(
        directory,
        index,
        await MailFiles.read(directory),
      );
    } catch (error) {
      index[Symbol.dispose]();
      throw error;
    }
  }

  // A probe whose current value changes when the store does.
  version(): MailVersion {
    return new MailVersion(this.root, this.#versionDirectory);
  }

  // When Mail last wrote the index of its current version folder. Mail's
  // daemon writes it while Mail.app is closed too.
  async lastWrite(): Promise<Date> {
    const directory = await this.directory();
    return appDatabase.lastWrite(envelopeIndexPath(directory));
  }

  // Full Disk Access covers the whole store, so an index this process cannot
  // open names the store's root.
  #atRoot<T>(open: () => T): T {
    try {
      return open();
    } catch (error) {
      if (error instanceof StoreUnavailableError)
        throw new StoreUnavailableError(mailStore, this.root, error.cause);
      throw error;
    }
  }
}
