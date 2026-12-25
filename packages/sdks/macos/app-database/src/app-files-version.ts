import { TargetGauge } from '@zukhruf/async';
import { FileStamps, isMissingFileError, isPermissionError } from '@zukhruf/fs';

// What a change watcher reads of one store of an app that the app writes as
// files, such as a property list it rewrites whole: the file stamps of its
// files. files lists them at each read, so a file the app adds is a change,
// and a missing file has a stamp of its own. A store whose files cannot be
// listed because their folder is not there, or that macOS keeps from a process
// without Full Disk Access, is unavailable. The stamps are read synchronously,
// as data_version is: Node serves every asynchronous file call from one small
// pool of threads, and other work that held them made these checks run out of
// their time (#9857).
export class AppFilesVersion extends TargetGauge<string> {
  readonly #files: () => readonly string[];

  constructor(files: () => readonly string[]) {
    super();
    this.#files = files;
  }

  protected async readTarget(): Promise<string> {
    return String(FileStamps.readSync(this.#files()));
  }

  protected unavailable(error: unknown): boolean {
    return isMissingFileError(error) || isPermissionError(error);
  }
}
