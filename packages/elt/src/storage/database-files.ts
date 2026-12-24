import { createHash, hash, randomUUID } from 'node:crypto';
import { open } from 'node:fs/promises';
import { join } from 'node:path';

import { Future, WaitGroup } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';

import type { FileContent } from '../core/file-content.ts';
import { fileExtension } from '../core/file-extension.ts';
import { FileStorage, StoredFileMissingError } from '../core/file-storage.ts';

// The most bytes of one chunk of a stored file, as LocalFiles streams a file:
// no file is held in memory whole, and no value of a database is near its
// largest.
const storedChunkSize = 4 * 1024 * 1024;

// The connection that a storage holds between its operations.
interface Hold<Connection extends AsyncDisposable | Disposable> {
  // The connect that the operations share, which this call starts when the
  // storage holds none.
  connecting(connect: () => Promise<Connection>): Connecting<Connection>;
  close(): Promise<void>;
}

// A storage before its first operation, after a connect that failed and
// after its dispose: it holds no connection.
class Unconnected<
  Connection extends AsyncDisposable | Disposable,
> implements Hold<Connection> {
  connecting(connect: () => Promise<Connection>): Connecting<Connection> {
    return new Connecting(Future.run(connect));
  }

  async close(): Promise<void> {}
}

// The connect that the first operation of a storage started, which each
// later operation waits for.
class Connecting<
  Connection extends AsyncDisposable | Disposable,
> implements Hold<Connection> {
  readonly connection: Future<Connection>;

  constructor(connection: Future<Connection>) {
    this.connection = connection;
  }

  connecting(): this {
    return this;
  }

  async close(): Promise<void> {
    await using stack = new AsyncDisposableStack();
    stack.use(await this.connection.wait());
  }
}

// A file storage that keeps each file in a table of the database of a
// destination, as ordered chunks of at most storedChunkSize bytes. A row of
// the table is a scope (the SHA-256 of the scope), a name (the SHA-256 of the
// bytes and the short source extension, as LocalFiles names its files), the
// place of the chunk from 0, and its bytes. An empty file is one empty chunk.
// A ref is `<scope hash>/<name>`, which names no server, so a warehouse that
// moves keeps its refs.
//
// This class owns the steps that each database shares; a subclass gives its
// connection and its SQL. The storage keeps one connection of its own, not
// the connection of a load, from its first operation to its dispose, and the
// operations that run at the same time share it. Each statement commits on
// its own: files and rows do not share a transaction, so a save is durable
// when it resolves, before the rows that name it commit.
export abstract class DatabaseFiles<
  Connection extends AsyncDisposable | Disposable,
> extends FileStorage {
  override readonly reference: string;
  readonly #table: string;
  #hold: Hold<Connection> = new Unconnected();
  // The operations that run now, which a dispose waits for.
  readonly #running = new WaitGroup();

  // table: the table as readers of the database name it.
  constructor(table: string) {
    super();
    this.#table = table;
    this.reference = `Name of a copy of the source file bytes in table ${table} of this database: the SHA-256 of its scope, a slash, and the SHA-256 of the bytes with a short source extension. Kept only while a row references it. Not the source file name, a URL or extracted text.`;
  }

  // A connection of the storage's own, whose table the subclass checks. The
  // storage connects once, so it checks the table once.
  protected abstract connect(): Promise<Connection>;

  // Inserts the one chunk of the file name of scope when scope has no file
  // name, in one statement.
  protected abstract insert(
    connection: Connection,
    scope: string,
    name: string,
    bytes: Uint8Array,
  ): Promise<void>;

  // Inserts chunk n of the file name of scope.
  protected abstract write(
    connection: Connection,
    scope: string,
    name: string,
    n: number,
    bytes: Uint8Array,
  ): Promise<void>;

  // Renames each chunk of from to to when scope has no file to, in one
  // statement.
  protected abstract rename(
    connection: Connection,
    scope: string,
    from: string,
    to: string,
  ): Promise<void>;

  protected abstract remove(
    connection: Connection,
    scope: string,
    names: readonly string[],
  ): Promise<void>;

  // The name of each file of scope: the files whose chunk 0 is stored.
  protected abstract names(
    connection: Connection,
    scope: string,
  ): Promise<readonly string[]>;

  // The first length bytes of chunk n of the file name of scope, or undefined
  // when that chunk is not stored.
  protected abstract read(
    connection: Connection,
    scope: string,
    name: string,
    n: number,
    length: number,
  ): Promise<Uint8Array | undefined>;

  // Runs work on the connection of the storage. A connect that fails leaves
  // the storage unconnected, so the next operation connects again.
  async #use<T>(work: (connection: Connection) => Promise<T>): Promise<T> {
    using _running = this.#running.add();
    const hold = this.#hold.connecting(() => this.connect());
    this.#hold = hold;
    const connection = await hold.connection.wait().catch((error: unknown) => {
      if (this.#hold === hold) this.#hold = new Unconnected();
      throw error;
    });
    return await work(connection);
  }

  // A file of one chunk, as an empty file is, has the name of its bytes
  // before it is written, so one statement inserts it, and does nothing when
  // the scope has the file. The chunks of a longer file go under a pending
  // name until the hash of all of them names the file, as LocalFiles links a
  // temporary file, so no reader sees a part of it. The rename publishes them
  // only when the scope has no file of that name, so a save again never
  // overwrites a file, and the pending chunks then go. Pending chunks that a
  // failed save leaves are not referenced, so the next retain removes them.
  override async save(scope: string, content: FileContent): Promise<string> {
    const key = hash('sha256', scope);
    const extension = fileExtension(content.path);
    return this.#use(async (connection) => {
      await using chunks = content.chunks(storedChunkSize);
      const first = await chunks.next();
      const head = first.done === true ? new Uint8Array() : first.value;
      const next = first.done === true ? first : await chunks.next();
      if (next.done === true) {
        const name = hash('sha256', head) + extension;
        await this.insert(connection, key, name, head);
        return `${key}/${name}`;
      }
      const pending = `.pending-${randomUUID()}`;
      const sha256 = createHash('sha256').update(head);
      await this.write(connection, key, pending, 0, head);
      let n = 1;
      for (
        let chunk: IteratorResult<Uint8Array> = next;
        chunk.done !== true;
        chunk = await chunks.next()
      ) {
        sha256.update(chunk.value);
        await this.write(connection, key, pending, n++, chunk.value);
      }
      const name = sha256.digest('hex') + extension;
      await this.rename(connection, key, pending, name);
      await this.remove(connection, key, [pending]);
      return `${key}/${name}`;
    });
  }

  // Each save committed its chunks before it resolved.
  override async flush(): Promise<void> {}

  // Waits for each operation that runs, then closes the connection.
  override async [Symbol.asyncDispose](): Promise<void> {
    await this.#running.wait({ signal: undefined });
    const hold = this.#hold;
    this.#hold = new Unconnected();
    await hold.close();
  }

  override async retain(
    scope: string,
    references: ReadonlySet<string>,
  ): Promise<void> {
    const key = hash('sha256', scope);
    await this.#use(async (connection) => {
      const missing = new Set(references);
      const obsolete: string[] = [];
      for (const name of await this.names(connection, key))
        if (!missing.delete(`${key}/${name}`)) obsolete.push(name);
      const [lost] = missing;
      if (lost !== undefined)
        throw new Error(
          `Stored attachment is missing or outside its scope: ${lost}`,
        );
      if (obsolete.length > 0) await this.remove(connection, key, obsolete);
    });
  }

  // A temporary copy in a folder of its own (owner-only), named as the file
  // is stored, so the parser sees the source's extension. The dispose
  // removes the folder.
  override async open(
    ref: string,
    signal?: AbortSignal,
  ): Promise<{ readonly path: string } & AsyncDisposable> {
    const [key, name] = this.#parse(ref);
    return this.#use(async (connection) => {
      let chunk = await this.read(connection, key, name, 0, storedChunkSize);
      if (chunk === undefined) throw this.#missing(ref);
      const folder = await new TemporaryFiles().directory('elt-file-');
      try {
        const path = join(folder.path, name);
        await using file = await open(path, 'wx', 0o600);
        for (let n = 1; chunk !== undefined; n++) {
          await file.writeFile(chunk);
          signal?.throwIfAborted();
          chunk = await this.read(connection, key, name, n, storedChunkSize);
        }
        return { path, [Symbol.asyncDispose]: folder.cleanup };
      } catch (error) {
        await folder.cleanup();
        throw error;
      }
    });
  }

  // Reads only the chunks that hold the first length bytes, and of those
  // only the bytes it needs.
  override async head(
    ref: string,
    length: number,
    signal?: AbortSignal,
  ): Promise<Uint8Array> {
    const [key, name] = this.#parse(ref);
    return this.#use(async (connection) => {
      const parts: Uint8Array[] = [];
      let wanted = length;
      for (let n = 0; ; n++) {
        signal?.throwIfAborted();
        const chunk = await this.read(connection, key, name, n, wanted);
        if (chunk === undefined) {
          if (n === 0) throw this.#missing(ref);
          break;
        }
        parts.push(chunk);
        wanted -= chunk.length;
        if (wanted <= 0) break;
      }
      return Buffer.concat(parts);
    });
  }

  // The scope and the name of a ref. A ref of another form names no file of
  // this storage.
  #parse(ref: string): readonly [string, string] {
    const [, key, name] = /^([0-9a-f]{64})\/([^/]+)$/.exec(ref) ?? [];
    if (key === undefined || name === undefined) throw this.#missing(ref);
    return [key, name];
  }

  #missing(ref: string): StoredFileMissingError {
    return new StoredFileMissingError(
      `Table ${this.#table} has no stored file ${ref}. Reload the copy that stored it to store the file again.`,
    );
  }
}
