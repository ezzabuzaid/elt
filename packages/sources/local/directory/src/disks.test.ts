import assert from 'node:assert/strict';
import { type ChildProcess, spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import {
  chmodSync,
  mkdirSync,
  rmdirSync,
  utimesSync,
  writeFileSync,
} from 'node:fs';
import { rm } from 'node:fs/promises';
import { join } from 'node:path';

import { waitFor } from '@testrig/eventually';
import { test } from '@testrig/parameterized';
import { ChangeWatcher, SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { open } from '@zukhruf/sqlite-open';

import {
  Connection,
  Copy,
  DocumentParser,
  Pipeline,
  PipelineError,
  TextDocumentParser,
} from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';

import { DirectorySource, UnreadEntriesError } from './directory-source.ts';

// The standard output of the command.
function run(command: string, ...args: string[]): string {
  const { status, stdout, stderr, error } = spawnSync(command, args, {
    encoding: 'utf8',
  });
  assert.equal(status, 0, `${command}: ${error?.message ?? stderr}`);
  return stdout;
}

// A disk that a test mounts at a path in the directory of its Mounts.
type Disk = { mount(at: string): void; unmount(at: string): Promise<void> };

// Mounts disks in one directory, and unmounts what is left at its disposal.
interface Mounts extends AsyncDisposable {
  // The directory, as this process sees it with the disks in it.
  readonly path: string;
  disk(name: string): Promise<Disk>;
}

// Mounts of a user namespace, which needs no root and ends with its process.
class LinuxMounts implements Mounts {
  readonly path: string;
  readonly #directory: string;
  readonly #holder: ChildProcess;

  // holder is the process that keeps the namespace.
  constructor(directory: string, holder: ChildProcess) {
    this.path = `/proc/${String(holder.pid)}/root${directory}`;
    this.#directory = directory;
    this.#holder = holder;
  }

  async disk(name: string): Promise<Disk> {
    const storage = join(this.#directory, `storage-${name}`);
    mkdirSync(storage);
    this.#enter('mount', '-t', 'tmpfs', 'none', storage);
    return {
      mount: (at) => {
        this.#enter('mount', '--bind', storage, join(this.#directory, at));
      },
      unmount: async (at) => {
        this.#enter('umount', join(this.#directory, at));
      },
    };
  }

  #enter(...command: string[]): void {
    const target = ['--target', String(this.#holder.pid)];
    run(
      'nsenter',
      ...[...target, '--user', '--mount', '--preserve-credentials', '--'],
      ...command,
    );
  }

  async [Symbol.asyncDispose](): Promise<void> {
    const ended = once(this.#holder, 'exit');
    this.#holder.kill();
    await ended;
  }
}

// prepare is a shell command that the process of the namespace runs first,
// with directory as $0.
async function openLinuxMounts(
  directory: string,
  prepare = 'true',
): Promise<LinuxMounts> {
  const holder = spawn(
    'unshare',
    ['-Urm', 'sh', '-c', `${prepare} && echo ready && exec cat`, directory],
    { stdio: ['pipe', 'pipe', 'inherit'] },
  );
  const answered: unknown[] = await Promise.race([
    once(holder.stdout, 'data'),
    once(holder, 'exit'),
  ]);
  const [first] = answered;
  assert.equal(String(first), 'ready\n');
  return new LinuxMounts(directory, holder);
}

// Tries again until the test ends, since macOS itself can use a disk for a
// moment.
function hdiutil(signal: AbortSignal, ...args: string[]): Promise<string> {
  return waitFor(() => run('hdiutil', ...args), { signal, interval: 1000 });
}

// macOS itself can hold the device of a disk, also one with no volume mounted.
// So a disk goes away by the unmount of its volume, which only an open file on
// it stops, and the eject of its device is cleanup that fails no test. There
// is no -force, which would hide a file that the source leaves open.
class MacMounts implements Mounts {
  readonly path: string;
  readonly #signal: AbortSignal;
  readonly #mounted = new Set<string>();

  constructor(directory: string, signal: AbortSignal) {
    this.path = directory;
    this.#signal = signal;
  }

  async disk(name: string): Promise<Disk> {
    const image = join(this.path, `${name}.dmg`);
    // A failed try removes its image, and can leave its device attached.
    await this.#hdiutil(
      ...['create', '-size', '50m', '-fs', 'APFS', '-volname', name, image],
    );
    return {
      // An image whose device is still there is mounted from that device.
      mount: (at) => {
        const point = join(this.path, at);
        run('hdiutil', 'attach', '-nobrowse', '-mountpoint', point, image);
        this.#mounted.add(at);
      },
      unmount: async (at) => {
        await this.#unmount(at);
        // The disk then comes back as a new device. One that is still in use is
        // left to the disposal.
        for (const [device = ''] of this.#attached(image))
          spawnSync('hdiutil', ['detach', device]);
      },
    };
  }

  async #unmount(at: string): Promise<void> {
    await this.#hdiutil('unmount', join(this.path, at));
    this.#mounted.delete(at);
  }

  async #hdiutil(...args: string[]): Promise<void> {
    try {
      await hdiutil(this.#signal, ...args);
    } catch (error) {
      this.#report(error);
      throw error;
    }
  }

  // To the standard error, since the reporter cuts an error that the disposals
  // after it suppress.
  #report(error: unknown): void {
    process.stderr.write(`${String(error)}\n${this.#holders()}\n`);
  }

  // The nodes of each attached image at or below a path: its device, then the
  // partitions and the volume.
  #attached(path: string): string[][] {
    return run('hdiutil', 'info')
      .split(/^=+$/m)
      .filter((image) => image.includes(path))
      .map((image) => image.match(/^\/dev\/\S+/gm) ?? []);
  }

  // The processes that have a file of a volume or a node itself open, as a
  // block or a raw device. Only root sees those of the system, so it asks as
  // root where that needs no password, as on a runner of GitHub.
  #holders(): string {
    const nodes = this.#attached(`${this.path}/`).flat();
    if (nodes.length === 0) return 'no device of the directory is attached';
    const raw = nodes.map((node) => node.replace('/dev/', '/dev/r'));
    const lsof = ['lsof', '-w', '--', ...nodes, ...raw];
    return [
      ['sudo', '-n', ...lsof],
      lsof,
      ...nodes.map((node) => ['diskutil', 'info', node]),
    ]
      .map(([command = '', ...args]) => {
        const { stdout, stderr } = spawnSync(command, args, {
          encoding: 'utf8',
        });
        return `${command} ${args.join(' ')}:\n${stdout || stderr || 'nothing'}`;
      })
      .join('\n');
  }

  async [Symbol.asyncDispose](): Promise<void> {
    for (const at of [...this.#mounted].toReversed()) await this.#unmount(at);
    for (const [device = ''] of this.#attached(`${this.path}/`)) {
      try {
        await hdiutil(this.#signal, 'detach', device);
      } catch (error) {
        this.#report(error);
      }
    }
  }
}

async function openMounts(
  directory: string,
  signal: AbortSignal,
): Promise<Mounts> {
  return process.platform === 'darwin'
    ? new MacMounts(directory, signal)
    : openLinuxMounts(directory);
}

const namespaces =
  process.platform === 'linux' &&
  spawnSync('unshare', ['-Urm', 'mount', '-t', 'tmpfs', 'none', '/tmp'])
    .status === 0;
const linuxOnly = {
  skip: !namespaces && 'it needs a mount in a user namespace of Linux',
};
const mounts = process.platform === 'darwin' ? {} : linuxOnly;

// The database that the files load into, each with its text.
class Host {
  readonly #destination: SQLiteDestination;

  constructor(directory: string) {
    this.#destination = new SQLiteDestination({
      path: join(directory, 'out.sqlite'),
    });
    using database = open(this.#destination.path);
    warehouse.apply(database, { rows: 'keep' });
  }

  // What a run committed, and what failed: the paths of the unread entries,
  // or the name of another error.
  async load(
    source: DirectorySource,
    parser: DocumentParser = new TextDocumentParser(),
  ) {
    const target = this.#destination.table('files', (c) => [
      c.text('directory'),
      c.text('path'),
      c.text('content').from(source.files.file).parse(parser),
    ]);
    const pipeline = new Pipeline({
      history: new SQLiteSyncHistory(),
      clock: globalThis,
      admission: new SemaphoreSlim(1),
      connections: [
        new Connection({
          name: 'folders',
          source,
          destination: this.#destination,
          steps: [
            new Copy(source.files, target, {
              id: 'files',
              syncMode: 'incremental',
              destinationSyncMode: 'append_dedup',
            }),
          ],
        }),
      ],
    });
    try {
      const [result] = await pipeline.run();
      return { count: result?.count, deleted: result?.deleted, failed: [] };
    } catch (error) {
      if (!(error instanceof PipelineError)) throw error;
      const [result] = error.results;
      return {
        count: result?.count,
        deleted: result?.deleted,
        failed: result?.failures.map((failure) =>
          failure.error instanceof UnreadEntriesError
            ? failure.error.paths
            : String(failure.error),
        ),
      };
    }
  }

  // The text of each loaded file, by its path.
  texts(): Record<string, unknown> {
    using database = open(this.#destination.path, { readOnly: true });
    return Object.fromEntries(
      database
        .prepare('SELECT "path", "content" FROM "files" ORDER BY "path"')
        .all()
        .map(({ path, content }) => [String(path), content]),
    );
  }
}

const nothing = { count: 0, deleted: 0, failed: [] };

void test.each(
  [
    { name: 'leaves an empty folder', leaves: true },
    { name: 'takes its mount point with it', leaves: false },
  ],
  ({ name, leaves }) =>
    test(
      `a disk below a folder that ${name} keeps its rows and is named, and a run writes nothing once it is back`,
      mounts,
      async (t) => {
        await using scratch = await new TemporaryFiles().directory('host-', {
          files: { 'f/home.md': 'home' },
        });
        await using machine = await openMounts(scratch.path, t.signal);
        const folder = join(machine.path, 'f');
        const usb = join(folder, 'usb');
        const disk = await machine.disk('usb');
        mkdirSync(usb);
        disk.mount('f/usb');
        writeFileSync(join(usb, 'a.md'), 'a');
        const host = new Host(scratch.path);
        const source = new DirectorySource({ directories: [folder] });
        await host.load(source);
        await disk.unmount('f/usb');
        if (!leaves) rmdirSync(usb);
        writeFileSync(join(folder, 'new.md'), 'new');

        const away = await host.load(source);
        const stillAway = await host.load(source);
        const kept = host.texts();
        if (!leaves) mkdirSync(usb);
        disk.mount('f/usb');
        const back = await host.load(source);

        assert.deepEqual(away, { count: 1, deleted: 0, failed: [['usb']] });
        assert.deepEqual(stillAway, { ...nothing, failed: [['usb']] });
        assert.deepEqual(kept, {
          'home.md': 'home',
          'new.md': 'new',
          'usb/a.md': 'a',
        });
        assert.deepEqual(back, nothing);
      },
    ),
);

test(
  'an empty disk that covers a folder with files keeps their rows and is named, and a run writes nothing once it is gone',
  mounts,
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('host-', {
      files: { 'f/home.md': 'home', 'f/usb/a.md': 'a' },
    });
    await using machine = await openMounts(scratch.path, t.signal);
    const disk = await machine.disk('usb');
    const host = new Host(scratch.path);
    const source = new DirectorySource({
      directories: [join(machine.path, 'f')],
    });
    await host.load(source);
    disk.mount('f/usb');

    const covered = await host.load(source);
    const stillCovered = await host.load(source);
    const coveredAgain = await host.load(source);
    await disk.unmount('f/usb');
    const back = await host.load(source);

    assert.deepEqual(covered, { ...nothing, failed: [['usb']] });
    assert.deepEqual(stillCovered, covered);
    assert.deepEqual(coveredAgain, covered);
    assert.deepEqual(back, nothing);
    assert.deepEqual(host.texts(), { 'home.md': 'home', 'usb/a.md': 'a' });
  },
);

test(
  'a disk that never held a file is not named, neither while it is mounted nor once it is gone',
  mounts,
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('host-', {
      files: { 'f/home.md': 'home' },
    });
    await using machine = await openMounts(scratch.path, t.signal);
    const folder = join(machine.path, 'f');
    const disk = await machine.disk('usb');
    mkdirSync(join(folder, 'usb'));
    disk.mount('f/usb');
    const host = new Host(scratch.path);
    const source = new DirectorySource({ directories: [folder] });

    const mounted = await host.load(source);
    await disk.unmount('f/usb');
    const gone = await host.load(source);

    assert.deepEqual(mounted, { count: 1, deleted: 0, failed: [] });
    assert.deepEqual(gone, nothing);
  },
);

// Reads no text, and fails for good after a number of files, as a disk that
// goes bad during a load.
class FailingParser extends DocumentParser {
  #left: number;

  constructor(reads: number) {
    // The parser of the other loads, so all of them are one copy.
    super(new TextDocumentParser().identity);
    this.#left = reads;
  }

  parse(): Promise<string> {
    this.#left -= 1;
    return this.#left < 0
      ? Promise.reject(new Error('The disk failed'))
      : Promise.resolve('');
  }
}

// More files than one STATE commits.
function writeMany(folder: string): void {
  for (let index = 0; index < 10_050; index += 1)
    writeFileSync(join(folder, `${index}.md`), '');
}

test(
  'a first load that stops after it committed some files of a disk knows the disk, so its rows stay when it goes away',
  mounts,
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('host-');
    mkdirSync(join(scratch.path, 'f/usb'), { recursive: true });
    await using machine = await openMounts(scratch.path, t.signal);
    const folder = join(machine.path, 'f');
    const disk = await machine.disk('usb');
    disk.mount('f/usb');
    writeMany(join(folder, 'usb'));
    const host = new Host(scratch.path);
    const source = new DirectorySource({ directories: [folder] });

    const stopped = await host.load(source, new FailingParser(10_020));
    await disk.unmount('f/usb');
    const away = await host.load(source);

    assert.equal(stopped.count, 10_000);
    assert.match(String(stopped.failed), /The disk failed/);
    assert.deepEqual(away, { ...nothing, failed: [['usb']] });
    assert.equal(Object.keys(host.texts()).length, 10_000);
  },
);

test(
  'a load that stops while a disk is away does not forget the disk',
  mounts,
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('host-');
    mkdirSync(join(scratch.path, 'f/usb'), { recursive: true });
    await using machine = await openMounts(scratch.path, t.signal);
    const folder = join(machine.path, 'f');
    const disk = await machine.disk('usb');
    disk.mount('f/usb');
    writeFileSync(join(folder, 'usb/a.md'), 'a');
    const host = new Host(scratch.path);
    const source = new DirectorySource({ directories: [folder] });
    await host.load(source);
    await disk.unmount('f/usb');
    writeMany(folder);

    const stopped = await host.load(source, new FailingParser(10_020));
    const away = await host.load(source);

    assert.equal(stopped.count, 10_000);
    assert.deepEqual(away, { count: 50, deleted: 0, failed: [['usb']] });
    assert.equal(host.texts()['usb/a.md'], 'a');
  },
);

void test.each(['usb', 'usb/**'], (exclude) =>
  test(
    `a disk that went away and that ${exclude} excludes loses its rows and is not named, also once it is not excluded any more`,
    mounts,
    async (t) => {
      await using scratch = await new TemporaryFiles().directory('host-', {
        files: { 'f/home.md': 'home' },
      });
      mkdirSync(join(scratch.path, 'f/usb'), { recursive: true });
      await using machine = await openMounts(scratch.path, t.signal);
      const folder = join(machine.path, 'f');
      const disk = await machine.disk('usb');
      disk.mount('f/usb');
      writeFileSync(join(folder, 'usb/a.md'), 'a');
      const host = new Host(scratch.path);
      const source = new DirectorySource({ directories: [folder] });
      await host.load(source);
      await disk.unmount('f/usb');

      const excluded = await host.load(
        new DirectorySource({ directories: [folder], exclude: [exclude] }),
      );
      const included = await host.load(source);

      assert.deepEqual(excluded, { count: 0, deleted: 1, failed: [] });
      assert.deepEqual(host.texts(), { 'home.md': 'home' });
      assert.deepEqual(included, nothing);
    },
  ),
);

// macOS lets only root mount a disk on a disk.
test(
  'a disk that went away from a disk with no file of its own loses its rows once it is excluded, and no disk is named',
  linuxOnly,
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('host-');
    mkdirSync(join(scratch.path, 'f/data'), { recursive: true });
    await using machine = await openMounts(scratch.path, t.signal);
    const folder = join(machine.path, 'f');
    const cache = join(folder, 'data/cache');
    const outer = await machine.disk('outer');
    const inner = await machine.disk('inner');
    outer.mount('f/data');
    mkdirSync(cache);
    inner.mount('f/data/cache');
    writeFileSync(join(cache, 'a.md'), 'a');
    const host = new Host(scratch.path);
    await host.load(new DirectorySource({ directories: [folder] }));
    await inner.unmount('f/data/cache');

    const excluded = await host.load(
      new DirectorySource({ directories: [folder], exclude: ['data/cache'] }),
    );

    assert.deepEqual(excluded, { count: 0, deleted: 1, failed: [] });
    assert.deepEqual(host.texts(), {});
  },
);

test(
  'files in the empty mount point of a disk replace its rows, and the folder is then no disk',
  mounts,
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('host-');
    mkdirSync(join(scratch.path, 'f/usb'), { recursive: true });
    await using machine = await openMounts(scratch.path, t.signal);
    const usb = join(machine.path, 'f/usb');
    const disk = await machine.disk('usb');
    disk.mount('f/usb');
    writeFileSync(join(usb, 'a.md'), 'a');
    const host = new Host(scratch.path);
    const source = new DirectorySource({
      directories: [join(machine.path, 'f')],
    });
    await host.load(source);
    await disk.unmount('f/usb');
    writeFileSync(join(usb, 'b.md'), 'b');

    const replaced = await host.load(source);
    const texts = host.texts();
    await rm(join(usb, 'b.md'));
    const emptied = await host.load(source);

    assert.deepEqual(replaced, { count: 1, deleted: 1, failed: [] });
    assert.deepEqual(texts, { 'usb/b.md': 'b' });
    assert.deepEqual(emptied, { count: 0, deleted: 1, failed: [] });
  },
);

test(
  'an empty disk in the place of another one, below a folder or as the folder itself, deletes nothing',
  mounts,
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('host-');
    mkdirSync(join(scratch.path, 'f/usb'), { recursive: true });
    mkdirSync(join(scratch.path, 'g'), { recursive: true });
    await using machine = await openMounts(scratch.path, t.signal);
    const below = join(machine.path, 'f');
    const itself = join(machine.path, 'g');
    const places = [];
    for (const at of ['f/usb', 'g'])
      places.push({
        at,
        full: await machine.disk(`full-${at.length}`),
        empty: await machine.disk(`empty-${at.length}`),
      });
    for (const { at, full } of places) {
      full.mount(at);
      writeFileSync(join(machine.path, at, 'a.md'), at);
    }
    const host = new Host(scratch.path);
    const source = new DirectorySource({ directories: [below] });
    const sourceItself = new DirectorySource({ directories: [itself] });
    await using beside = await new TemporaryFiles().directory('host-');
    const other = new Host(beside.path);
    await host.load(source);
    await other.load(sourceItself);
    for (const { at, full, empty } of places) {
      await full.unmount(at);
      empty.mount(at);
    }

    const replacedBelow = await host.load(source);
    const replacedItself = await other.load(sourceItself);

    assert.deepEqual(replacedBelow, { ...nothing, failed: [['usb']] });
    assert.deepEqual(host.texts(), { 'usb/a.md': 'f/usb' });
    assert.equal(replacedItself.deleted, 0);
    assert.match(String(replacedItself.failed), /DirectoryUnavailableError/);
    assert.deepEqual(other.texts(), { 'a.md': 'g' });
  },
);

// macOS lets only root mount a disk on a disk.
test(
  'two disks, one on the other, that are away keep their rows and are both named, and only the inner one once the outer one is back',
  linuxOnly,
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('host-');
    mkdirSync(join(scratch.path, 'f/usb'), { recursive: true });
    await using machine = await openMounts(scratch.path, t.signal);
    const usb = join(machine.path, 'f/usb');
    const outer = await machine.disk('outer');
    const inner = await machine.disk('inner');
    outer.mount('f/usb');
    mkdirSync(join(usb, 'card'));
    writeFileSync(join(usb, 'a.md'), 'a');
    inner.mount('f/usb/card');
    writeFileSync(join(usb, 'card/b.md'), 'b');
    const host = new Host(scratch.path);
    const source = new DirectorySource({
      directories: [join(machine.path, 'f')],
    });
    await host.load(source);
    await inner.unmount('f/usb/card');
    await outer.unmount('f/usb');

    const bothAway = await host.load(source);
    outer.mount('f/usb');
    const innerAway = await host.load(source);

    assert.deepEqual(bothAway, { ...nothing, failed: [['usb', 'usb/card']] });
    assert.deepEqual(innerAway, { ...nothing, failed: [['usb/card']] });
    assert.deepEqual(host.texts(), { 'usb/a.md': 'a', 'usb/card/b.md': 'b' });
  },
);

// The inner disk is mounted only once the outer one is away, as when the
// system made the mount point of the inner one again in a plain folder.
test(
  'a disk that is away keeps its rows and is named while another disk is mounted below its path, whose files load and lose their rows as on any disk',
  mounts,
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('host-');
    mkdirSync(join(scratch.path, 'f/data'), { recursive: true });
    await using machine = await openMounts(scratch.path, t.signal);
    const cache = join(machine.path, 'f/data/cache');
    const outer = await machine.disk('outer');
    const inner = await machine.disk('inner');
    outer.mount('f/data');
    writeFileSync(join(machine.path, 'f/data/a.md'), 'a');
    const host = new Host(scratch.path);
    const source = new DirectorySource({
      directories: [join(machine.path, 'f')],
    });
    await host.load(source);
    await outer.unmount('f/data');
    mkdirSync(cache);
    inner.mount('f/data/cache');
    writeFileSync(join(cache, 'b.md'), 'b');
    writeFileSync(join(cache, 'c.md'), 'c');

    const added = await host.load(source);
    writeFileSync(join(cache, 'b.md'), 'edited');
    const edited = await host.load(source);
    await rm(join(cache, 'c.md'));
    const deleted = await host.load(source);

    const failed = [['data']];
    assert.deepEqual(added, { count: 2, deleted: 0, failed });
    assert.deepEqual(edited, { count: 1, deleted: 0, failed });
    assert.deepEqual(deleted, { count: 0, deleted: 1, failed });
    assert.deepEqual(host.texts(), {
      'data/a.md': 'a',
      'data/cache/b.md': 'edited',
    });
  },
);

test(
  'a folder that is itself a disk that went away fails and deletes nothing while another disk is mounted below its path',
  mounts,
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('host-');
    mkdirSync(join(scratch.path, 'f'));
    await using machine = await openMounts(scratch.path, t.signal);
    const folder = join(machine.path, 'f');
    const itself = await machine.disk('itself');
    const inner = await machine.disk('inner');
    itself.mount('f');
    writeFileSync(join(folder, 'a.md'), 'a');
    const host = new Host(scratch.path);
    const source = new DirectorySource({ directories: [folder] });
    await host.load(source);
    await itself.unmount('f');
    mkdirSync(join(folder, 'cache'));
    inner.mount('f/cache');
    writeFileSync(join(folder, 'cache/b.md'), 'b');

    const away = await host.load(source);
    const stillAway = await host.load(source);

    for (const { deleted, failed } of [away, stillAway]) {
      assert.equal(deleted, 0);
      assert.match(String(failed), /DirectoryUnavailableError/);
    }
    assert.equal(host.texts()['a.md'], 'a');
  },
);

test(
  'a folder that only holds disks can be made again: a disk that is not there yet is named, and a run writes nothing once it is back',
  mounts,
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('host-');
    mkdirSync(join(scratch.path, 'media/usb'), { recursive: true });
    await using machine = await openMounts(scratch.path, t.signal);
    const folder = join(machine.path, 'media');
    const usb = join(folder, 'usb');
    const disk = await machine.disk('usb');
    disk.mount('media/usb');
    writeFileSync(join(usb, 'a.md'), 'a');
    const host = new Host(scratch.path);
    const source = new DirectorySource({ directories: [folder] });
    const first = await host.load(source);
    await disk.unmount('media/usb');
    rmdirSync(usb);
    rmdirSync(folder);
    mkdirSync(folder);

    const notYet = await host.load(source);
    mkdirSync(usb);
    disk.mount('media/usb');
    const back = await host.load(source);

    assert.deepEqual(first, { count: 1, deleted: 0, failed: [] });
    assert.deepEqual(notYet, { ...nothing, failed: [['usb']] });
    assert.deepEqual(back, nothing);
    assert.deepEqual(host.texts(), { 'usb/a.md': 'a' });
  },
);

// macOS lets only root mount a disk on a disk.
test(
  'a disk that goes away from a disk with no file of its own is named, and not the outer one',
  linuxOnly,
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('host-');
    mkdirSync(join(scratch.path, 'f/usb'), { recursive: true });
    await using machine = await openMounts(scratch.path, t.signal);
    const card = join(machine.path, 'f/usb/card');
    const outer = await machine.disk('outer');
    const inner = await machine.disk('inner');
    outer.mount('f/usb');
    mkdirSync(card);
    inner.mount('f/usb/card');
    writeFileSync(join(card, 'a.md'), 'a');
    const host = new Host(scratch.path);
    const source = new DirectorySource({
      directories: [join(machine.path, 'f')],
    });
    const first = await host.load(source);
    await inner.unmount('f/usb/card');

    const innerAway = await host.load(source);
    await outer.unmount('f/usb');
    const bothAway = await host.load(source);

    assert.deepEqual(first, { count: 1, deleted: 0, failed: [] });
    assert.deepEqual(innerAway, { ...nothing, failed: [['usb/card']] });
    assert.deepEqual(bothAway, innerAway);
    assert.deepEqual(host.texts(), { 'usb/card/a.md': 'a' });
  },
);

test(
  'a disk that is away keeps the rows that an empty disk below its path covered, once that disk is gone too',
  mounts,
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('host-');
    mkdirSync(join(scratch.path, 'f/data'), { recursive: true });
    await using machine = await openMounts(scratch.path, t.signal);
    const cache = join(machine.path, 'f/data/cache');
    const outer = await machine.disk('outer');
    const empty = await machine.disk('empty');
    outer.mount('f/data');
    mkdirSync(cache);
    writeFileSync(join(cache, 'a.md'), 'a');
    const host = new Host(scratch.path);
    const source = new DirectorySource({
      directories: [join(machine.path, 'f')],
    });
    await host.load(source);
    await outer.unmount('f/data');
    mkdirSync(cache);
    empty.mount('f/data/cache');

    const covered = await host.load(source);
    await empty.unmount('f/data/cache');
    const bothAway = await host.load(source);
    outer.mount('f/data');
    const back = await host.load(source);

    assert.deepEqual(covered, { ...nothing, failed: [['data/cache']] });
    assert.deepEqual(bothAway, { ...nothing, failed: [['data']] });
    assert.deepEqual(back, nothing);
    assert.deepEqual(host.texts(), { 'data/cache/a.md': 'a' });
  },
);

// macOS lets only root mount a disk on a disk.
test(
  'an empty disk keeps the rows of the folder that it covers, once an empty disk on it is gone',
  linuxOnly,
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('host-', {
      files: { 'f/data/cache/a.md': 'a' },
    });
    await using machine = await openMounts(scratch.path, t.signal);
    const outer = await machine.disk('outer');
    const inner = await machine.disk('inner');
    const host = new Host(scratch.path);
    const source = new DirectorySource({
      directories: [join(machine.path, 'f')],
    });
    await host.load(source);
    outer.mount('f/data');
    mkdirSync(join(machine.path, 'f/data/cache'));
    inner.mount('f/data/cache');

    const covered = await host.load(source);
    await inner.unmount('f/data/cache');
    const innerGone = await host.load(source);
    await outer.unmount('f/data');
    const back = await host.load(source);

    assert.deepEqual(covered, { ...nothing, failed: [['data/cache']] });
    assert.deepEqual(innerGone, { ...nothing, failed: [['data']] });
    assert.deepEqual(back, nothing);
    assert.deepEqual(host.texts(), { 'data/cache/a.md': 'a' });
  },
);

test(
  'a disk that covers a folder with files keeps their rows also after a run that could not read a folder on it',
  mounts,
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('host-', {
      files: { 'f/usb/x/a.md': 'a' },
    });
    await using machine = await openMounts(scratch.path, t.signal);
    const refused = join(machine.path, 'f/usb/x');
    const disk = await machine.disk('usb');
    const host = new Host(scratch.path);
    const source = new DirectorySource({
      directories: [join(machine.path, 'f')],
    });
    await host.load(source);
    disk.mount('f/usb');
    mkdirSync(refused);
    chmodSync(refused, 0o000);

    const unread = await host.load(source);
    chmodSync(refused, 0o755);
    const read = await host.load(source);

    assert.deepEqual(unread, { ...nothing, failed: [['usb/x']] });
    assert.deepEqual(read, { ...nothing, failed: [['usb']] });
    assert.deepEqual(host.texts(), { 'usb/x/a.md': 'a' });
  },
);

test(
  'an empty disk that covers a folder during a run, after the run read a file of it, deletes no rows and is named',
  mounts,
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('host-', {
      files: { 'f/usb/a.md': 'a', 'f/usb/x/b.md': 'b' },
    });
    await using machine = await openMounts(scratch.path, t.signal);
    const usb = join(machine.path, 'f/usb');
    const disk = await machine.disk('usb');
    // Mounts the disk once it reads the edited file, before the run lists the
    // folder x.
    class MountingParser extends TextDocumentParser {
      override async parse(path: string): Promise<string | null> {
        const text = await super.parse(path);
        if (text === 'edited') disk.mount('f/usb');
        return text;
      }
    }
    const host = new Host(scratch.path);
    const source = new DirectorySource({
      directories: [join(machine.path, 'f')],
    });
    await host.load(source);
    writeFileSync(join(usb, 'a.md'), 'edited');

    const during = await host.load(source, new MountingParser());
    const covered = await host.load(source);
    await disk.unmount('f/usb');
    const back = await host.load(source);

    assert.deepEqual(during, { count: 1, deleted: 0, failed: [['usb']] });
    assert.deepEqual(covered, { ...nothing, failed: [['usb']] });
    assert.deepEqual(back, nothing);
    assert.deepEqual(host.texts(), { 'usb/a.md': 'edited', 'usb/x/b.md': 'b' });
  },
);

test(
  'a disk that goes away during a run, after the run read its files, deletes no rows',
  mounts,
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('host-');
    mkdirSync(join(scratch.path, 'f/usb'), { recursive: true });
    await using machine = await openMounts(scratch.path, t.signal);
    const usb = join(machine.path, 'f/usb');
    const disk = await machine.disk('usb');
    disk.mount('f/usb');
    mkdirSync(join(usb, 'x'));
    writeFileSync(join(usb, 'a.md'), 'a');
    writeFileSync(join(usb, 'x/b.md'), 'b');
    // Takes the disk away once it reads the edited file, before the run lists
    // the folder x.
    class UnmountingParser extends TextDocumentParser {
      override async parse(path: string): Promise<string | null> {
        const text = await super.parse(path);
        if (text === 'edited') await disk.unmount('f/usb');
        return text;
      }
    }
    const host = new Host(scratch.path);
    const source = new DirectorySource({
      directories: [join(machine.path, 'f')],
    });
    await host.load(source);
    writeFileSync(join(usb, 'a.md'), 'edited');

    const during = await host.load(source, new UnmountingParser());
    const after = await host.load(source);

    assert.deepEqual(during, { count: 1, deleted: 0, failed: [['usb']] });
    assert.deepEqual(after, { ...nothing, failed: [['usb']] });
    assert.deepEqual(host.texts(), { 'usb/a.md': 'edited', 'usb/x/b.md': 'b' });
  },
);

// The file systems of macOS end before the year 9999, and tmpfs does not.
test(
  'a file with a time that no row can hold is named and keeps its row, and the others load',
  linuxOnly,
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('host-');
    mkdirSync(join(scratch.path, 'f'), { recursive: true });
    await using machine = await openMounts(scratch.path, t.signal);
    const folder = join(machine.path, 'f');
    const far = await machine.disk('far');
    far.mount('f');
    for (const name of ['later.md', 'too-late.md'])
      writeFileSync(join(folder, name), name);
    const host = new Host(scratch.path);
    const source = new DirectorySource({ directories: [folder] });
    await host.load(source);
    const year10000 = 253_402_300_800;
    utimesSync(join(folder, 'later.md'), year10000, year10000);
    // More than a Date can hold.
    utimesSync(join(folder, 'too-late.md'), 1e14, 1e14);
    writeFileSync(join(folder, 'new.md'), 'new');

    const { count, deleted, failed } = await host.load(source);

    assert.deepEqual({ count, deleted }, { count: 1, deleted: 0 });
    assert.deepEqual(failed?.flat().toSorted(), ['later.md', 'too-late.md']);
    assert.deepEqual(host.texts(), {
      'later.md': 'later.md',
      'new.md': 'new',
      'too-late.md': 'too-late.md',
    });
  },
);

// A FUSE mount that no program serves, so each open of it waits, as one of a
// network disk whose server is gone.
const hang =
  'exec 3<>/dev/fuse && mount -i -t fuse -o fd=3,rootmode=40000,user_id=0,group_id=0 none "$0/hung"';

test(
  'a folder that never answers does not hold back the change signal of another one, check after check',
  linuxOnly,
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('host-');
    mkdirSync(join(scratch.path, 'hung'), { recursive: true });
    mkdirSync(join(scratch.path, 'answers'), { recursive: true });
    await using machine = await openLinuxMounts(scratch.path, hang);
    const source = new DirectorySource({
      directories: ['hung', 'answers'].map((name) => join(machine.path, name)),
    });
    const [hung, answers] = [
      ...source.changeSignals([source.files], globalThis),
    ].map(({ gauge }) => gauge);
    assert.ok(hung);
    assert.ok(answers);

    const checks = new ChangeWatcher([hung, answers], {
      interval: 5,
      timeout: 1000,
      clock: globalThis,
    }).watch(t.signal);
    const failed = [];
    try {
      // More checks than Node has threads that read files.
      for (let check = 0; check < 8; check += 1) {
        const { value } = await checks.next();
        failed.push(
          [hung, answers].map((gauge) => value?.get(gauge)?.state === 'failed'),
        );
      }
    } finally {
      await checks.return();
    }

    assert.deepEqual(
      failed,
      Array.from({ length: 8 }, () => [true, false]),
    );
  },
);
