import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';

import { TemporaryFiles } from '@zukhruf/fs';
import { Command } from '@zukhruf/process';

import { storedRows } from './testing/stored-rows.ts';

// Two passes of STREAMS snapshot streams of KEYS records each, shaped like
// Calendar's icsParameters, into OUT, in a process whose heap the test caps.
// SYNC_MODE selects the copies' sync mode, and GROUPED reads each scan
// through diffGroupedSnapshot in groups of 20 keys. The second pass changes
// one record of each stream, so an incremental pass diffs every scan against
// the snapshot the first saved.
const passes = `
  const { SemaphoreSlim } = await import('@zukhruf/async');
  const { Catalog, Connection, Copy, Gauge, Pipeline, Source, Stream, diffGroupedSnapshot, diffSnapshot, resumeGroupedSnapshot } = await import('@eltjs/elt');
  const { SQLiteDestination, SQLiteSyncHistory, warehouse } = await import(process.env.DESTINATION);
  const { open } = await import('@zukhruf/sqlite-open');
  const { ClosedWorld } = await import('@zukhruf/snapshot-differential');
  const keys = Number(process.env.KEYS);
  const fullRefresh = process.env.SYNC_MODE === 'full_refresh';
  const grouped = process.env.GROUPED === '1';
  const item = (key) => (Math.floor(key / 20) * 2654435761 >>> 0).toString(16).padStart(8, '0') + '-1111-4222-8333-' + String(key).padStart(12, '0');
  class Parameters extends Source {
    identity = 'parameters';
    streams = Array.from({ length: Number(process.env.STREAMS) }, (_, index) => new Stream({
      name: 'parameters' + index,
      jsonSchema: { type: 'object', description: 'A parameter.', properties: { id: { type: 'string', description: 'Parameter id.' }, value: { type: 'string', description: 'Parameter value.' } } },
      primaryKey: ['id'],
      sourceDefinedCursor: true,
      emitsDeletes: true,
      supportedSyncModes: ['full_refresh', 'incremental'],
    }));
    catalog = new Catalog(this.streams);
    pass = 1;
    coverage() { return { description: 'synthetic', selection: {} }; }
    async currentAsOf() { return null; }
    async open() { return new AsyncDisposableStack(); }
    changeSignals(streams) { return [{ gauge: new (class extends Gauge { async read() { return 0; } })(), streams, interval: 1000, timeout: 1000 }]; }
    async *extract(configuration, state, partition, context, signal, states) {
      const pass = this.pass;
      function* records(from, to) {
        for (let key = from; key < to; key++)
          yield {
            id: JSON.stringify(['E6A1F0C2-7B3D-4C1E-9A55-0F7E2D9B8C11', item(key) + '@google.com', 'VCALENDAR/VEVENT', key % 20, key % 3, 0]),
            value: key === 0 ? 'pass ' + pass : 'Person ' + (key % 997),
          };
      }
      function* groups() {
        for (let group = 0; group * 20 < keys; group++)
          yield {
            key: String(group),
            fingerprint: group === 0 ? 'pass ' + pass : 'unchanged',
            records: () => records(group * 20, Math.min(keys, group * 20 + 20)),
          };
      }
      if (grouped) {
        await using snapshot = await resumeGroupedSnapshot(configuration, states);
        yield* diffGroupedSnapshot(configuration, groups(), snapshot, states, { policy: new ClosedWorld() });
      } else yield* diffSnapshot(configuration, records(0, keys), states, { policy: new ClosedWorld() });
    }
  }
  const source = new Parameters();
  const destination = new SQLiteDestination({ path: process.env.OUT + '/data.sqlite' });
  { using database = open(destination.path, { timeout: 30_000 }); warehouse.apply(database, { rows: 'keep' }); }
  const history = new SQLiteSyncHistory();
  const pipeline = new Pipeline({ admission: new SemaphoreSlim(1), clock: globalThis,
    history,
    connections: [new Connection({
      name: 'parameters',
      source,
      destination,
      steps: source.streams.map((stream) => new Copy(stream, destination.table(stream.name), fullRefresh
        ? { id: stream.name, syncMode: 'full_refresh', destinationSyncMode: 'overwrite' }
        : { id: stream.name, syncMode: 'incremental', destinationSyncMode: 'append_dedup' })),
    })],
  });
  await pipeline.run();
  source.pass = 2;
  await pipeline.run();
`;

async function runPasses(
  out: string,
  {
    streams,
    keys,
    heapMb,
    syncMode = 'incremental',
    grouped = false,
  }: {
    streams: number;
    keys: number;
    heapMb: number;
    syncMode?: 'incremental' | 'full_refresh';
    grouped?: boolean;
  },
  signal: AbortSignal,
) {
  const run = await new Command(
    process.execPath,
    [`--max-old-space-size=${heapMb}`, '--input-type=module', '-e', passes],
    {
      // The package's own folder, where its dependencies resolve.
      cwd: join(import.meta.dirname, '..'),
      env: {
        ...process.env,
        DESTINATION: pathToFileURL(join(import.meta.dirname, 'index.ts')).href,
        OUT: out,
        STREAMS: String(streams),
        KEYS: String(keys),
        SYNC_MODE: syncMode,
        GROUPED: grouped ? '1' : '0',
      },
      clock: globalThis,
    },
  ).run({ signal });
  // V8 names a heap limit it reached in the first lines it writes.
  assert.equal(
    run.exitCode,
    0,
    `${run.signal ?? ''}\n${run.stderr.slice(0, 1000)}`,
  );
  return storedRows(
    join(out, 'data.sqlite'),
    'SELECT stream, status, written_count FROM extraction_coverage WHERE attempt_id = (SELECT max(attempt_id) FROM sync_attempts) ORDER BY stream',
  );
}

test('a snapshot pass holds its saved state once, so a large snapshot diffs in a heap little larger than the diff needs', async (t) => {
  await using directory = await new TemporaryFiles().directory(
    'elt-snapshot-memory-',
  );

  // 200,000 keys save about 38 MB of state, and comparing a scan with it
  // takes the differential itself about 110 MB. A pass that copies the
  // state, or keeps one it no longer needs, runs out of the cap.
  const loaded = await runPasses(
    directory.path,
    {
      streams: 1,
      keys: 200_000,
      heapMb: 160,
    },
    t.signal,
  );

  assert.deepEqual(loaded, [
    { stream: 'parameters0', status: 'succeeded', written_count: 1 },
  ]);
});

test('a pass holds only the saved state of the stream it reads, so many large snapshots diff in a heap that one fits', async (t) => {
  await using directory = await new TemporaryFiles().directory(
    'elt-snapshot-memory-',
  );

  // Each stream's 100,000 keys save about 19 MB of state; a pass that diffs
  // them one at a time needs about 80 MB, and one that holds all eight
  // states at once needs over 128 MB.
  const loaded = await runPasses(
    directory.path,
    {
      streams: 8,
      keys: 100_000,
      heapMb: 100,
    },
    t.signal,
  );

  assert.deepEqual(
    loaded,
    Array.from({ length: 8 }, (_, index) => ({
      stream: `parameters${index}`,
      status: 'succeeded',
      written_count: 1,
    })),
  );
});

test('a full refresh holds no snapshot, so it loads a scan in a heap far smaller than a diff of it needs', async (t) => {
  await using directory = await new TemporaryFiles().directory(
    'elt-snapshot-memory-',
  );

  // A full refresh yields each record as the scan does: 400,000 of them load
  // in about 8 MB. Holding the scan takes over 64 MB, and diffing it with
  // the empty snapshot of a full refresh over 96 MB.
  const loaded = await runPasses(
    directory.path,
    {
      streams: 1,
      keys: 400_000,
      heapMb: 24,
      syncMode: 'full_refresh',
    },
    t.signal,
  );

  assert.deepEqual(loaded, [
    { stream: 'parameters0', status: 'succeeded', written_count: 400_000 },
  ]);
});

test('a grouped full refresh reads its groups one record at a time, in the same small heap', async (t) => {
  await using directory = await new TemporaryFiles().directory(
    'elt-snapshot-memory-',
  );

  const loaded = await runPasses(
    directory.path,
    {
      streams: 1,
      keys: 400_000,
      heapMb: 24,
      syncMode: 'full_refresh',
      grouped: true,
    },
    t.signal,
  );

  assert.deepEqual(loaded, [
    { stream: 'parameters0', status: 'succeeded', written_count: 400_000 },
  ]);
});

test('a snapshot stream of many keys first-loads and diffs again in a heap far smaller than its snapshot', async (t) => {
  await using directory = await new TemporaryFiles().directory(
    'elt-snapshot-memory-',
  );

  // 300,000 keys save about 57 MB of state. The snapshot of a pass is in a
  // SQLite index on disk, and a first load commits a STATE every 10,000
  // changes, so neither pass holds the snapshot, nor the changes of the whole
  // load, in its heap.
  const loaded = await runPasses(
    directory.path,
    {
      streams: 1,
      keys: 300_000,
      heapMb: 48,
    },
    t.signal,
  );

  assert.deepEqual(loaded, [
    { stream: 'parameters0', status: 'succeeded', written_count: 1 },
  ]);
});

test('a grouped snapshot stream of many keys first-loads and diffs again in the same small heap', async (t) => {
  await using directory = await new TemporaryFiles().directory(
    'elt-snapshot-memory-',
  );

  const loaded = await runPasses(
    directory.path,
    {
      streams: 1,
      keys: 300_000,
      heapMb: 48,
      grouped: true,
    },
    t.signal,
  );

  assert.deepEqual(loaded, [
    { stream: 'parameters0', status: 'succeeded', written_count: 1 },
  ]);
});
