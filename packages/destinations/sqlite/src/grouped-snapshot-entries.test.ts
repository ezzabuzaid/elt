import assert from 'node:assert/strict';
import { join } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { ClosedWorld } from '@zukhruf/snapshot-differential';
import { open } from '@zukhruf/sqlite-open';

import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  type Partition,
  type PartitionStates,
  Pipeline,
  PipelineError,
  Source,
  type SourceMessage,
  Stream,
  diffGroupedSnapshot,
  resumeGroupedSnapshot,
} from '@eltjs/elt';

import { SQLiteDestination, SQLiteSyncHistory } from './index.ts';
import { storedRows } from './testing/stored-rows.ts';
import { withWarehouse } from './testing/warehouse.ts';

// The items of a site's pages, by site and id. With partitioned, each site
// is a partition.
const items = ({ name = 'items', partitioned = false } = {}) =>
  new Stream({
    name,
    jsonSchema: {
      type: 'object',
      description: 'An item of a page.',
      properties: {
        site: { type: 'string', description: 'Site of the page.' },
        id: { type: 'string', description: 'Id of the item.' },
      },
      required: ['site', 'id'],
    },
    primaryKey: ['site', 'id'],
    ...(partitioned ? { partitionKey: ['site'] } : {}),
    supportedSyncModes: ['incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
  });

type Page = {
  readonly url: string;
  readonly version: string;
  readonly items: readonly string[];
};

// The pages of each site, one group of items each. With parts, a scan diffs
// one page in each part and saves after it, as the web source diffs a crawl
// page by page, and its state names the next page, so the scan of a run
// that fails goes on in the next run; the part that ends the scan lists no
// page. Without parts, one diff lists every page and saves once.
class Site extends Source {
  readonly identity = 'site';
  readonly streams: readonly Stream[];
  protected readonly catalog: Catalog;
  // By the partition's site, or by the stream's name.
  pages: Record<string, readonly Page[]> = {};
  sites = ['a', 'b'];
  parts = true;
  // The page at which a scan stops, failing the run.
  failAt: string | undefined;

  constructor(...streams: Stream[]) {
    super();
    this.streams = streams;
    this.catalog = new Catalog(streams);
  }

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async currentAsOf() {
    return null;
  }

  // No test watches: each runs the pipeline itself.
  override changeSignals() {
    return [];
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  protected override partitions() {
    return this.sites.map((site) => ({ site }));
  }

  protected override async *extract(
    configuration: CopyConfiguration,
    state: unknown,
    partition: Partition | null,
    _context: AsyncDisposable,
    signal: AbortSignal | undefined,
    states: PartitionStates,
  ): AsyncGenerator<SourceMessage> {
    const site = String(partition?.site ?? configuration.stream.name);
    const groups = (this.pages[site] ?? []).map((page) => ({
      key: page.url,
      fingerprint: page.version,
      records: () => page.items.map((id) => ({ site, id })),
    }));
    const options = { policy: new ClosedWorld(), signal };
    await using snapshot = await resumeGroupedSnapshot(configuration, states);
    if (!this.parts) {
      yield* diffGroupedSnapshot(
        configuration,
        groups,
        snapshot,
        states,
        options,
      );
      return;
    }
    const from =
      typeof state === 'object' &&
      state !== null &&
      'next' in state &&
      typeof state.next === 'number'
        ? state.next
        : 0;
    for (let index = from; index <= groups.length; index++) {
      const group = groups[index];
      if (group !== undefined && group.key === this.failAt)
        throw new Error(`Page ${group.key} did not answer`);
      for await (const message of diffGroupedSnapshot(
        configuration,
        group === undefined ? [] : [group],
        snapshot,
        states,
        { ...options, continues: group !== undefined },
      ))
        if ('type' in message && message.type === 'STATE') {
          yield {
            type: 'STATE',
            stream: message.stream,
            state: { next: group === undefined ? 0 : index + 1 },
          };
        } else yield message;
    }
  }
}

// A destination, which keeps the copies' checkpoints, and a run of an
// incremental copy of each stream of source, whose id is the stream's name.
function siteFile(directory: string) {
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(directory, 'data.sqlite'),
    }),
  );
  const path = destination.path;
  const run = async (source: Site) =>
    (
      await new Pipeline({
        clock: globalThis,
        history: new SQLiteSyncHistory(),
        connections: [
          new Connection({
            name: 'site',
            source,
            destination,
            steps: source.streams.map(
              (stream) =>
                new Copy(stream, destination.table(stream.name), {
                  id: stream.name,
                  syncMode: 'incremental',
                  destinationSyncMode: 'append_dedup',
                }),
            ),
          }),
        ],
        admission: new SemaphoreSlim(1),
      }).run()
    ).map(({ count, deleted }) => ({ count, deleted }));
  const loaded = () =>
    storedRows(destination.path, 'SELECT site, id FROM items')
      .map(({ site, id }) => `${String(site)}${String(id)}`)
      .sort();
  // The keys of a map state of the copy's checkpoint, each stored as JSON.
  const keys = (state: string, id = 'items') =>
    storedRows(
      path,
      `SELECT key FROM zukhruf_checkpoint_states WHERE json_extract(stream, '$.copy') = '${id}' AND state = '${state}' ORDER BY key`,
    ).map(({ key }): unknown => JSON.parse(String(key)));
  return { path, run, loaded, keys };
}

const page = (url: string, version: string, ...ids: string[]): Page => ({
  url,
  version,
  items: ids,
});

test('a scan in parts that a failed run leaves open goes on in the next run with the pages its saved parts listed, so the part that ends it deletes only what no part listed', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-grouped-');
  const { run, loaded } = siteFile(scratch.path);
  const source = new Site(items());
  source.pages = {
    items: [
      page('p1', 'v1', 'x'),
      page('p2', 'v1', 'y'),
      page('p3', 'v1', 'z'),
    ],
  };
  await run(source);

  source.failAt = 'p2';
  await assert.rejects(run(source), PipelineError);
  source.failAt = undefined;
  const resumed = await run(source);

  assert.deepEqual(resumed, [{ count: 0, deleted: 0 }]);
  assert.deepEqual(loaded(), ['itemsx', 'itemsy', 'itemsz']);
});

void test.each(
  [
    {
      version: 'a Date',
      fingerprint: new Date(0),
      error:
        /Snapshot items returned group p2 with a fingerprint that is not a string/,
    },
    {
      version: 'a lone surrogate',
      fingerprint: 'v\uD800',
      error:
        /Snapshot items returned group p2 with a fingerprint that is not well-formed Unicode/,
    },
  ],
  ({ version, fingerprint, error }) =>
    test(`a page whose version is ${version} fails the copy before its records commit, and the next run reads the map state values saved before it`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'elt-grouped-',
      );
      const { run, loaded, keys } = siteFile(scratch.path);
      const source = new Site(items());
      source.parts = false;
      source.pages = { items: [page('p1', 'v1', 'x')] };
      await run(source);
      // The version as a source in JavaScript can send it, past the type
      // that refuses it.
      const p2 = page('p2', 'v2', 'y');
      Reflect.set(p2, 'version', fingerprint);
      source.pages = { items: [page('p1', 'v1', 'x'), p2] };

      const failure = await run(source).then(
        () => assert.fail('the run committed the version'),
        (failure: unknown) => failure,
      );
      const refused = { loaded: loaded(), diff: keys('diff') };
      source.pages = {
        items: [page('p1', 'v1', 'x'), page('p2', 'v1', 'y')],
      };
      const resumed = await run(source);

      assert.ok(failure instanceof PipelineError, String(failure));
      assert.match(String(failure.errors[0]), error);
      assert.deepEqual(refused, { loaded: ['itemsx'], diff: ['p1'] });
      // p1 is unchanged since the values saved before, so only y loads.
      assert.deepEqual(resumed, [{ count: 1, deleted: 0 }]);
      assert.deepEqual(loaded(), ['itemsx', 'itemsy']);
    }),
);

void test.each([{ parts: true }, { parts: false }], ({ parts }) =>
  test(`a resumed scan ${parts ? 'in parts' : 'in one diff'} deletes the records of a page it no longer finds and its saved group, and loads nothing for the pages that did not change`, async () => {
    await using scratch = await new TemporaryFiles().directory('elt-grouped-');
    const { run, loaded, keys } = siteFile(scratch.path);
    const source = new Site(items());
    source.parts = parts;
    const a = page('a', 'v1', '1', '2');
    const c = page('c', 'v1', '5');
    source.pages = { items: [a, page('b', 'v1', '3', '4'), c] };
    await run(source);

    source.pages = { items: [a, c] };
    const resumed = await run(source);

    assert.deepEqual(resumed, [{ count: 0, deleted: 2 }]);
    assert.deepEqual(loaded(), ['items1', 'items2', 'items5']);
    assert.deepEqual(
      ['diff', 'diff:unknown', 'diff:listed'].map((space) => keys(space)),
      [['a', 'c'], [], []],
    );
  }),
);

// A site whose read first makes the table writes and the triggers that log
// into it each write of a map state's value and each commit of a position:
// the store writes the values of a commit before its position. The read makes
// them because the run's claim, before it, provisions the store's tables,
// which drops each trigger that the store did not declare; each run makes
// them again.
class WrittenSite extends Site {
  readonly path: string;

  constructor(path: string, ...streams: Stream[]) {
    super(...streams);
    this.path = path;
  }

  protected override async *extract(
    configuration: CopyConfiguration,
    state: unknown,
    partition: Partition | null,
    context: AsyncDisposable,
    signal: AbortSignal | undefined,
    states: PartitionStates,
  ): AsyncGenerator<SourceMessage> {
    {
      using database = open(this.path);
      database.exec(`
        CREATE TABLE IF NOT EXISTS writes (seq INTEGER PRIMARY KEY, kind TEXT, space TEXT, key TEXT);
        CREATE TRIGGER put AFTER INSERT ON zukhruf_checkpoint_states BEGIN
          INSERT INTO writes (kind, space, key) VALUES ('put', new.state, new.key);
        END;
        CREATE TRIGGER put_again AFTER UPDATE ON zukhruf_checkpoint_states BEGIN
          INSERT INTO writes (kind, space, key) VALUES ('put', new.state, new.key);
        END;
        CREATE TRIGGER removed AFTER DELETE ON zukhruf_checkpoint_states BEGIN
          INSERT INTO writes (kind, space, key) VALUES ('remove', old.state, old.key);
        END;
        CREATE TRIGGER saved AFTER UPDATE OF position ON zukhruf_checkpoints BEGIN
          INSERT INTO writes (kind, key) VALUES ('save', json_extract(new.position, '$.state'));
        END;
      `);
    }
    yield* super.extract(
      configuration,
      state,
      partition,
      context,
      signal,
      states,
    );
  }
}

test('each page commit of a scan in parts writes that page’s diff value and its listed value and no other value, the commit that ends the scan removes the listed values, and a later scan writes the diff value of a changed page only', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-grouped-');
  const { path, run } = siteFile(scratch.path);
  const source = new WrittenSite(path, items());
  // The writes of each commit that wrote a map state of names, in the order
  // of the commits, as the state of the commit and its writes, in any order
  // within the commit. Writes that no save follows are listed as unsaved, so
  // a value written outside a commit fails the assertion.
  const written = (names = ['diff', 'diff:unknown', 'diff:listed']) => {
    using database = open(path);
    const saves: string[] = [];
    let writes: string[] = [];
    for (const { kind, space, key } of database
      .prepare('SELECT kind, space, key FROM writes ORDER BY seq')
      .all()) {
      if (kind === 'save') {
        if (writes.length > 0)
          saves.push(`${String(key)} ${writes.toSorted().join(', ')}`);
        writes = [];
      } else if (names.includes(String(space)))
        writes.push(
          `${String(kind)} ${String(space)} ${String(JSON.parse(String(key)))}`,
        );
    }
    if (writes.length > 0)
      saves.push(`unsaved ${writes.toSorted().join(', ')}`);
    return saves;
  };
  const forget = () => {
    using database = open(path);
    database.exec('DELETE FROM writes');
  };
  const pages = [
    page('a', 'v1', '1'),
    page('b', 'v1', '2'),
    page('c', 'v1', '3'),
  ];

  source.pages = { items: pages };
  await run(source);
  const first = written();
  forget();
  await run(source);
  const unchanged = written(['diff', 'diff:unknown']);
  forget();
  source.pages = { items: pages.with(1, page('b', 'v2', '2', '4')) };
  await run(source);
  const changed = written(['diff', 'diff:unknown']);

  assert.deepEqual(first, [
    '{"next":1} put diff a, put diff:listed a',
    '{"next":2} put diff b, put diff:listed b',
    '{"next":3} put diff c, put diff:listed c',
    '{"next":0} remove diff:listed a, remove diff:listed b, remove diff:listed c',
  ]);
  assert.deepEqual([unchanged, changed], [[], ['{"next":2} put diff b']]);
});

// A source that diffs in parts writes a state of its own; one that yields
// the messages of one diff as they are saves the diff's.
test('a grouped stream that yields the messages of its diff as they are commits null as its checkpoint state, and its snapshot in its map states', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-grouped-');
  const { path, run, keys } = siteFile(scratch.path);
  const source = new Site(items());
  source.parts = false;
  source.pages = { items: [page('a', 'v1', '1'), page('b', 'v1', '2')] };

  await run(source);

  assert.deepEqual(
    storedRows(
      path,
      "SELECT json_extract(position, '$.state') AS state FROM zukhruf_checkpoints",
    ),
    [{ state: null }],
  );
  assert.deepEqual(keys('diff'), ['a', 'b']);
});

// Each partition of a stream keeps its own map states (ADR 0038,
// checkpoint-entries.test.ts).
test('two partitions of one stream that give one page key keep their own snapshots: one that no longer gives the page deletes only its own records', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-grouped-');
  const { run, loaded } = siteFile(scratch.path);
  const source = new Site(items({ partitioned: true }));
  source.pages = {
    a: [page('home', 'v1', 'a')],
    b: [page('home', 'v1', 'b')],
  };
  await run(source);

  source.pages = { a: [], b: [page('home', 'v1', 'b')] };
  const resumed = await run(source);

  assert.deepEqual(resumed, [{ count: 0, deleted: 1 }]);
  assert.deepEqual(loaded(), ['bb']);
});

void test.each(
  [
    {
      next: 'deletes it when no page gives it',
      b: page('b', 'v1', 'z'),
      expected: {
        result: { count: 0, deleted: 1 },
        loaded: ['itemsx', 'itemsz'],
      },
    },
    {
      next: 'loads nothing for it when another page gives it unchanged',
      b: page('b', 'v2', 'z', 'y'),
      expected: {
        result: { count: 0, deleted: 0 },
        loaded: ['itemsx', 'itemsy', 'itemsz'],
      },
    },
  ],
  ({ next, b, expected }) =>
    test(`a record that left a page in a part that a failed run saved waits for the part that ends the scan in the next run, which ${next}`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'elt-grouped-',
      );
      const { run, loaded } = siteFile(scratch.path);
      const source = new Site(items());
      source.pages = {
        items: [page('a', 'v1', 'x', 'y'), page('b', 'v1', 'z')],
      };
      await run(source);
      source.pages = { items: [page('a', 'v2', 'x'), page('b', 'v1', 'z')] };
      source.failAt = 'b';
      await assert.rejects(run(source), PipelineError);

      source.failAt = undefined;
      source.pages = { items: [page('a', 'v2', 'x'), b] };
      const resumed = await run(source);

      assert.deepEqual({ result: resumed[0], loaded: loaded() }, expected);
    }),
);
