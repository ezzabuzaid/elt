import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import {
  chmod,
  mkdir,
  readFile,
  rename,
  rm,
  writeFile,
} from 'node:fs/promises';
import { homedir } from 'node:os';
import { join } from 'node:path';
import type { TestContext } from 'node:test';

import { createClock } from '@sinonjs/fake-timers';
import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { open } from '@zukhruf/sqlite-open';
import { waitFor } from '@zukhruf/testing/async';

import { isDictionary, readPlist } from '@eltjs/codec-plist';
import {
  Connection,
  Copy,
  Pipeline,
  PipelineError,
  type Stream,
} from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';
import {
  type ClockLocation,
  StoreUnavailableError,
  clockLocation,
} from '@eltjs/sdk-apple-clock/clock-store';

import { AppleClockSource } from './apple-clock-source.ts';

// The destination, with the warehouse declaration applied to its file, as a
// host applies it before the first load.
function withWarehouse(destination: SQLiteDestination): SQLiteDestination {
  using database = open(destination.path);
  warehouse.apply(database, { rows: 'keep' });
  return destination;
}

function binary(value: unknown): Buffer {
  return execFileSync(
    '/usr/bin/plutil',
    ['-convert', 'binary1', '-o', '-', '-'],
    { input: JSON.stringify(value) },
  );
}
const city = {
  city: {
    identifier: 295,
    name: 'Tokyo',
    countryName: 'Japan',
    timeZone: 'Asia/Tokyo',
    latitude: 35.7,
    longitude: 139.7667,
    localeCode: 'JP',
    displayNameIncludingCountryUsesOnlyCountry: false,
  },
  languageCode: 'en',
  type: 2,
};
const watch = {
  $MTStopwatch: {
    MTStopwatchIdentifier: '11111111-1111-4111-8111-111111111111',
    MTStopwatchState: 1,
    MTStopwatchCurrentInterval: 6.431408047676086,
    MTStopwatchOffset: 6.435943007469177,
    MTStopwatchPreviousLapsTotalInterval: 3.832172989845276,
    MTStopwatchLaps: [3.832172989845276],
  },
};

async function fixture(directory: string): Promise<ClockLocation> {
  const location = {
    database: join(directory, 'local.sqlite'),
    cities: join(directory, 'cities.plist'),
    stopwatches: join(directory, 'daemon.plist'),
  };
  using db = open(location.database);
  db.exec(`CREATE TABLE ZMTCDALARM (Z_PK INTEGER PRIMARY KEY, ZMTID BLOB, ZTITLE TEXT, ZENABLED INTEGER, ZHOUR REAL, ZMINUTE REAL, ZDAY REAL, ZMONTH REAL, ZYEAR REAL, ZREPEATSCHEDULE REAL, ZALLOWSSNOOZE INTEGER, ZSNOOZEDURATION REAL, ZSLEEPALARM INTEGER, ZSLEEPSCHEDULE INTEGER, ZSILENTMODEOPTIONS REAL, ZCOORDINATIONPOLICY REAL, ZDISMISSEDACTION REAL, ZDISMISSEDDATE REAL, ZFIREDDATE REAL, ZKEEPOFFUNTILDATE REAL, ZLASTMODIFIEDDATE REAL, ZSNOOZEFIREDATE REAL, ZSOUND INTEGER, ZSIRICONTEXT BLOB);
CREATE TABLE ZMTCDTIMER (Z_PK INTEGER PRIMARY KEY, ZMTID BLOB, ZTITLE TEXT, ZSTATE REAL, ZDURATION REAL, ZSOUND INTEGER, ZDISMISSEDDATE REAL, ZFIREDDATE REAL, ZLASTMODIFIEDDATE REAL, ZTIMERURL TEXT, ZSIRICONTEXT BLOB, ZTIMERCONTEXT BLOB, ZFIRETIME BLOB);
CREATE TABLE ZMTCDTIMERDURATION (Z_PK INTEGER PRIMARY KEY, ZTITLE TEXT, ZDURATION REAL, ZISFAVORITE INTEGER, ZLATEST INTEGER, ZVALIDRECENT INTEGER, ZLASTMODIFIED REAL, ZSOUND INTEGER);
CREATE TABLE ZMTCDSOUND (Z_PK INTEGER PRIMARY KEY, ZSOUNDTYPE REAL, ZVOLUMELEVEL REAL, ZTONEIDENTIFIER TEXT, ZVIBRATIONIDENTIFIER TEXT, ZMEDIAITEMIDENTIFIER INTEGER);
CREATE TABLE ZMTCDCALENDARRELEASE (Z_PK INTEGER PRIMARY KEY, ZREGION TEXT, ZYEAR TEXT, ZRELEASEDATE REAL, ZLASTCHECKEDDATE REAL);
CREATE TABLE ZMTCDMAKEUPDAY (Z_PK INTEGER PRIMARY KEY, ZDATE REAL, ZTYPE REAL, ZCALENDARRELEASE INTEGER);
CREATE TABLE ZMTCDREPORT (Z_PK INTEGER PRIMARY KEY, ZDATE REAL, ZCONCERNS REAL);
`);
  db.exec(`
    INSERT INTO ZMTCDALARM (Z_PK,ZMTID,ZTITLE,ZHOUR,ZMINUTE,ZENABLED,ZREPEATSCHEDULE,ZSOUND,ZLASTMODIFIEDDATE) VALUES (1,x'22222222222242228222222222222222','Synthetic alarm',23,59,0,1,1,813396914.314441);
    INSERT INTO ZMTCDSOUND (Z_PK,ZSOUNDTYPE,ZVOLUMELEVEL,ZTONEIDENTIFIER,ZVIBRATIONIDENTIFIER,ZMEDIAITEMIDENTIFIER) VALUES (1,2,-1,'system:Radial','',9007199254740993);
    INSERT INTO ZMTCDTIMER (Z_PK,ZMTID,ZTITLE,ZSTATE,ZDURATION,ZSOUND) VALUES (1,x'33333333333343338333333333333333','Synthetic timer',2,900,1);
    INSERT INTO ZMTCDTIMERDURATION (Z_PK,ZTITLE,ZDURATION,ZISFAVORITE,ZLATEST,ZVALIDRECENT,ZSOUND) VALUES (1,'Synthetic timer',900,1,1,1,1);
    INSERT INTO ZMTCDCALENDARRELEASE (Z_PK,ZREGION,ZYEAR,ZRELEASEDATE) VALUES (1,'CN','2026',800000000.125);
    INSERT INTO ZMTCDMAKEUPDAY (Z_PK,ZDATE,ZTYPE,ZCALENDARRELEASE) VALUES (1,800000001,1,1);
    INSERT INTO ZMTCDREPORT (Z_PK,ZDATE,ZCONCERNS) VALUES (1,800000002,2);
  `);
  await writeFile(location.cities, binary({ cities: [city] }));
  await writeFile(
    location.stopwatches,
    binary({ MTStopwatches: { MTStopwatches: [watch] } }),
  );
  return location;
}

async function pipeline(
  source: AppleClockSource,
  directory: string,
  signal: AbortSignal,
  selected?: readonly Stream[],
  syncMode: 'incremental' | 'full_refresh' = 'incremental',
) {
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(directory, 'out.sqlite'),
    }),
  );
  const streams = selected ?? (await source.discover({ signal })).streams;
  const history = new SQLiteSyncHistory();
  return new Pipeline({
    clock: globalThis,
    history,
    connections: [
      new Connection({
        name: 'clock',
        source,
        destination,
        steps: streams.map(
          (stream) =>
            new Copy(stream, destination.table(stream.name), {
              id: stream.name,
              syncMode,
              destinationSyncMode:
                syncMode === 'incremental' ? 'append_dedup' : 'overwrite_dedup',
            }),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
}
function rows(directory: string, sql: string) {
  using db = open(join(directory, 'out.sqlite'), {
    readOnly: true,
  });
  return db
    .prepare(sql)
    .all()
    .map((row) => ({ ...row }));
}

test('failed Clock stores preserve rows and checkpoints while independent stores keep importing', async (t) => {
  await using dir = await new TemporaryFiles().directory('clock-failure-');
  const location = await fixture(dir.path);
  const source = new AppleClockSource(location);
  const run = await pipeline(source, dir.path, t.signal);
  await run.run();
  const original = await readFile(location.stopwatches);
  await writeFile(
    location.stopwatches,
    binary({ MTStopwatches: { MTStopwatches: 'broken' } }),
  );
  await writeFile(
    location.cities,
    binary({
      cities: [city, { ...city, city: { ...city.city, name: 'Osaka' } }],
    }),
  );
  await assert.rejects(run.run(), (error) => {
    assert.ok(error instanceof PipelineError);
    assert.equal(error.errors.length, 2);
    assert.ok(error.errors.every((cause) => cause instanceof TypeError));
    return true;
  });
  assert.equal(rows(dir.path, 'select count(*) n from stopwatches')[0]?.n, 1);
  assert.equal(rows(dir.path, 'select count(*) n from stopwatchLaps')[0]?.n, 1);
  assert.equal(rows(dir.path, 'select count(*) n from worldClocks')[0]?.n, 2);
  await writeFile(location.stopwatches, original);
  assert.ok(
    (await run.run()).every(
      ({ count, deleted }) => count === 0 && deleted === 0,
    ),
  );
  await rename(location.database, location.database + '.hidden');
  try {
    await assert.rejects(run.run(), (error) => {
      assert.ok(error instanceof PipelineError);
      assert.equal(error.errors.length, 7);
      assert.ok(
        error.errors.every((cause) => cause instanceof StoreUnavailableError),
      );
      assert.ok(
        error.results
          .flatMap(({ failures }) => failures)
          .every(({ failureType }) => failureType === 'config'),
      );
      return true;
    });
  } finally {
    await rename(location.database + '.hidden', location.database);
  }
  assert.equal(rows(dir.path, 'select count(*) n from alarms')[0]?.n, 1);
  assert.ok(
    (await run.run()).every(
      ({ count, deleted }) => count === 0 && deleted === 0,
    ),
  );
  using upstream = open(location.database);
  upstream.exec('ALTER TABLE ZMTCDALARM DROP COLUMN ZHOUR');
  await assert.rejects(run.run(), (error) => {
    assert.ok(error instanceof PipelineError);
    assert.equal(error.errors.length, 7);
    assert.ok(
      error.errors.every(
        (cause) =>
          Error.isError(cause) && /ZMTCDALARM.ZHOUR/.test(cause.message),
      ),
    );
    return true;
  });
  assert.equal(rows(dir.path, 'select count(*) n from alarms')[0]?.n, 1);
});

test('Clock fails the world clocks with the file system error itself when a folder is where their file belongs, and does not call it unavailable', async (t) => {
  await using dir = await new TemporaryFiles().directory('clock-');
  const location = await fixture(dir.path);
  await rm(location.cities);
  await mkdir(location.cities);
  const source = new AppleClockSource(location);
  const { streams } = await source.discover({ signal: t.signal });
  const run = await pipeline(
    source,
    dir.path,
    t.signal,
    streams.filter(({ name }) => name === 'worldClocks'),
  );

  await assert.rejects(run.run(), (error) => {
    assert.ok(error instanceof PipelineError);
    assert.deepEqual(
      error.errors.map((cause) => [
        cause instanceof StoreUnavailableError,
        Error.isError(cause) && 'code' in cause ? cause.code : undefined,
      ]),
      [[false, 'EISDIR']],
    );
    return true;
  });
});

test(
  'a Clock watch loads the world clocks once this process may read their file, without a new watch',
  {
    // chmod denies nothing on Windows, and nothing to root.
    skip: process.platform === 'win32' || process.getuid?.() === 0,
  },
  async (t) => {
    await using dir = await new TemporaryFiles().directory('clock-grant-');
    const location = await fixture(dir.path);
    // macOS keeps Clock's container from a process without Full Disk Access:
    // a folder this process may not search stands in for it.
    const container = join(dir.path, 'Container');
    await mkdir(container);
    const cities = join(container, 'cities.plist');
    await rename(location.cities, cities);
    await chmod(container, 0o000);
    try {
      const source = new AppleClockSource({ ...location, cities });
      const { streams } = await source.discover({ signal: t.signal });
      const run = await pipeline(
        source,
        dir.path,
        t.signal,
        streams.filter(({ name }) =>
          ['worldClocks', 'stopwatches'].includes(name),
        ),
      );
      const controller = new AbortController();
      const passes: { stream: string; count: number; failures: unknown[] }[][] =
        [];

      for await (const event of run.watch({
        // A pass that never comes ends the watch, so the assertion fails.
        signal: AbortSignal.any([controller.signal, t.signal]),
      })) {
        if (event.kind !== 'pass') continue;
        const { outcomes } = event;
        // The copies of one pass finish in any order.
        passes.push(
          outcomes
            .toSorted((a, b) =>
              a.copy.from.name.localeCompare(b.copy.from.name),
            )
            .map(({ copy, count, failures }) => ({
              stream: copy.from.name,
              count,
              failures: failures.map(({ error, failureType }) => [
                error instanceof StoreUnavailableError,
                failureType,
              ]),
            })),
        );
        if (passes.length === 1) await chmod(container, 0o700);
        else controller.abort();
      }

      assert.deepEqual(passes, [
        [
          { stream: 'stopwatches', count: 1, failures: [] },
          { stream: 'worldClocks', count: 0, failures: [[true, 'config']] },
        ],
        [{ stream: 'worldClocks', count: 1, failures: [] }],
      ]);
    } finally {
      await chmod(container, 0o700);
    }
  },
);

// Synthetic binary plists matching MTStorageWriter/NSKeyedArchiver, including
// a native plist date and an archived NSDate with sub-millisecond seconds.
const runningStopwatch = Buffer.from(
  'YnBsaXN0MDDRAQJdTVRTdG9wd2F0Y2hlc9EBA6EE0QUGXCRNVFN0b3B3YXRjaNgHCAkKCwwNDg8QEQ8UFRYXXxAaTVRTdG9wd2F0Y2hDdXJyZW50SW50ZXJ2YWxfEBVNVFN0b3B3YXRjaElkZW50aWZpZXJfEA9NVFN0b3B3YXRjaExhcHNfEBFNVFN0b3B3YXRjaE9mZnNldF8QJE1UU3RvcHdhdGNoUHJldmlvdXNMYXBzVG90YWxJbnRlcnZhbF8QFE1UU3RvcHdhdGNoU3RhcnREYXRlXxAQTVRTdG9wd2F0Y2hTdGF0ZV8QEE1UU3RvcHdhdGNoVGl0bGUjAAAAAAAAAABfECQxMTExMTExMS0xMTExLTQxMTEtODExMS0xMTExMTExMTExMTGiEhMjP/QAAAAAAAAjQAQAAAAAAAAjQA4AAAAAAAAzQcfXhAAPzWgQAlVQcm9iZQAIAAsAGQAcAB4AIQAuAD8AXAB0AIYAmgDBANgA6wD+AQcBLgExAToBQwFMAVUBVwAAAAAAAAIBAAAAAAAAABgAAAAAAAAAAAAAAAAAAAFd',
  'base64',
);
const pausedTimer = Buffer.from(
  'YnBsaXN0MDDUAQIDBAUGEhVZJGFyY2hpdmVyWCRvYmplY3RzVCR0b3BYJHZlcnNpb25fEA9OU0tleWVkQXJjaGl2ZXKjBwgNVSRudWxs0gkKCwxWJGNsYXNzXxATTVRUaW1lclRpbWVJbnRlcnZhbIACI0Be0AAAAAAA0g4PEApYJGNsYXNzZXNaJGNsYXNzbmFtZaIKEVhOU09iamVjdNETFFRyb290gAESAAGGoAgRGyQpMkRITlNacHJ7gImUl6CjqKoAAAAAAAABAQAAAAAAAAAWAAAAAAAAAAAAAAAAAAAArw==',
  'base64',
);
const runningTimer = Buffer.from(
  'YnBsaXN0MDDUAQIDBAUGGh1ZJGFyY2hpdmVyWCRvYmplY3RzVCR0b3BYJHZlcnNpb25fEA9OU0tleWVkQXJjaGl2ZXKlBwgNExdVJG51bGzSCQoLDFYkY2xhc3NfEA9NVFRpbWVyVGltZURhdGWAAoAD0g4PEBFYJGNsYXNzZXNaJGNsYXNzbmFtZaIREltNVFRpbWVyRGF0ZVhOU09iamVjdNIJFBUWV05TLnRpbWWABCNBx9eEAA/NaNIODxgZohkSVk5TRGF0ZdEbHFRyb290gAESAAGGoAgRGyQpMkRKUFVcbnByd4CLjpqjqLCyu8DDys3S1AAAAAAAAAEBAAAAAAAAAB4AAAAAAAAAAAAAAAAAAADZ',
  'base64',
);

test('Clock streams retain complete stored facts and diff unchanged, changed and deleted objects', async (t) => {
  await using dir = await new TemporaryFiles().directory('clock-snapshot-');
  const location = await fixture(dir.path);
  await writeFile(location.stopwatches, runningStopwatch);
  using upstream = open(location.database);
  upstream.prepare('UPDATE ZMTCDTIMER SET ZFIRETIME = ?').run(runningTimer);
  const source = new AppleClockSource(location);
  const run = await pipeline(source, dir.path, t.signal);
  const first = await run.run();
  assert.deepEqual(
    Object.fromEntries(first.map(({ copy, count }) => [copy.from.name, count])),
    {
      alarms: 1,
      timers: 1,
      timerDurations: 1,
      sounds: 1,
      calendarReleases: 1,
      makeupDays: 1,
      reports: 1,
      worldClocks: 1,
      stopwatches: 1,
      stopwatchLaps: 2,
    },
  );
  assert.deepEqual(
    rows(
      dir.path,
      'select id,uuid,title,hour,minute,enabled,repeatSchedule,soundId,modifiedAt,dismissedAt from alarms',
    ),
    [
      {
        id: '1',
        uuid: '22222222-2222-4222-8222-222222222222',
        title: 'Synthetic alarm',
        hour: 23,
        minute: 59,
        enabled: 0,
        repeatSchedule: 1,
        soundId: '1',
        modifiedAt: '2026-10-11T07:35:14.314441Z',
        dismissedAt: null,
      },
    ],
  );
  assert.deepEqual(
    rows(
      dir.path,
      'select id,CAST(mediaItemId AS TEXT) mediaItemId,volume,toneId from sounds',
    ),
    [
      {
        id: '1',
        mediaItemId: '9007199254740993',
        volume: -1,
        toneId: 'system:Radial',
      },
    ],
  );
  assert.deepEqual(
    rows(
      dir.path,
      'select fireAt,remainingSeconds,duration,soundId from timers',
    ),
    [
      {
        fireAt: '2026-05-09T06:13:20.123456Z',
        remainingSeconds: null,
        duration: 900,
        soundId: '1',
      },
    ],
  );
  const fireTime = rows(dir.path, 'select fireTime from timers')[0]?.fireTime;
  assert.equal(typeof fireTime, 'string');
  const archive: unknown = JSON.parse(String(fireTime));
  assert.ok(isDictionary(archive));
  assert.ok(Array.isArray(archive.$objects));
  assert.deepEqual(archive.$objects[3], {
    $class: { $uid: 4 },
    'NS.time': 800000000.123456,
  });
  assert.deepEqual(
    rows(dir.path, 'select startedAt,stateCode,title from stopwatches'),
    [
      {
        startedAt: '2026-05-09T06:13:20.123456Z',
        stateCode: 2,
        title: 'Probe',
      },
    ],
  );
  assert.deepEqual(
    rows(
      dir.path,
      'select stopwatchPosition,position,interval from stopwatchLaps order by position',
    ),
    [
      {
        stopwatchPosition: 0,
        position: 0,
        interval: 1.25,
      },
      {
        stopwatchPosition: 0,
        position: 1,
        interval: 2.5,
      },
    ],
  );
  assert.deepEqual(
    rows(
      dir.path,
      'select favorite,latest,validRecent,soundId from timerDurations',
    ),
    [{ favorite: 1, latest: 1, validRecent: 1, soundId: '1' }],
  );
  assert.deepEqual(
    rows(dir.path, 'select calendarReleaseId,typeCode from makeupDays'),
    [{ calendarReleaseId: '1', typeCode: 1 }],
  );
  assert.equal(
    rows(dir.path, 'select region from calendarReleases')[0]?.region,
    'CN',
  );
  assert.equal(rows(dir.path, 'select concerns from reports')[0]?.concerns, 2);
  assert.deepEqual(
    rows(dir.path, 'select position,name,timeZone,latitude from worldClocks'),
    [{ position: 0, name: 'Tokyo', timeZone: 'Asia/Tokyo', latitude: 35.7 }],
  );
  assert.ok(
    (await run.run()).every(
      ({ count, deleted }) => count === 0 && deleted === 0,
    ),
  );
  await using full = await new TemporaryFiles().directory('clock-full-');
  const fullRun = await pipeline(
    new AppleClockSource(location),
    full.path,
    t.signal,
    undefined,
    'full_refresh',
  );
  assert.equal(
    (await fullRun.run()).reduce((sum, { count }) => sum + count, 0),
    11,
  );
  assert.deepEqual(
    rows(
      full.path,
      'select position,uuid,startedAt,stateCode from stopwatches',
    ),
    rows(dir.path, 'select position,uuid,startedAt,stateCode from stopwatches'),
  );
  upstream.exec(
    "UPDATE ZMTCDALARM SET ZTITLE='Changed'; DELETE FROM ZMTCDREPORT; DELETE FROM ZMTCDMAKEUPDAY; DELETE FROM ZMTCDCALENDARRELEASE; DELETE FROM ZMTCDTIMERDURATION;",
  );
  upstream
    .prepare('UPDATE ZMTCDTIMER SET ZFIRETIME=?, ZSTATE=2')
    .run(pausedTimer);
  await writeFile(location.cities, binary({ cities: [] }));
  await writeFile(
    location.stopwatches,
    binary({ MTStopwatches: { MTStopwatches: [] } }),
  );
  const second = await run.run();
  assert.equal(
    second.reduce((sum, { deleted }) => sum + deleted, 0),
    8,
  );
  assert.equal(rows(dir.path, 'select title from alarms')[0]?.title, 'Changed');
  assert.deepEqual(
    rows(dir.path, 'select fireAt,remainingSeconds from timers'),
    [{ fireAt: null, remainingSeconds: 123.25 }],
  );
  assert.equal(
    (await fullRun.run()).reduce((sum, { count }) => sum + count, 0),
    3,
  );
  const catalog = await source.discover({ signal: t.signal });
  for (const { copy } of first) {
    const { jsonSchema } = catalog.get(copy.from.name);
    assert.ok(jsonSchema.properties);
    const columns = Object.entries(jsonSchema.properties)
      .map(([name, field]) =>
        field.format === 'int64' ? `CAST(${name} AS TEXT) AS ${name}` : name,
      )
      .join(',');
    assert.deepEqual(
      rows(full.path, `select ${columns} from ${copy.from.name}`),
      rows(dir.path, `select ${columns} from ${copy.from.name}`),
    );
  }
  upstream.exec(
    'DELETE FROM ZMTCDALARM; DELETE FROM ZMTCDTIMER; DELETE FROM ZMTCDSOUND;',
  );
  assert.equal(
    (await run.run()).reduce((sum, { deleted }) => sum + deleted, 0),
    3,
  );
  assert.ok(
    (await run.run()).every(
      ({ count, deleted }) => count === 0 && deleted === 0,
    ),
  );
});

test('Clock loads each alarm and timer row of a MobileTimer identifier that the database repeats', async (t) => {
  await using dir = await new TemporaryFiles().directory('clock-mtid-');
  const location = await fixture(dir.path);
  using upstream = open(location.database);
  upstream.exec(`
    INSERT INTO ZMTCDALARM (Z_PK,ZMTID,ZTITLE) VALUES (2,x'22222222222242228222222222222222','Second alarm');
    INSERT INTO ZMTCDTIMER (Z_PK,ZMTID,ZTITLE) VALUES (2,x'33333333333343338333333333333333','Second timer');
  `);
  const source = new AppleClockSource(location);
  const streams = (await source.discover({ signal: t.signal })).streams.filter(
    ({ name }) => ['alarms', 'timers'].includes(name),
  );
  await (await pipeline(source, dir.path, t.signal, streams)).run();
  assert.deepEqual(
    rows(dir.path, 'select id,uuid,title from alarms order by id'),
    [
      {
        id: '1',
        uuid: '22222222-2222-4222-8222-222222222222',
        title: 'Synthetic alarm',
      },
      {
        id: '2',
        uuid: '22222222-2222-4222-8222-222222222222',
        title: 'Second alarm',
      },
    ],
  );
  assert.deepEqual(
    rows(dir.path, 'select id,uuid,title from timers order by id'),
    [
      {
        id: '1',
        uuid: '33333333-3333-4333-8333-333333333333',
        title: 'Synthetic timer',
      },
      {
        id: '2',
        uuid: '33333333-3333-4333-8333-333333333333',
        title: 'Second timer',
      },
    ],
  );
});

test('Clock loads each stopwatch and its laps when the stopwatch list repeats an identifier', async (t) => {
  await using dir = await new TemporaryFiles().directory('clock-stopwatch-');
  const location = await fixture(dir.path);
  const second = {
    $MTStopwatch: {
      ...watch.$MTStopwatch,
      MTStopwatchTitle: 'Second',
      MTStopwatchLaps: [1.5, 2.5],
    },
  };
  await writeFile(
    location.stopwatches,
    binary({ MTStopwatches: { MTStopwatches: [watch, second] } }),
  );
  const source = new AppleClockSource(location);
  const streams = (await source.discover({ signal: t.signal })).streams.filter(
    ({ name }) => ['stopwatches', 'stopwatchLaps'].includes(name),
  );
  await (await pipeline(source, dir.path, t.signal, streams)).run();
  assert.deepEqual(
    rows(
      dir.path,
      'select position,uuid,title from stopwatches order by position',
    ),
    [
      {
        position: 0,
        uuid: '11111111-1111-4111-8111-111111111111',
        title: null,
      },
      {
        position: 1,
        uuid: '11111111-1111-4111-8111-111111111111',
        title: 'Second',
      },
    ],
  );
  assert.deepEqual(
    rows(
      dir.path,
      'select stopwatchPosition,position,interval from stopwatchLaps order by stopwatchPosition,position',
    ),
    [
      { stopwatchPosition: 0, position: 0, interval: 3.832172989845276 },
      { stopwatchPosition: 1, position: 0, interval: 1.5 },
      { stopwatchPosition: 1, position: 1, interval: 2.5 },
    ],
  );
});

test('a Clock watch follows selected database and preference changes and cancels cleanly', async (t) => {
  await using dir = await new TemporaryFiles().directory('clock-watch-');
  const location = await fixture(dir.path);
  const source = new AppleClockSource(location);
  const run = await pipeline(source, dir.path, t.signal, [
    source.alarms,
    source.worldClocks,
    source.stopwatchLaps,
  ]);
  using upstream = open(location.database);
  const controller = new AbortController();
  const batches: { streams: string[]; count: number; deleted: number }[] = [];
  try {
    for await (const event of run.watch({
      signal: AbortSignal.any([controller.signal, t.signal]),
    })) {
      if (event.kind !== 'pass') continue;
      const { outcomes } = event;
      batches.push({
        streams: outcomes.map(({ copy }) => copy.from.name).sort(),
        count: outcomes.reduce((sum, { count }) => sum + count, 0),
        deleted: outcomes.reduce((sum, { deleted }) => sum + deleted, 0),
      });
      if (batches.length === 1)
        upstream.exec("UPDATE ZMTCDALARM SET ZTITLE='Watch update'");
      else if (batches.length === 2)
        await writeFile(location.cities, binary({ cities: [] }));
      else if (batches.length === 3)
        await writeFile(
          location.stopwatches,
          binary({ MTStopwatches: { MTStopwatches: [] } }),
        );
      else controller.abort();
    }
  } finally {
    controller.abort();
  }
  assert.deepEqual(batches, [
    {
      streams: ['alarms', 'stopwatchLaps', 'worldClocks'],
      count: 3,
      deleted: 0,
    },
    { streams: ['alarms'], count: 1, deleted: 0 },
    { streams: ['worldClocks'], count: 0, deleted: 1 },
    { streams: ['stopwatchLaps'], count: 0, deleted: 1 },
  ]);
  assert.equal(
    rows(dir.path, 'select title from alarms')[0]?.title,
    'Watch update',
  );
  const stopped = run.watch({ signal: AbortSignal.abort() });
  assert.equal((await stopped.next()).done, true);
});

test('a Clock watch goes on when a preference file is removed, and loads it again when it returns', async (t) => {
  await using dir = await new TemporaryFiles().directory('clock-watch-');
  const location = await fixture(dir.path);
  const source = new AppleClockSource(location);
  const run = await pipeline(source, dir.path, t.signal, [
    source.alarms,
    source.worldClocks,
    source.stopwatchLaps,
  ]);
  using upstream = open(location.database);
  const controller = new AbortController();
  const errors: unknown[] = [];
  const batches: {
    streams: string[];
    count: number;
    failures: string[];
    cities: unknown[];
  }[] = [];
  try {
    for await (const event of run.watch({
      signal: AbortSignal.any([controller.signal, t.signal]),
    })) {
      if (event.kind !== 'pass') continue;
      const { outcomes } = event;
      const failures = outcomes.flatMap(({ failures }) => failures);
      errors.push(...failures.map(({ error }) => error));
      batches.push({
        streams: outcomes.map(({ copy }) => copy.from.name).sort(),
        count: outcomes.reduce((sum, { count }) => sum + count, 0),
        failures: failures.map(({ failureType }) => failureType),
        cities: rows(dir.path, 'select name from worldClocks').map(
          ({ name }) => name,
        ),
      });
      if (batches.length === 1) await rm(location.cities);
      else if (batches.length === 2)
        await writeFile(
          location.cities,
          binary({
            cities: [{ ...city, city: { ...city.city, name: 'Osaka' } }],
          }),
        );
      else if (batches.length === 3)
        upstream.exec("UPDATE ZMTCDALARM SET ZTITLE='After the return'");
      else controller.abort();
    }
  } finally {
    controller.abort();
  }
  assert.deepEqual(batches, [
    {
      streams: ['alarms', 'stopwatchLaps', 'worldClocks'],
      count: 3,
      failures: [],
      cities: ['Tokyo'],
    },
    {
      streams: ['worldClocks'],
      count: 0,
      failures: ['config'],
      cities: ['Tokyo'],
    },
    { streams: ['worldClocks'], count: 1, failures: [], cities: ['Osaka'] },
    { streams: ['alarms'], count: 1, failures: [], cities: ['Osaka'] },
  ]);
  assert.ok(errors.every((error) => error instanceof StoreUnavailableError));
  assert.equal(
    rows(dir.path, 'select title from alarms')[0]?.title,
    'After the return',
  );
});

// Loads this Mac's Clock stores into the warehouse in directory through the
// real pipeline, and gives their location, or skips the test where this Mac
// cannot load them.
async function loadThisMac(
  t: TestContext,
  directory: string,
  signal: AbortSignal,
) {
  if (process.platform !== 'darwin') {
    t.skip('Clock requires macOS');
    return undefined;
  }
  // Clock reads the stores as macOS 27 lays them out. An older macOS, such as
  // the macOS 26 of GitHub's runners (CI run 44391479307), lacks columns the
  // source reads and fails with MissingColumnsError, so this check of the
  // real store runs on macOS 27 or later.
  const macOS = Number(
    execFileSync('/usr/bin/sw_vers', ['-productVersion'], {
      encoding: 'utf8',
    }).split('.')[0],
  );
  if (macOS < 27) {
    t.skip(
      `Clock reads the stores of macOS 27, and this Mac runs macOS ${macOS}`,
    );
    return undefined;
  }
  const location = clockLocation(homedir());
  const run = await pipeline(new AppleClockSource(location), directory, signal);
  try {
    await run.run();
  } catch (error) {
    if (
      error instanceof PipelineError &&
      error.errors.every((cause) => cause instanceof StoreUnavailableError)
    ) {
      t.skip('Clock stores are unavailable to this process');
      return undefined;
    }
    throw error;
  }
  return location;
}

void test.each(
  [
    { table: 'ZMTCDALARM', stream: 'alarms' },
    { table: 'ZMTCDTIMER', stream: 'timers' },
    { table: 'ZMTCDTIMERDURATION', stream: 'timerDurations' },
    { table: 'ZMTCDSOUND', stream: 'sounds' },
    { table: 'ZMTCDCALENDARRELEASE', stream: 'calendarReleases' },
    { table: 'ZMTCDMAKEUPDAY', stream: 'makeupDays' },
    { table: 'ZMTCDREPORT', stream: 'reports' },
  ],
  ({ table, stream }) =>
    test(`this Mac's Clock table ${table} loads read-only through the real pipeline into ${stream}, row for row`, async (t) => {
      await using dir = await new TemporaryFiles().directory('clock-live-');
      const location = await loadThisMac(t, dir.path, t.signal);
      if (location === undefined) return;
      using db = open(location.database, { readOnly: true });

      assert.equal(
        rows(dir.path, `select count(*) n from ${stream}`)[0]?.n,
        db.prepare(`select count(*) n from ${table}`).get()?.n,
      );
    }),
);

test('this Mac Clock world clocks and stopwatches load read-only through the real pipeline, and each timer has its uuid', async (t) => {
  await using dir = await new TemporaryFiles().directory('clock-live-');
  const location = await loadThisMac(t, dir.path, t.signal);
  if (location === undefined) return;
  const cities = await readPlist(location.cities);
  assert.ok(isDictionary(cities));
  assert.ok(Array.isArray(cities.cities));
  assert.equal(
    rows(dir.path, 'select count(*) n from worldClocks')[0]?.n,
    cities.cities.length,
  );
  const daemon = await readPlist(location.stopwatches);
  assert.ok(isDictionary(daemon));
  assert.ok(isDictionary(daemon.MTStopwatches));
  assert.ok(Array.isArray(daemon.MTStopwatches.MTStopwatches));
  assert.equal(
    rows(dir.path, 'select count(*) n from stopwatches')[0]?.n,
    daemon.MTStopwatches.MTStopwatches.length,
  );
  for (const { uuid } of rows(dir.path, 'select uuid from timers'))
    assert.match(String(uuid), /^[A-F0-9-]{36}$/);
});

test('a Clock watch keeps every stream current while its stores hold still', async (t) => {
  await using dir = await new TemporaryFiles().directory('clock-current-');
  const location = await fixture(dir.path);
  const source = new AppleClockSource(location);
  const data = join(dir.path, 'out.sqlite');
  const destination = withWarehouse(new SQLiteDestination({ path: data }));
  const history = new SQLiteSyncHistory();
  const { streams } = await source.discover({ signal: t.signal });
  const clock = createClock();
  const controller = new AbortController();
  const watching = new Pipeline({
    clock,
    history,
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: streams.map(
          (stream) => new Copy(stream, destination.table(stream.name)),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).watch({
    // A check that never comes ends the watch, so the assertion fails.
    signal: AbortSignal.any([controller.signal, t.signal]),
  });
  try {
    await watching.next();
    using out = open(data, { readOnly: true });
    const status = out.prepare(
      'SELECT stream, status, last_successful_sync_at, current_as_of FROM stream_status',
    );
    const [pass] = out
      .prepare('SELECT started_at, completed_at FROM sync_attempts')
      .all();
    // A pass that a check starts would come here.
    const after = watching.next();
    // Nothing changes, so only the watch's next check can move current_as_of.
    // The check is due once the watch waits for its next poll.
    await waitFor(() => assert.ok(clock.countTimers() > 0), {
      signal: t.signal,
      interval: 1,
    });
    await clock.tickAsync(1000);
    await waitFor(
      () => {
        const rows = status.all();
        assert.ok(
          !rows.some(
            ({ current_as_of }) =>
              String(current_as_of) <= String(pass?.started_at),
          ),
          `not current: ${JSON.stringify(rows)}`,
        );
      },
      { signal: t.signal, interval: 100 },
    );

    assert.equal(
      out.prepare('SELECT count(*) AS n FROM sync_attempts').get()?.n,
      1,
    );
    for (const row of status.all()) {
      assert.equal(row.status, 'succeeded', String(row.stream));
      assert.equal(row.last_successful_sync_at, pass?.completed_at);
    }
    controller.abort();
    assert.deepEqual(await after, { done: true, value: undefined });
  } finally {
    controller.abort();
    await watching.return(undefined);
  }
});
