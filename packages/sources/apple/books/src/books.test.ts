import assert from 'node:assert/strict';
import { execFile, spawnSync } from 'node:child_process';
import { mkdirSync } from 'node:fs';
import {
  chmod,
  copyFile,
  mkdir,
  readFile,
  rename,
  rm,
  utimes,
  writeFile,
} from 'node:fs/promises';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { type CustomPromisifyLegacy, promisify } from 'node:util';

import { createClock } from '@sinonjs/fake-timers';
import { SemaphoreSlim } from '@zukhruf/async';
import {
  CheckpointStore,
  ConsumerGroup,
  type Format,
} from '@zukhruf/checkpoint';
import { SqliteDatabase } from '@zukhruf/database/sqlite';
import { TemporaryFiles } from '@zukhruf/fs';
import { open } from '@zukhruf/sqlite-open';
import { Client, FullDiskAccess } from '@zukhruf/tcc';
import { waitFor } from '@zukhruf/testing/async';

import { referenceDate } from '@eltjs/codec-apple-reference-date';
import {
  Connection,
  Copy,
  CopyConfiguration,
  type CopyOutcome,
  LocalFiles,
  Pipeline,
  PipelineError,
  type ReadMessage,
  type ResumedPartition,
  type Source,
  type SourceReadOptions,
  type Stream,
  StreamStatus,
} from '@eltjs/elt';
import {
  SQLiteColumns,
  SQLiteDestination,
  SQLiteSyncHistory,
  type SQLiteTable,
  warehouse,
} from '@eltjs/elt-sqlite';
import {
  BooksSchemaError,
  StoreUnavailableError,
  booksLocation,
} from '@eltjs/sdk-apple-books';

import { AppleBooksSource } from './apple-books-source.ts';

// The destination, with the warehouse declaration applied to its file, as a
// host applies it before the first load.
function withWarehouse(destination: SQLiteDestination): SQLiteDestination {
  using database = open(destination.path);
  warehouse.apply(database, { rows: 'keep' });
  return destination;
}

// The remedy that a denied store gives: the Full Disk Access sentence of
// @zukhruf/tcc for the client that macOS charges this test process to.
const fullDiskAccess = new FullDiskAccess().remedy(
  Client.responsibleFor(process.pid),
);

// Reads catalog from no checkpoint: each extract of each stream starts from
// no state, with the map states of a claim that no run commits.
async function* readFromStart(
  source: Source,
  catalog: readonly CopyConfiguration[],
  options: SourceReadOptions,
): AsyncGenerator<ReadMessage> {
  const group = new ConsumerGroup(
    'test',
    new CheckpointStore(new SqliteDatabase(open(':memory:'))),
  );
  const none: Format<null> = {
    version: 1,
    encode: () => null,
    decode: () => null,
  };
  const resumed = new Map(
    await Promise.all(
      catalog.map(
        async (configuration): Promise<[string, ResumedPartition[]]> => [
          configuration.stream.name,
          await Promise.all(
            (configuration.stream.partitionKey === undefined
              ? [{ scope: '0', partition: null }]
              : source.partitionsOf(configuration)
            ).map(async ({ scope, partition }) => ({
              scope,
              partition,
              state: null,
              states: await group.claim(
                { stream: configuration.stream.name, partition: scope },
                none,
              ),
            })),
          ),
        ],
      ),
    ),
  );
  yield* source.read(catalog, resumed, options);
}

const snake = (name: string) =>
  name.replaceAll(/[A-Z]/g, (letter) => `_${letter.toLowerCase()}`);

// One Apple source loaded as the hosts load it: every stream incrementally
// into the documented reader view <snake_stream> of one SQLite file, with
// files kept beside it.
async function appleImport(
  source: Source,
  directory: string,
  signal: AbortSignal,
) {
  mkdirSync(directory, { recursive: true });
  const path = join(directory, 'data.sqlite');
  const destination = withWarehouse(new SQLiteDestination({ path }));
  const files = new LocalFiles({ directory: join(directory, 'files') });
  const { streams } = await source.discover({ signal });
  const connection = new Connection({
    name: 'apple',
    source,
    destination,
    steps: streams.map(
      (stream) =>
        new Copy(
          stream,
          destination.table(
            snake(stream.name),
            stream.supportsFileTransfer
              ? (columns) => [
                  ...SQLiteColumns.fromSchema(stream.jsonSchema),
                  columns.text('attachmentRef').from(stream.file.store(files)),
                ]
              : undefined,
          ),
          {
            id: stream.name,
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          },
        ),
    ),
  });
  const history = new SQLiteSyncHistory();
  return {
    load: () =>
      new Pipeline({
        clock: globalThis,
        history,
        connections: [connection],
        admission: new SemaphoreSlim(1),
      }).run(),
    read: (sql: string) => {
      using database = open(path, { readOnly: true });
      return database.prepare(sql).all();
    },
  };
}

const escapeXml = (value: string) =>
  value
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;');

function xml(value: unknown): string {
  if (typeof value === 'string') return `<string>${escapeXml(value)}</string>`;
  if (typeof value === 'boolean') return value ? '<true/>' : '<false/>';
  if (typeof value === 'bigint') return `<integer>${value}</integer>`;
  if (typeof value === 'number')
    return Number.isInteger(value)
      ? `<integer>${value}</integer>`
      : `<real>${value}</real>`;
  if (value instanceof Date)
    return `<date>${value.toISOString().replace(/\.\d{3}Z$/, 'Z')}</date>`;
  if (value instanceof Uint8Array)
    return `<data>${Buffer.from(value).toString('base64')}</data>`;
  if (Array.isArray(value)) return `<array>${value.map(xml).join('')}</array>`;
  if (value === null || typeof value !== 'object')
    throw new TypeError(`A property list cannot hold ${String(value)}`);
  return `<dict>${Object.entries(value)
    .filter(([, item]) => item !== undefined)
    .map(([key, item]) => `<key>${escapeXml(key)}</key>${xml(item)}`)
    .join('')}</dict>`;
}

// A property list as macOS writes one: binary, and replaced in one step. It is
// written and converted beside the target and renamed over it, so a watch
// that checks between the write and plutil's rewrite sees no change of its
// own (#7237).
async function writePlist(path: string, value: unknown): Promise<void> {
  const staged = `${path}.writing`;
  await writeFile(
    staged,
    `<?xml version="1.0" encoding="UTF-8"?><plist version="1.0">${xml(value)}</plist>`,
  );
  await run('/usr/bin/plutil', ['-convert', 'binary1', staged]);
  await rename(staged, path);
}

// Seconds since 2001-01-01, as Safari's databases store times.
const appleSeconds = (iso: string) =>
  (Date.parse(iso) - Date.UTC(2001, 0, 1)) / 1000;

// Books' own CREATE TABLE statements, as its stores declare them (Books 8 on
// macOS 27); fixtures insert synthetic rows only.
const librarySchema = `
CREATE TABLE ZBKLIBRARYASSET ( Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZAUTHORCOUNT INTEGER, ZCANREDOWNLOAD INTEGER, ZCOMBINEDSTATE INTEGER, ZCOMPUTEDRATING INTEGER, ZCONTENTTYPE INTEGER, ZDESKTOPSUPPORTLEVEL INTEGER, ZDIDRUNFORYOUENDOFBOOKEXPERIENCE INTEGER, ZDIDWARNABOUTDESKTOPSUPPORT INTEGER, ZFILESIZE INTEGER, ZFINISHEDDATEKIND INTEGER, ZGENERATION INTEGER, ZHASRACSUPPORT INTEGER, ZHASTOOMANYAUTHORS INTEGER, ZHASTOOMANYNARRATORS INTEGER, ZISDEVELOPMENT INTEGER, ZISDOWNLOADINGSUPPLEMENTALCONTENT INTEGER, ZISEPHEMERAL INTEGER, ZISEXPLICIT INTEGER, ZISFINISHED INTEGER, ZISHIDDEN INTEGER, ZISLOCKED INTEGER, ZISNEW INTEGER, ZISPROOF INTEGER, ZISSAMPLE INTEGER, ZISSTOREAUDIOBOOK INTEGER, ZISSUPPLEMENTALCONTENT INTEGER, ZISTRACKEDASRECENT INTEGER, ZMAPPEDASSETCONTENTTYPE INTEGER, ZMETADATAMIGRATIONVERSION INTEGER, ZNARRATORCOUNT INTEGER, ZNOTFINISHED INTEGER, ZPAGECOUNT INTEGER, ZRATING INTEGER, ZSERIESFILTERMODE INTEGER, ZSERIESISCLOUDONLY INTEGER, ZSERIESISHIDDEN INTEGER, ZSERIESISORDERED INTEGER, ZSERIESNEXTFLAG INTEGER, ZSERIESSORTKEY INTEGER, ZSERIESSORTMODE INTEGER, ZSORTKEY INTEGER, ZSTATE INTEGER, ZTASTE INTEGER, ZTASTESYNCEDTOSTORE INTEGER, ZLOCALONLYSERIESITEMSPARENT INTEGER, ZPURCHASEDANDLOCALPARENT INTEGER, ZSERIESCONTAINER INTEGER, ZSUPPLEMENTALCONTENTPARENT INTEGER, ZASSETDETAILSMODIFICATIONDATE TIMESTAMP, ZBOOKHIGHWATERMARKPROGRESS FLOAT, ZBOOKMARKSSERVERMAXMODIFICATIONDATE TIMESTAMP, ZCOVERASPECTRATIO FLOAT, ZCREATIONDATE TIMESTAMP, ZDATEFINISHED TIMESTAMP, ZDURATION FLOAT, ZEXPECTEDDATE TIMESTAMP, ZFILEONDISKLASTTOUCHDATE TIMESTAMP, ZLASTENGAGEDDATE TIMESTAMP, ZLASTOPENDATE TIMESTAMP, ZLOCATIONSERVERMAXMODIFICATIONDATE TIMESTAMP, ZMODIFICATIONDATE TIMESTAMP, ZPURCHASEDATE TIMESTAMP, ZREADINGPROGRESS FLOAT, ZRELEASEDATE TIMESTAMP, ZUPDATEDATE TIMESTAMP, ZVERSIONNUMBER FLOAT, ZSEQUENCENUMBER DECIMAL, ZACCOUNTID VARCHAR, ZASSETGUID VARCHAR, ZASSETID VARCHAR, ZAUTHOR VARCHAR, ZBOOKDESCRIPTION VARCHAR, ZBOOKMARKSSERVERVERSION VARCHAR, ZCOMMENTS VARCHAR, ZCOVERURL VARCHAR, ZCOVERWRITINGMODE VARCHAR, ZDATASOURCEIDENTIFIER VARCHAR, ZDOWNLOADEDDSID VARCHAR, ZEPUBID VARCHAR, ZFAMILYID VARCHAR, ZGENRE VARCHAR, ZGROUPING VARCHAR, ZKIND VARCHAR, ZLANGUAGE VARCHAR, ZLOCATIONSERVERVERSION VARCHAR, ZMAPPEDASSETID VARCHAR, ZPAGEPROGRESSIONDIRECTION VARCHAR, ZPATH VARCHAR, ZPERMLINK VARCHAR, ZPURCHASEDDSID VARCHAR, ZSEQUENCEDISPLAYNAME VARCHAR, ZSERIESID VARCHAR, ZSERIESSTACKIDS VARCHAR, ZSORTAUTHOR VARCHAR, ZSORTTITLE VARCHAR, ZSTOREID VARCHAR, ZSTOREPLAYLISTID VARCHAR, ZTEMPORARYASSETID VARCHAR, ZTITLE VARCHAR, ZVERSIONNUMBERHUMANREADABLE VARCHAR, ZYEAR VARCHAR, ZURL VARCHAR, ZAUTHORNAMES BLOB, ZGENRES BLOB, ZNARRATORNAMES BLOB );
CREATE TABLE ZBKCOLLECTION ( Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZDELETEDFLAG INTEGER, ZHIDDEN INTEGER, ZPLACEHOLDER INTEGER, ZSORTKEY INTEGER, ZSORTMODE INTEGER, ZVIEWMODE INTEGER, ZLASTMODIFICATION TIMESTAMP, ZLOCALMODDATE TIMESTAMP, ZCOLLECTIONID VARCHAR, ZDETAILS VARCHAR, ZTITLE VARCHAR );
CREATE TABLE ZBKCOLLECTIONMEMBER ( Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZSORTKEY INTEGER, ZASSET INTEGER, ZCOLLECTION INTEGER, ZLOCALMODDATE TIMESTAMP, ZASSETID VARCHAR, ZTEMPORARYASSETID VARCHAR );
`;

const annotationsSchema = `
CREATE TABLE ZAEANNOTATION ( Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZANNOTATIONDELETED INTEGER, ZANNOTATIONISUNDERLINE INTEGER, ZANNOTATIONSTYLE INTEGER, ZANNOTATIONTYPE INTEGER, ZPLABSOLUTEPHYSICALLOCATION INTEGER, ZPLLOCATIONRANGEEND INTEGER, ZPLLOCATIONRANGESTART INTEGER, ZANNOTATIONCREATIONDATE TIMESTAMP, ZANNOTATIONMODIFICATIONDATE TIMESTAMP, ZANNOTATIONASSETID VARCHAR, ZANNOTATIONCREATORIDENTIFIER VARCHAR, ZANNOTATIONLOCATION VARCHAR, ZANNOTATIONNOTE VARCHAR, ZANNOTATIONREPRESENTATIVETEXT VARCHAR, ZANNOTATIONSELECTEDTEXT VARCHAR, ZANNOTATIONUUID VARCHAR, ZFUTUREPROOFING1 VARCHAR, ZFUTUREPROOFING10 VARCHAR, ZFUTUREPROOFING11 VARCHAR, ZFUTUREPROOFING12 VARCHAR, ZFUTUREPROOFING2 VARCHAR, ZFUTUREPROOFING3 VARCHAR, ZFUTUREPROOFING4 VARCHAR, ZFUTUREPROOFING5 VARCHAR, ZFUTUREPROOFING6 VARCHAR, ZFUTUREPROOFING7 VARCHAR, ZFUTUREPROOFING8 VARCHAR, ZFUTUREPROOFING9 VARCHAR, ZPLSTORAGEUUID VARCHAR, ZPLUSERDATA BLOB );
`;

const assetDataSchema = `
CREATE TABLE ZBCASSETDETAIL ( Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZDELETEDFLAG INTEGER, ZEDITGENERATION INTEGER, ZFINISHEDDATEKIND INTEGER, ZISFINISHED INTEGER, ZISTRACKEDASRECENT INTEGER, ZNOTFINISHED INTEGER, ZREADINGPOSITIONABSOLUTEPHYSICALLOCATION INTEGER, ZREADINGPOSITIONLOCATIONRANGEEND INTEGER, ZREADINGPOSITIONLOCATIONRANGESTART INTEGER, ZSTARRATING INTEGER, ZSYNCGENERATION INTEGER, ZTASTE INTEGER, ZTASTESYNCEDTOSTORE INTEGER, ZBOOKMARKTIME FLOAT, ZDATEFINISHED TIMESTAMP, ZDATEPLAYBACKTIMEUPDATED TIMESTAMP, ZLASTENGAGEDDATE TIMESTAMP, ZLASTOPENDATE TIMESTAMP, ZMODIFICATIONDATE TIMESTAMP, ZREADINGPOSITIONLOCATIONUPDATEDATE TIMESTAMP, ZREADINGPROGRESS FLOAT, ZREADINGPROGRESSHIGHWATERMARK FLOAT, ZASSETID VARCHAR, ZREADINGPOSITIONANNOTATIONVERSION VARCHAR, ZREADINGPOSITIONASSETVERSION VARCHAR, ZREADINGPOSITIONCFISTRING VARCHAR, ZREADINGPOSITIONSTORAGEUUID VARCHAR, ZSALTEDHASHEDID VARCHAR, ZCKSYSTEMFIELDS BLOB, ZREADINGPOSITIONUSERDATA BLOB );
CREATE TABLE ZBCASSETREVIEW ( Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZDELETEDFLAG INTEGER, ZEDITGENERATION INTEGER, ZSTARRATING INTEGER, ZSYNCGENERATION INTEGER, ZMODIFICATIONDATE TIMESTAMP, ZASSETREVIEWID VARCHAR, ZREVIEWBODY VARCHAR, ZREVIEWTITLE VARCHAR, ZSALTEDHASHEDID VARCHAR, ZUSERID VARCHAR, ZCKSYSTEMFIELDS BLOB );
`;

const readingHistorySchema = `
CREATE TABLE ZCRDTMODELSYNCENTITY ( Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZDELETEDFLAG INTEGER, ZEDITGENERATION INTEGER, ZSYNCGENERATION INTEGER, ZMODIFICATIONDATE TIMESTAMP, ZSALTEDHASHEDID VARCHAR, ZTYPE VARCHAR, ZCKSYSTEMFIELDS BLOB, ZPROTODATA BLOB );
`;

const purchasesSchema = `
CREATE TABLE ZBLJALISCOSERVERITEM ( Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZCONTAINSAUDIO INTEGER, ZISAUDIOBOOK INTEGER, ZISDISABLED INTEGER, ZISEXPLICIT INTEGER, ZISHIDDEN INTEGER, ZISPICTUREBOOK INTEGER, ZISREADALOUD INTEGER, ZNEEDSIMPORT INTEGER, ZPURCHASEHISTORYID INTEGER, ZSTOREACCOUNTID INTEGER, ZDATABASE INTEGER, ZEXPECTEDDATE TIMESTAMP, ZPURCHASEDAT TIMESTAMP, ZARTIST VARCHAR, ZARTWORKTOKENCODE VARCHAR, ZARTWORKURLSTRING VARCHAR, ZCHAPTERMETADATAURLSTRING VARCHAR, ZCLOUDID VARCHAR, ZDISPLAYVERSION VARCHAR, ZFILEEXTENSION VARCHAR, ZGENRE VARCHAR, ZHLSPLAYLISTURLSTRING VARCHAR, ZPURCHASEDTOKENCODE VARCHAR, ZSORTEDAUTHOR VARCHAR, ZSORTEDTITLE VARCHAR, ZSTOREDOWNLOADPARAMETERS VARCHAR, ZSTOREID VARCHAR, ZTITLE VARCHAR, ZADDITIONALAUDIOBOOKINFO BLOB );
`;

const themesSchema = `
CREATE TABLE ZBOOKTHEME ( Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZHASCUSTOMLAYOUT INTEGER, ZISFONTBOLDED INTEGER, ZJUSTIFY INTEGER, ZMULTIPLECOLUMNMODE INTEGER, ZLETTERSPACING FLOAT, ZLINEHEIGHT FLOAT, ZMARGINADJUSTMENT FLOAT, ZWORDSPACING FLOAT, ZIDENTIFIER VARCHAR, ZFONTSBYLANGUAGE BLOB );
`;

// Protocol Buffers wire encoding, enough to build a Coherence document.
const varint = (value: bigint | number) => {
  let rest = BigInt.asUintN(64, BigInt(value));
  const bytes: number[] = [];
  do {
    const byte = Number(rest & 0x7fn);
    rest >>= 7n;
    bytes.push(rest > 0n ? byte | 0x80 : byte);
  } while (rest > 0n);
  return Buffer.from(bytes);
};
const field = (number: number, value: bigint | number | Uint8Array | string) =>
  typeof value === 'number' || typeof value === 'bigint'
    ? Buffer.concat([varint(number << 3), varint(value)])
    : (() => {
        const bytes = typeof value === 'string' ? Buffer.from(value) : value;
        return Buffer.concat([
          varint((number << 3) | 2),
          varint(bytes.length),
          bytes,
        ]);
      })();
const message = (...fields: Uint8Array[]) => Buffer.concat(fields);

const uuid = (seed: number) => Buffer.alloc(16, seed);
const replica = uuid(0xaa);
const timestamp = message(field(1, replica), field(2, 1));
const register = (value: Uint8Array) =>
  message(field(1, message(field(2, timestamp), field(3, value))));
const int = (value: number) => message(field(1, value));
const date = (seconds: number) => message(field(5, message(field(1, seconds))));
const reference = (id: Uint8Array) =>
  message(field(6, message(field(1, id), field(2, message()))));
const dictionary = (entries: readonly [number, Uint8Array][]) =>
  message(
    field(
      3,
      message(
        field(1, uuid(0xdd)),
        field(2, message()),
        ...entries.map(([key, value]) =>
          field(
            3,
            message(
              field(1, int(key)),
              field(2, register(value)),
              field(3, message()),
            ),
          ),
        ),
      ),
    ),
  );
const struct = (fields: Readonly<Record<string, Uint8Array>>) =>
  message(
    field(
      4,
      message(
        ...Object.entries(fields).map(([name, value]) =>
          field(1, message(field(1, name), field(2, value))),
        ),
      ),
    ),
  );
// A counter where each replica records [decrements, increments].
const counter = (contributions: readonly [number, number][]) =>
  message(
    field(
      7,
      message(
        field(1, uuid(0xcc)),
        field(
          2,
          message(
            ...contributions.map(([decrements, increments], index) =>
              field(
                1,
                message(
                  field(1, uuid(0xb0 + index)),
                  field(
                    2,
                    Buffer.concat([varint(decrements), varint(increments)]),
                  ),
                ),
              ),
            ),
          ),
        ),
        field(3, Buffer.alloc(0)),
      ),
    ),
  );

type HistoryMonth = {
  readonly key: number;
  readonly totalTime?: number;
  readonly lastDayStreakOrdinal: number;
  readonly days: readonly {
    readonly day: number;
    readonly reading: readonly [number, number][];
    readonly goal: number;
  }[];
};

// A ReadingHistoryModel document as bookdatastored syncs it: "crdt", format
// version 4, then the protobuf document.
function readingHistoryDocument(
  months: readonly HistoryMonth[],
  streaks: readonly [number, number][],
  version = 4,
): Uint8Array {
  const objects: Uint8Array[] = [];
  let next = 1;
  const object = (value: Uint8Array) => {
    const id = uuid(next++);
    objects.push(field(2, message(field(1, id), field(3, value))));
    return id;
  };
  const monthEntries = months.map(
    ({ key, totalTime, lastDayStreakOrdinal, days }) => {
      const dayEntries = days.map(
        ({ day, reading, goal }) =>
          [
            day,
            reference(
              object(
                struct({
                  readingTime: counter(reading),
                  readingGoal: register(int(goal)),
                }),
              ),
            ),
          ] satisfies [number, Uint8Array],
      );
      const fields: Record<string, Uint8Array> = {
        days: dictionary(dayEntries),
        lastDayStreakOrdinal: register(int(lastDayStreakOrdinal)),
      };
      if (totalTime !== undefined) fields.totalTime = register(int(totalTime));
      return [key, reference(object(struct(fields)))] satisfies [
        number,
        Uint8Array,
      ];
    },
  );
  const root = struct({
    months: dictionary(monthEntries),
    streakRecords: dictionary(
      streaks.map(([days, seconds]) => [days, date(seconds)]),
    ),
  });
  const header = Buffer.alloc(8);
  header.write('crdt', 0, 'latin1');
  header.writeUInt32LE(version, 4);
  return Buffer.concat([header, field(1, root), ...objects]);
}

const defaultHistory = {
  months: [
    { key: 202208, totalTime: 9531, lastDayStreakOrdinal: 0, days: [] },
    {
      key: 202609,
      lastDayStreakOrdinal: -1,
      days: [
        { day: 8, reading: [[0, 1296]], goal: 1800 },
        {
          day: 14,
          reading: [
            [0, 1239],
            [0, 41768],
          ],
          goal: 1800,
        },
      ],
    },
  ],
  streaks: [
    [1, Date.parse('2021-12-09T22:00:00.000Z') / 1000],
    [7, Date.parse('2023-02-06T21:00:00.000Z') / 1000],
  ],
} satisfies {
  months: HistoryMonth[];
  streaks: [number, number][];
};

const at = (iso: string) => appleSeconds(iso);

type BooksFixture = AppleBooksSource['location'] & {
  // Where the fixture's book files live, standing in for iCloud Drive.
  readonly documents: string;
  readonly files: {
    readonly library: string;
    readonly annotations: string;
    readonly assetData: string;
    readonly readingHistory: string;
    readonly purchases: string;
    readonly themes: string;
    readonly appPreferences: string;
    readonly sharedPreferences: string;
  };
};

function database(path: string, schema: string): DatabaseSync {
  // Core Data keeps its stores in WAL mode, the default journal of open().
  const store = open(path);
  store.exec(schema);
  return store;
}

// One library with an EPUB package, a PDF, and a book whose file is gone; its
// annotations, collections, synced reading state, a store review, reading
// history, a store purchase, a custom theme, and the reading goal preferences.
async function booksFixture(root: string): Promise<BooksFixture> {
  const container = join(root, 'container');
  const groupContainer = join(root, 'group');
  const documents = join(root, 'iCloud Books');
  const files = {
    library: join(
      container,
      'Documents/BKLibrary/BKLibrary-1-091020131601.sqlite',
    ),
    annotations: join(
      container,
      'Documents/AEAnnotation/AEAnnotation_v10312011_1727_local.sqlite',
    ),
    assetData: join(
      groupContainer,
      'Documents/BCCloudData-BookDataStoreService/BCAssetData/BCAssetData',
    ),
    readingHistory: join(
      groupContainer,
      'Documents/BCCloudData-BookDataStoreService/CRDTModelSync-ReadingHistoryModel/CRDTModelSync-ReadingHistoryModel',
    ),
    purchases: join(
      groupContainer,
      'Documents/BKJaliscoServerSource/BKJaliscoServerSource-v09182016.sqlite',
    ),
    themes: join(
      container,
      'Library/Application Support/Books/BookTheme.sqlite',
    ),
    appPreferences: join(
      container,
      'Library/Preferences/com.apple.iBooksX.plist',
    ),
    sharedPreferences: join(
      groupContainer,
      'Library/Preferences/group.com.apple.iBooks.plist',
    ),
  };
  for (const path of [...Object.values(files), join(documents, 'x')])
    await mkdir(join(path, '..'), { recursive: true });

  const epub = join(documents, 'Design.epub');
  await mkdir(join(epub, 'META-INF'), { recursive: true });
  await mkdir(join(epub, 'OEBPS'), { recursive: true });
  await writeFile(join(epub, 'mimetype'), 'application/epub+zip');
  await writeFile(
    join(epub, 'META-INF/container.xml'),
    '<?xml version="1.0"?><container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container"><rootfiles><rootfile full-path="OEBPS/content.opf" media-type="application/oebps-package+xml"/></rootfiles></container>',
  );
  await writeFile(join(epub, 'OEBPS/content.opf'), '<package/>');
  await writeFile(
    join(epub, 'OEBPS/chapter.xhtml'),
    '<html>Grids and rhythm</html>',
  );
  const pdf = join(documents, 'Notes.pdf');
  await writeFile(pdf, '%PDF-1.7\n%fixture\n');
  // An EPUB added as a zipped file rather than a package directory.
  const packed = join(documents, 'Packed.epub');
  await writeFile(packed, 'PK zipped epub fixture');

  {
    using store = database(files.library, librarySchema);
    const asset = store.prepare(
      'INSERT INTO ZBKLIBRARYASSET (Z_PK, Z_ENT, Z_OPT, ZASSETID, ZTITLE, ZAUTHOR, ZCONTENTTYPE, ZPATH, ZREADINGPROGRESS, ZBOOKHIGHWATERMARKPROGRESS, ZISFINISHED, ZDATEFINISHED, ZLASTOPENDATE, ZFILESIZE, ZDATASOURCEIDENTIFIER, ZISHIDDEN, ZISSAMPLE, ZSERIESCONTAINER) VALUES (?, 5, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?)',
    );
    asset.run(
      1,
      'A1',
      'Design for Developers',
      'Stephanie Stimac',
      1,
      epub,
      0.5,
      0.75,
      0,
      null,
      at('2026-09-14T11:38:00.000Z'),
      7_000_000,
      'com.apple.ibooks.datasource.ubiquity',
      null,
    );
    asset.run(
      2,
      'P2',
      'Notes',
      null,
      3,
      pdf,
      1,
      1,
      1,
      at('2023-08-21T10:00:00.000Z'),
      at('2023-08-21T10:00:00.000Z'),
      18,
      'com.apple.ibooks.datasource.ubiquity',
      null,
    );
    asset.run(
      3,
      'G3',
      'Gone',
      'Someone',
      1,
      join(documents, 'Gone.epub'),
      0,
      0,
      0,
      null,
      null,
      null,
      'com.apple.ibooks.datasource.ubiquity',
      1,
    );
    asset.run(
      4,
      'Z4',
      'Packed',
      null,
      1,
      packed,
      0,
      0,
      0,
      null,
      null,
      22,
      'com.apple.ibooks.datasource.ubiquity',
      null,
    );
    const collection = store.prepare(
      'INSERT INTO ZBKCOLLECTION (Z_PK, Z_ENT, Z_OPT, ZCOLLECTIONID, ZTITLE, ZDELETEDFLAG, ZHIDDEN, ZPLACEHOLDER, ZSORTKEY, ZLASTMODIFICATION) VALUES (?, 2, 1, ?, ?, 0, 0, 0, ?, ?)',
    );
    collection.run(
      1,
      'Finished_Collection_ID',
      'Finished',
      1,
      at('2025-07-28T00:00:00.000Z'),
    );
    collection.run(
      2,
      '4F1E-WANT',
      'Want to Read',
      2,
      at('2025-07-28T00:00:00.000Z'),
    );
    const member = store.prepare(
      'INSERT INTO ZBKCOLLECTIONMEMBER (Z_PK, Z_ENT, Z_OPT, ZCOLLECTION, ZASSET, ZASSETID, ZSORTKEY, ZLOCALMODDATE) VALUES (?, 3, 1, ?, ?, ?, ?, ?)',
    );
    member.run(1, 1, 2, 'P2', 1, at('2023-08-21T10:00:00.000Z'));
    // A member whose asset left the library keeps its asset identifier.
    member.run(2, 2, null, 'LEFT', 2, at('2025-07-28T00:00:00.000Z'));
  }
  {
    using store = database(files.annotations, annotationsSchema);
    const annotation = store.prepare(
      'INSERT INTO ZAEANNOTATION (Z_PK, Z_ENT, Z_OPT, ZANNOTATIONUUID, ZANNOTATIONASSETID, ZANNOTATIONTYPE, ZANNOTATIONSTYLE, ZANNOTATIONISUNDERLINE, ZANNOTATIONDELETED, ZANNOTATIONSELECTEDTEXT, ZANNOTATIONNOTE, ZANNOTATIONLOCATION, ZFUTUREPROOFING5, ZANNOTATIONCREATORIDENTIFIER, ZANNOTATIONCREATIONDATE, ZANNOTATIONMODIFICATIONDATE) VALUES (?, 1, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
    );
    annotation.run(
      1,
      'H-1',
      'A1',
      2,
      3,
      0,
      0,
      'Grids and rhythm',
      'Use a baseline',
      'epubcfi(/6/4!/4/2,/1:0,/1:16)',
      'Chapter 4',
      'com~apple~iBooks',
      at('2026-09-14T11:35:27.000Z'),
      at('2026-09-14T11:35:27.000Z'),
    );
    annotation.run(
      2,
      'U-2',
      'A1',
      2,
      0,
      1,
      0,
      'underlined',
      null,
      'epubcfi(/6/8!/4/2,/1:0,/1:10)',
      'Chapter 5',
      'com~apple~iBooks',
      at('2026-09-14T11:36:00.000Z'),
      at('2026-09-14T11:36:00.000Z'),
    );
    annotation.run(
      3,
      'R-3',
      'A1',
      3,
      0,
      0,
      0,
      null,
      null,
      'epubcfi(/6/10!/4/2/1:0)',
      null,
      'com~apple~iBooks',
      at('2026-09-14T11:38:00.000Z'),
      at('2026-09-14T11:38:00.000Z'),
    );
    // A deletion marker keeps no book, text or location.
    annotation.run(
      4,
      'D-4',
      '',
      0,
      0,
      0,
      1,
      null,
      null,
      null,
      null,
      'com~apple~iBooks',
      at('2023-01-01T00:00:00.000Z'),
      at('2023-01-01T00:00:00.000Z'),
    );
  }
  {
    using store = database(files.assetData, assetDataSchema);
    const detail = store.prepare(
      'INSERT INTO ZBCASSETDETAIL (Z_PK, Z_ENT, Z_OPT, ZASSETID, ZDELETEDFLAG, ZREADINGPROGRESS, ZREADINGPROGRESSHIGHWATERMARK, ZISFINISHED, ZNOTFINISHED, ZSTARRATING, ZLASTOPENDATE, ZREADINGPOSITIONCFISTRING, ZMODIFICATIONDATE) VALUES (?, 2, 1, ?, 0, ?, ?, ?, ?, 0, ?, ?, ?)',
    );
    detail.run(
      1,
      'A1',
      0.5,
      0.75,
      0,
      1,
      at('2026-09-14T11:38:00.000Z'),
      'epubcfi(/6/10!/4/2/1:0)',
      at('2026-09-14T11:38:00.000Z'),
    );
    // Read on another device; not in this Mac's library.
    detail.run(
      2,
      'ELSEWHERE',
      0.2,
      0.2,
      0,
      null,
      at('2024-01-01T00:00:00.000Z'),
      null,
      at('2024-01-01T00:00:00.000Z'),
    );
    store
      .prepare(
        'INSERT INTO ZBCASSETREVIEW (Z_PK, Z_ENT, Z_OPT, ZASSETREVIEWID, ZDELETEDFLAG, ZSTARRATING, ZREVIEWTITLE, ZREVIEWBODY, ZUSERID, ZMODIFICATIONDATE) VALUES (1, 3, 1, ?, 0, 4, ?, ?, ?, ?)',
      )
      .run(
        'REVIEW-9',
        'Worth it',
        'Clear and practical.',
        '1234567',
        at('2025-01-02T03:04:05.000Z'),
      );
  }
  {
    using store = database(files.readingHistory, readingHistorySchema);
    store
      .prepare(
        "INSERT INTO ZCRDTMODELSYNCENTITY (Z_PK, Z_ENT, Z_OPT, ZTYPE, ZDELETEDFLAG, ZPROTODATA, ZMODIFICATIONDATE) VALUES (1, 4, 1, 'ReadingHistoryModel', 0, ?, ?)",
      )
      .run(
        readingHistoryDocument(defaultHistory.months, defaultHistory.streaks),
        at('2026-09-14T11:38:00.000Z'),
      );
  }
  {
    using store = database(files.purchases, purchasesSchema);
    store
      .prepare(
        "INSERT INTO ZBLJALISCOSERVERITEM (Z_PK, Z_ENT, Z_OPT, ZSTOREID, ZTITLE, ZARTIST, ZFILEEXTENSION, ZPURCHASEDAT, ZISAUDIOBOOK, ZPURCHASEDTOKENCODE, ZSTOREDOWNLOADPARAMETERS) VALUES (1, 4, 1, '1587320271', 'Bought', 'An Author', 'epub', ?, 0, 'SECRET-TOKEN', 'SECRET-PARAMS')",
      )
      .run(at('2022-05-01T00:00:00.000Z'));
  }
  {
    using store = database(files.themes, themesSchema);
    store.exec(
      "INSERT INTO ZBOOKTHEME (Z_PK, Z_ENT, Z_OPT, ZIDENTIFIER, ZISFONTBOLDED, ZJUSTIFY, ZLINEHEIGHT) VALUES (1, 1, 1, 'Quiet', 1, 0, 1.4)",
    );
  }
  await writePlist(files.appPreferences, {
    'ReadingGoals.StreakDay': { goal: 1800 },
    'ReadingHistory.CurrentStreak': 0,
  });
  await writePlist(files.sharedPreferences, {
    BKReadingGoalsUserDefaultsKey: true,
    streakDatUserDefaultsKey: {
      date: new Date('2022-03-05T08:02:05.000Z'),
      goal: 1800,
    },
  });
  return { container, groupContainer, documents, files };
}

const command: CustomPromisifyLegacy<typeof execFile.__promisify__> = execFile;
const run = promisify(command);
const rows = <T extends object>(found: Iterable<T>) =>
  [...found].map((row) => ({ ...row }));

const isRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === 'object' && value !== null && !Array.isArray(value);

// The records one full-refresh read of a stream yields, in the order Books
// yields them.
async function readStream(
  source: AppleBooksSource,
  stream: Stream,
): Promise<Record<string, unknown>[]> {
  const messages = await Array.fromAsync(
    readFromStart(
      source,
      [
        new CopyConfiguration(stream, {
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
      ],
      { clock: globalThis },
    ),
  );
  for (const message of messages)
    if (message instanceof StreamStatus && message.status === 'FAILED')
      throw message.error;
  return messages.flatMap((message) =>
    'data' in message && isRecord(message.data) ? [message.data] : [],
  );
}

// The fields of the record whose key field holds the given value.
const fieldsOf = (
  records: readonly Record<string, unknown>[],
  key: string,
  value: unknown,
  fields: readonly string[],
) => {
  const found = records.find((record) => record[key] === value);
  assert.ok(found, `no record with ${key} ${String(value)}`);
  return Object.fromEntries(fields.map((field) => [field, found[field]]));
};

// The streams one load of a fresh fixture under root fails after a change to
// it, each with its error as text.
async function failedAfter(
  root: string,
  change: (location: BooksFixture) => Promise<void>,
  signal: AbortSignal,
): Promise<Record<string, string>> {
  const location = await booksFixture(root);
  await change(location);
  const books = await appleImport(
    new AppleBooksSource(location),
    join(root, 'import'),
    signal,
  );
  const failure = await books.load().then(
    () => null,
    (error: unknown) => error,
  );
  if (failure === null) return {};
  assert.ok(failure instanceof PipelineError);
  return Object.fromEntries(
    failure.results
      .filter(({ failures }) => failures.length > 0)
      .map(({ copy, failures }) => [
        copy.from.name,
        String(failures[0]?.error),
      ]),
  );
}

// The failed streams whose error one of the patterns does not match.
const unlike = (
  failed: Readonly<Record<string, string>>,
  ...patterns: readonly RegExp[]
) =>
  Object.entries(failed).filter(
    ([, error]) => !patterns.every((pattern) => pattern.test(error)),
  );

// Rebuilds a table the way a later Books might lay it out: the same columns
// and rows, without its Z_PK.
function withoutPrimaryKey(path: string, table: string): void {
  using store = open(path);
  const columns = store
    .prepare('SELECT name FROM pragma_table_info(?)')
    .all(table)
    .flatMap(({ name }) =>
      typeof name === 'string' && name !== 'Z_PK' ? [name] : [],
    );
  store.exec(`CREATE TABLE rebuilt AS SELECT ${columns.join(', ')} FROM ${table};
    DROP TABLE ${table};
    ALTER TABLE rebuilt RENAME TO ${table}`);
}

// NSDate's distantPast and distantFuture in seconds since 2001-01-01, which
// Core Data and property lists store to mean "none".
const distantPast = -63_114_076_800;
const distantFuture = 63_113_904_000;
const fromAppleSeconds = referenceDate;

// The streams whose copies failed, sorted, under each kind of failure they
// reported.
function failedStreams(error: {
  readonly results: readonly {
    readonly copy: {
      readonly from: { readonly name: string };
    };
    readonly failures: readonly { readonly failureType: string }[];
  }[];
}): Record<string, string[]> {
  const streams: Record<string, string[]> = {};
  for (const { copy, failures } of error.results)
    for (const failureType of new Set(
      failures.map(({ failureType }) => failureType),
    ))
      (streams[failureType] ??= []).push(copy.from.name);
  for (const names of Object.values(streams)) names.sort();
  return streams;
}

test('Books reads its library, annotations, synced reading state and reading history as documented views', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');
  const location = await booksFixture(scratch.path);
  const source = new AppleBooksSource(location);
  const books = await appleImport(
    source,
    join(scratch.path, 'import'),
    t.signal,
  );

  await books.load();

  const described = new Set(
    books
      .read(
        `SELECT name FROM catalog WHERE kind = 'view' AND description <> ''`,
      )
      .map(({ name }) => name),
  );
  const views = (await source.discover({ signal: t.signal })).streams
    .map(({ name }) => snake(name))
    .sort();
  assert.deepEqual(views, [
    'annotations',
    'asset_details',
    'book_files',
    'collection_members',
    'collections',
    'library_assets',
    'purchases',
    'reading_days',
    'reading_goal',
    'reading_months',
    'reviews',
    'streak_records',
    'themes',
  ]);
  assert.deepEqual(
    views.filter((view) => !described.has(view)),
    [],
  );
  assert.deepEqual(
    rows(
      books.read(
        `SELECT "assetId", title, "contentType", "readingProgress" AS progress, "isFinished", "finishedAt", "seriesContainerId" FROM library_assets ORDER BY "assetId"`,
      ),
    ),
    [
      {
        assetId: 'A1',
        title: 'Design for Developers',
        contentType: 'epub',
        progress: 0.5,
        isFinished: 0,
        finishedAt: null,
        seriesContainerId: null,
      },
      {
        assetId: 'G3',
        title: 'Gone',
        contentType: 'epub',
        progress: 0,
        isFinished: 0,
        finishedAt: null,
        seriesContainerId: 1,
      },
      {
        assetId: 'P2',
        title: 'Notes',
        contentType: 'pdf',
        progress: 1,
        isFinished: 1,
        finishedAt: '2023-08-21T10:00:00.000Z',
        seriesContainerId: null,
      },
      {
        assetId: 'Z4',
        title: 'Packed',
        contentType: 'epub',
        progress: 0,
        isFinished: 0,
        finishedAt: null,
        seriesContainerId: null,
      },
    ],
  );
  assert.deepEqual(
    rows(
      books.read(
        `SELECT id, "collectionId", "libraryAssetId", "assetId" FROM collection_members ORDER BY id`,
      ),
    ),
    [
      { id: 1, collectionId: 1, libraryAssetId: 2, assetId: 'P2' },
      // A member whose book left the library keeps only its identifier.
      { id: 2, collectionId: 2, libraryAssetId: null, assetId: 'LEFT' },
    ],
  );
  assert.deepEqual(
    rows(
      books.read(
        `SELECT id, uuid, "assetId", kind, style, underline, deleted, "selectedText", note, chapter FROM annotations ORDER BY id`,
      ),
    ),
    [
      {
        id: 1,
        uuid: 'H-1',
        assetId: 'A1',
        kind: 'highlight',
        style: 3,
        underline: 0,
        deleted: 0,
        selectedText: 'Grids and rhythm',
        note: 'Use a baseline',
        chapter: 'Chapter 4',
      },
      {
        id: 2,
        uuid: 'U-2',
        assetId: 'A1',
        kind: 'highlight',
        style: 0,
        underline: 1,
        deleted: 0,
        selectedText: 'underlined',
        note: null,
        chapter: 'Chapter 5',
      },
      {
        id: 3,
        uuid: 'R-3',
        assetId: 'A1',
        kind: 'readingPosition',
        style: 0,
        underline: 0,
        deleted: 0,
        selectedText: null,
        note: null,
        chapter: null,
      },
      {
        id: 4,
        uuid: 'D-4',
        assetId: null,
        kind: null,
        style: 0,
        underline: 0,
        deleted: 1,
        selectedText: null,
        note: null,
        chapter: null,
      },
    ],
  );
  assert.deepEqual(
    rows(
      books.read(
        `SELECT "assetId", "notFinished", position FROM asset_details ORDER BY "assetId"`,
      ),
    ),
    [
      {
        assetId: 'A1',
        notFinished: 1,
        position: 'epubcfi(/6/10!/4/2/1:0)',
      },
      { assetId: 'ELSEWHERE', notFinished: null, position: null },
    ],
  );
  assert.deepEqual(
    rows(
      books.read(
        `SELECT month, "summarizedSeconds" AS summarized, "lastDayStreakOrdinal" AS streak, "dayCount" AS days FROM reading_months ORDER BY month`,
      ),
    ),
    [
      { month: '2022-08', summarized: 9531, streak: 0, days: 0 },
      { month: '2026-09', summarized: null, streak: -1, days: 2 },
    ],
  );
  assert.deepEqual(
    rows(
      books.read(
        `SELECT date, month, "readingSeconds" AS seconds, "goalSeconds" AS goal FROM reading_days ORDER BY date`,
      ),
    ),
    [
      { date: '2026-09-08', month: '2026-09', seconds: 1296, goal: 1800 },
      // Two devices' contributions add up.
      { date: '2026-09-14', month: '2026-09', seconds: 43007, goal: 1800 },
    ],
  );
  assert.deepEqual(
    rows(
      books.read(`SELECT days, "reachedAt" FROM streak_records ORDER BY days`),
    ),
    [
      { days: 1, reachedAt: '2021-12-09T22:00:00.000Z' },
      { days: 7, reachedAt: '2023-02-06T21:00:00.000Z' },
    ],
  );
  assert.deepEqual(
    rows(
      books.read(
        `SELECT enabled, "dailyGoalSeconds" AS goal, "goalSetAt", "currentStreakDays" AS streak FROM reading_goal`,
      ),
    ),
    [
      {
        enabled: 1,
        goal: 1800,
        goalSetAt: '2022-03-05T08:02:05.000Z',
        streak: 0,
      },
    ],
  );
  // Download tokens and DRM parameters never reach the import.
  const purchase = rows(books.read('SELECT * FROM purchases'));
  assert.equal(purchase.length, 1);
  assert.equal(purchase[0]?.storeId, '1587320271');
  assert.doesNotMatch(JSON.stringify(purchase), /SECRET/);
  assert.deepEqual(
    rows(
      books.read(
        `SELECT id, identifier, "boldText", "lineHeight" AS height FROM themes`,
      ),
    ),
    [{ id: 1, identifier: 'Quiet', boldText: 1, height: 1.4 }],
  );
});

test('Books stores each book on this Mac as one file, packing an EPUB directory into an .epub, and reports a missing one without a file', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');
  const location = await booksFixture(scratch.path);
  const books = await appleImport(
    new AppleBooksSource(location),
    join(scratch.path, 'import'),
    t.signal,
  );

  await books.load();
  const files = rows(
    books.read(
      `SELECT "assetId", format, "availableLocally", "fileCount" AS count, "attachmentRef" FROM book_files ORDER BY "assetId"`,
    ),
  );
  await books.load();
  const again = rows(
    books.read(`SELECT "attachmentRef" FROM book_files ORDER BY "assetId"`),
  );

  assert.deepEqual(
    files.map(({ attachmentRef, ...file }) => ({
      ...file,
      stored: attachmentRef !== null,
    })),
    [
      {
        assetId: 'A1',
        format: 'epub-package',
        availableLocally: 1,
        count: 4,
        stored: true,
      },
      {
        assetId: 'G3',
        format: 'epub-package',
        availableLocally: 0,
        count: null,
        stored: false,
      },
      {
        assetId: 'P2',
        format: 'file',
        availableLocally: 1,
        count: 1,
        stored: true,
      },
      // A zipped .epub is a single file, exported as it is.
      {
        assetId: 'Z4',
        format: 'file',
        availableLocally: 1,
        count: 1,
        stored: true,
      },
    ],
  );
  const [epub, , pdf, zipped] = files.map(({ attachmentRef }) => attachmentRef);
  const at = (ref: unknown) =>
    join(scratch.path, 'import', 'files', String(ref));
  assert.strictEqual(typeof epub, 'string');
  assert.match(String(epub), /\.epub$/);
  const listing = (await run('/usr/bin/unzip', ['-Z1', at(epub)])).stdout
    .trim()
    .split('\n');
  assert.deepEqual(listing, [
    'mimetype',
    'META-INF/container.xml',
    'OEBPS/chapter.xhtml',
    'OEBPS/content.opf',
  ]);
  await run('/usr/bin/unzip', ['-tq', at(epub)]);
  // The mimetype is the first entry's stored bytes, right after its header.
  assert.equal(
    (await readFile(at(epub))).subarray(38, 58).toString(),
    'application/epub+zip',
  );
  assert.strictEqual(typeof pdf, 'string');
  assert.equal(await readFile(at(pdf), 'utf8'), '%PDF-1.7\n%fixture\n');
  assert.strictEqual(typeof zipped, 'string');
  assert.equal(await readFile(at(zipped), 'utf8'), 'PK zipped epub fixture');
  // The same package yields the same bytes, so a rerun keeps the same copy.
  assert.deepEqual(
    again,
    files.map(({ attachmentRef }) => ({ attachmentRef })),
  );
});

test('Books follows each store on its own: a rerun writes nothing, and edits, deletions and changed book files land', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');
  const location = await booksFixture(scratch.path);
  const books = await appleImport(
    new AppleBooksSource(location),
    join(scratch.path, 'import'),
    t.signal,
  );
  // What a load committed to the annotations, library and book files it copied.
  const written = (loaded: Awaited<ReturnType<typeof books.load>>) =>
    Object.fromEntries(
      loaded
        .filter(({ copy }) =>
          ['annotations', 'libraryAssets', 'bookFiles'].includes(
            copy.from.name,
          ),
        )
        .map(({ copy, count, deleted }) => [
          copy.from.name,
          { count, deleted },
        ]),
    );
  const first = written(await books.load());
  const epubBefore = books.read(
    `SELECT "attachmentRef" FROM book_files WHERE "assetId" = 'A1'`,
  )[0]?.attachmentRef;

  const unchanged = written(await books.load());
  {
    using store = open(location.files.annotations);
    store.exec("DELETE FROM ZAEANNOTATION WHERE ZANNOTATIONUUID = 'U-2'");
    store.exec(
      "UPDATE ZAEANNOTATION SET ZANNOTATIONNOTE = 'Rhythm first' WHERE ZANNOTATIONUUID = 'H-1'",
    );
  }
  {
    using store = open(location.files.readingHistory);
    store.prepare('UPDATE ZCRDTMODELSYNCENTITY SET ZPROTODATA = ?').run(
      readingHistoryDocument(
        [
          ...defaultHistory.months.slice(0, 1),
          {
            key: 202609,
            lastDayStreakOrdinal: -1,
            days: [{ day: 8, reading: [[0, 1400]], goal: 1800 }],
          },
        ],
        defaultHistory.streaks,
      ),
    );
  }
  await writeFile(
    join(location.documents, 'Design.epub/OEBPS/chapter.xhtml'),
    '<html>Grids, rhythm and type</html>',
  );
  const edited = written(await books.load());

  assert.deepEqual(first, {
    libraryAssets: { count: 4, deleted: 0 },
    bookFiles: { count: 4, deleted: 0 },
    annotations: { count: 4, deleted: 0 },
  });
  assert.deepEqual(unchanged, {
    libraryAssets: { count: 0, deleted: 0 },
    bookFiles: { count: 0, deleted: 0 },
    annotations: { count: 0, deleted: 0 },
  });
  assert.deepEqual(
    rows(books.read('SELECT uuid, note FROM annotations ORDER BY id')),
    [
      { uuid: 'H-1', note: 'Rhythm first' },
      { uuid: 'R-3', note: null },
      { uuid: 'D-4', note: null },
    ],
  );
  assert.deepEqual(
    rows(
      books.read(
        `SELECT date, "readingSeconds" AS seconds FROM reading_days ORDER BY date`,
      ),
    ),
    [{ date: '2026-09-08', seconds: 1400 }],
  );
  // Only the changed book file is written again; the library is untouched.
  assert.deepEqual(edited, {
    libraryAssets: { count: 0, deleted: 0 },
    bookFiles: { count: 1, deleted: 0 },
    annotations: { count: 1, deleted: 1 },
  });
  const epubAfter = books.read(
    `SELECT "attachmentRef" FROM book_files WHERE "assetId" = 'A1'`,
  )[0]?.attachmentRef;
  assert.notEqual(epubAfter, epubBefore);
  assert.match(
    (
      await run('/usr/bin/unzip', [
        '-p',
        join(scratch.path, 'import', 'files', String(epubAfter)),
        'OEBPS/chapter.xhtml',
      ])
    ).stdout,
    /Grids, rhythm and type/,
  );
});

test(
  'Books names Full Disk Access for a preference file it may not read, fails only readingGoal, and keeps the rows it had',
  {
    // chmod denies nothing on Windows, and nothing to root.
    skip: process.platform === 'win32' || process.getuid?.() === 0,
  },
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('books-');
    const location = await booksFixture(scratch.path);
    const source = new AppleBooksSource(location);
    const books = await appleImport(
      source,
      join(scratch.path, 'import'),
      t.signal,
    );
    await books.load();
    // chmod stands in for macOS withholding Full Disk Access: the read of the
    // file is refused with EACCES where a privacy denial gives EPERM, and the
    // file is there for both.
    await using denial = new AsyncDisposableStack();
    await chmod(location.files.appPreferences, 0o000);
    denial.defer(() => chmod(location.files.appPreferences, 0o644));

    const failure = await books.load().then(
      () => null,
      (error: unknown) => error,
    );

    assert.ok(failure instanceof PipelineError);
    const failed = Object.fromEntries(
      failure.results
        .filter(({ failures }) => failures.length > 0)
        .map(({ copy, failures }) => [
          copy.from.name,
          String(failures[0]?.error),
        ]),
    );
    // The store fails only its own stream.
    assert.deepEqual(Object.keys(failed), ['readingGoal']);
    assert.match(
      failed.readingGoal ?? '',
      new RegExp(
        `com\\.apple\\.iBooksX\\.plist cannot be read\\. ${RegExp.escape(fullDiskAccess)}`,
      ),
    );
    assert.deepEqual(failedStreams(failure), { config: ['readingGoal'] });
    assert.deepEqual(
      rows(
        books.read(`SELECT (SELECT count(*) FROM asset_details) AS details,
        (SELECT count(*) FROM reading_days) AS days,
        (SELECT count(*) FROM reading_goal) AS goal,
        (SELECT count(*) FROM annotations) AS annotations`),
      ),
      [{ details: 2, days: 2, goal: 1, annotations: 4 }],
    );
    const messages = await Array.fromAsync(
      readFromStart(
        source,
        [
          new CopyConfiguration(source.readingGoal, {
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          }),
        ],
        { clock: globalThis },
      ),
    );
    const status = messages.find(
      (message) =>
        message instanceof StreamStatus && message.status === 'FAILED',
    );
    assert.ok(status instanceof StreamStatus);
    assert.ok(status.error instanceof StoreUnavailableError);
  },
);

test('Books fails readingGoal with the file system error itself when a folder is where a preference file belongs, and does not call it unavailable', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');
  const location = await booksFixture(scratch.path);
  await rm(location.files.appPreferences);
  await mkdir(location.files.appPreferences);
  const books = await appleImport(
    new AppleBooksSource(location),
    join(scratch.path, 'import'),
    t.signal,
  );

  const failure = await books.load().then(
    () => null,
    (error: unknown) => error,
  );

  assert.ok(failure instanceof PipelineError);
  assert.deepEqual(
    failure.results.flatMap(({ copy, failures }) =>
      failures.map(({ error }) => [
        copy.from.name,
        error instanceof StoreUnavailableError,
        Error.isError(error) && 'code' in error ? error.code : undefined,
      ]),
    ),
    [['readingGoal', false, 'EISDIR']],
  );
});

test('Books refuses a store in a layout it does not know and a reading history format it does not know, fails only their streams, and keeps the rows it had', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');
  const location = await booksFixture(scratch.path);
  const source = new AppleBooksSource(location);
  const books = await appleImport(
    source,
    join(scratch.path, 'import'),
    t.signal,
  );
  await books.load();
  {
    using store = open(location.files.assetData);
    store.exec('ALTER TABLE ZBCASSETDETAIL DROP COLUMN ZREADINGPROGRESS');
  }
  {
    using store = open(location.files.readingHistory);
    store
      .prepare('UPDATE ZCRDTMODELSYNCENTITY SET ZPROTODATA = ?')
      .run(
        readingHistoryDocument(
          defaultHistory.months,
          defaultHistory.streaks,
          6,
        ),
      );
  }

  const failure = await books.load().then(
    () => null,
    (error: unknown) => error,
  );

  assert.ok(failure instanceof PipelineError);
  const failed = Object.fromEntries(
    failure.results
      .filter(({ failures }) => failures.length > 0)
      .map(({ copy, failures }) => [
        copy.from.name,
        String(failures[0]?.error),
      ]),
  );
  // Each store fails only its own streams.
  assert.deepEqual(Object.keys(failed).sort(), [
    'assetDetails',
    'readingDays',
    'readingMonths',
    'reviews',
    'streakRecords',
  ]);
  assert.match(
    failed.assetDetails ?? '',
    /lacks the columns ZBCASSETDETAIL\.ZREADINGPROGRESS/,
  );
  assert.match(
    failed.readingDays ?? '',
    /missing reading history format version 6/,
  );
  assert.deepEqual(failedStreams(failure), {
    system: [
      'assetDetails',
      'readingDays',
      'readingMonths',
      'reviews',
      'streakRecords',
    ],
  });
  assert.deepEqual(
    rows(
      books.read(`SELECT (SELECT count(*) FROM asset_details) AS details,
        (SELECT count(*) FROM reading_days) AS days,
        (SELECT count(*) FROM reading_goal) AS goal,
        (SELECT count(*) FROM annotations) AS annotations`),
    ),
    [{ details: 2, days: 2, goal: 1, annotations: 4 }],
  );
  const history = await Array.fromAsync(
    readFromStart(
      source,
      [
        new CopyConfiguration(source.readingMonths, {
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
      ],
      { clock: globalThis },
    ),
  );
  const historyStatus = history.find(
    (message) => message instanceof StreamStatus && message.status === 'FAILED',
  );
  assert.ok(historyStatus instanceof StreamStatus);
  assert.ok(historyStatus.error instanceof BooksSchemaError);
});

// Watches the streams into a new SQLite import, as a host watches Books.
function watchBooks(
  source: AppleBooksSource,
  streams: readonly Stream[],
  directory: string,
  signal: AbortSignal,
) {
  mkdirSync(directory, { recursive: true });
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(directory, 'data.sqlite'),
    }),
  );
  return new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'books',
        source,
        destination,
        steps: streams.map(
          (stream) => new Copy(stream, destination.table(stream.name)),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).watch({ signal });
}

test('a Books watch loads only the streams of the store that changed, while Books keeps its databases open', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');
  const location = await booksFixture(scratch.path);
  const source = new AppleBooksSource(location);
  const streams = [
    source.libraryAssets,
    source.annotations,
    source.assetDetails,
    source.readingGoal,
  ];
  // Books and bookdatastored hold their connections, and so their WALs, open.
  using annotations = open(location.files.annotations);
  using assetData = open(location.files.assetData);
  const controller = new AbortController();
  const woken: string[][] = [];

  for await (const event of watchBooks(
    source,
    streams,
    join(scratch.path, 'import'),
    // A pass that never comes ends the watch, so the assertion fails.
    AbortSignal.any([controller.signal, t.signal]),
  )) {
    if (event.kind !== 'pass') continue;
    const { outcomes } = event;
    woken.push(outcomes.map(({ copy }) => copy.from.name));
    if (woken.length === 1)
      annotations.exec(
        "UPDATE ZAEANNOTATION SET ZANNOTATIONNOTE = 'Watched' WHERE ZANNOTATIONUUID = 'H-1'",
      );
    else if (woken.length === 2)
      await writePlist(location.files.appPreferences, {
        'ReadingGoals.StreakDay': { goal: 600 },
        'ReadingHistory.CurrentStreak': 1,
      });
    else if (woken.length === 3)
      assetData.exec(
        "UPDATE ZBCASSETDETAIL SET ZREADINGPROGRESS = 0.6 WHERE ZASSETID = 'A1'",
      );
    else controller.abort();
  }

  assert.deepEqual(woken, [
    ['libraryAssets', 'annotations', 'assetDetails', 'readingGoal'],
    ['annotations'],
    ['readingGoal'],
    ['assetDetails'],
  ]);
});

test(
  'a Books watch keeps loading the streams of its other stores after one store becomes unreadable, and the read of that store says why',
  {
    // chmod denies nothing on Windows, and nothing to root.
    skip: process.platform === 'win32' || process.getuid?.() === 0,
  },
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('books-');
    const location = await booksFixture(scratch.path);
    const source = new AppleBooksSource(location);
    // bookdatastored holds its connection, and so its WAL, open.
    using assetData = open(location.files.assetData);
    // macOS denies the store, as when Full Disk Access is taken back: a
    // database this process may not open takes the place of the annotations.
    const denied = join(scratch.path, 'denied.sqlite');
    await copyFile(location.files.annotations, denied);
    await chmod(denied, 0o000);
    const controller = new AbortController();
    const passes: CopyOutcome<SQLiteTable>[][] = [];

    for await (const event of watchBooks(
      source,
      [source.annotations, source.assetDetails],
      join(scratch.path, 'import'),
      // A pass that never comes ends the watch, so the assertion fails.
      AbortSignal.any([controller.signal, t.signal]),
    )) {
      if (event.kind !== 'pass') continue;
      const { outcomes } = event;
      passes.push([...outcomes]);
      if (passes.length === 1) {
        await rename(denied, location.files.annotations);
        assetData.exec(
          "UPDATE ZBCASSETDETAIL SET ZREADINGPROGRESS = 0.6 WHERE ZASSETID = 'A1'",
        );
      } else if (
        passes.at(-1)?.some(({ copy }) => copy.from.name === 'assetDetails')
      )
        controller.abort();
    }

    const later = passes.slice(1).flat();
    assert.ok(
      later.some(
        ({ copy, failures }) =>
          copy.from.name === 'assetDetails' && failures.length === 0,
      ),
      `the asset data commit loaded nothing: ${JSON.stringify(later.map(({ copy }) => copy.from.name))}`,
    );
    const [failure] =
      later.find(({ copy }) => copy.from.name === 'annotations')?.failures ??
      [];
    assert.ok(failure?.error instanceof StoreUnavailableError);
    assert.equal(failure.failureType, 'config');
  },
);

test('Books imports library assets with oversized integers in unused columns', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');
  const location = await booksFixture(scratch.path);
  const source = new AppleBooksSource(location);
  const fields = Object.keys(source.libraryAssets.jsonSchema.properties ?? {})
    .map((name) => `"${name}"`)
    .join(', ');
  const query = `SELECT ${fields} FROM library_assets ORDER BY "assetId"`;
  const before = await appleImport(
    source,
    join(scratch.path, 'before'),
    t.signal,
  );
  await before.load();
  const expected = before.read(query);
  assert.equal(expected.length, 4);

  {
    using library = open(location.files.library);
    // None of these internal columns is an exported asset field. A new
    // Books column must not silently become another input to the reader.
    library.exec(`
      ALTER TABLE ZBKLIBRARYASSET ADD COLUMN ZUNMAPPEDCOUNTER INTEGER;
      UPDATE ZBKLIBRARYASSET SET
        ZSORTKEY = 9223372036854775807,
        ZSERIESSORTKEY = -9223372036854775808,
        ZGENERATION = 9007199254740993,
        ZUNMAPPEDCOUNTER = 9223372036854775807;
    `);
  }
  const after = await appleImport(
    new AppleBooksSource(location),
    join(scratch.path, 'after'),
    t.signal,
  );

  await after.load();

  assert.deepEqual(after.read(query), expected);
});

// One import of a fresh fixture under root, loaded after running sql on one
// of its stores.
async function loadedAfter(
  root: string,
  store: keyof BooksFixture['files'],
  sql: string,
  signal: AbortSignal,
) {
  const location = await booksFixture(root);
  {
    using database = open(location.files[store]);
    database.exec(sql);
  }
  const books = await appleImport(
    new AppleBooksSource(location),
    join(root, 'import'),
    signal,
  );
  await books.load();
  return books;
}

// Books' indexes on its business identifiers are not unique; only Z_PK is a
// key (ADR 0022 of elt), so each of these repeats is a row of its own.
test('Books loads every library asset and its book file when two rows hold one asset identifier', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');

  const books = await loadedAfter(
    scratch.path,
    'library',
    `INSERT INTO ZBKLIBRARYASSET (Z_PK, Z_ENT, Z_OPT, ZASSETID, ZTITLE, ZCONTENTTYPE, ZPATH, ZSERIESCONTAINER)
       SELECT 5, Z_ENT, Z_OPT, ZASSETID, 'Design, again', ZCONTENTTYPE, ZPATH, 1 FROM ZBKLIBRARYASSET WHERE Z_PK = 1`,
    t.signal,
  );

  assert.deepEqual(
    rows(
      books.read(
        `SELECT "id", "assetId", "title", "seriesContainerId" FROM library_assets WHERE "assetId" = 'A1' ORDER BY "id"`,
      ),
    ),
    [
      {
        id: 1,
        assetId: 'A1',
        title: 'Design for Developers',
        seriesContainerId: null,
      },
      { id: 5, assetId: 'A1', title: 'Design, again', seriesContainerId: 1 },
    ],
  );
  assert.deepEqual(
    rows(
      books.read(
        `SELECT "libraryAssetId", "assetId", "attachmentRef" IS NOT NULL AS stored FROM book_files WHERE "assetId" = 'A1' ORDER BY "libraryAssetId"`,
      ),
    ),
    [
      { libraryAssetId: 1, assetId: 'A1', stored: 1 },
      { libraryAssetId: 5, assetId: 'A1', stored: 1 },
    ],
  );
});

test('Books loads every collection when two rows hold one collection identifier', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');

  const books = await loadedAfter(
    scratch.path,
    'library',
    `INSERT INTO ZBKCOLLECTION (Z_PK, Z_ENT, Z_OPT, ZCOLLECTIONID, ZTITLE, ZDELETEDFLAG, ZHIDDEN, ZPLACEHOLDER)
       VALUES (3, 2, 1, 'Finished_Collection_ID', 'Finished again', 0, 0, 0)`,
    t.signal,
  );

  assert.deepEqual(
    rows(
      books.read(
        `SELECT "id", "identifier", "title" FROM collections ORDER BY "id"`,
      ),
    ),
    [
      { id: 1, identifier: 'Finished_Collection_ID', title: 'Finished' },
      { id: 2, identifier: '4F1E-WANT', title: 'Want to Read' },
      { id: 3, identifier: 'Finished_Collection_ID', title: 'Finished again' },
    ],
  );
});

test('Books loads every collection member when one book is a member of one collection twice', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');

  const books = await loadedAfter(
    scratch.path,
    'library',
    `INSERT INTO ZBKCOLLECTIONMEMBER (Z_PK, Z_ENT, Z_OPT, ZCOLLECTION, ZASSET, ZASSETID, ZSORTKEY)
       VALUES (3, 3, 1, 1, 2, 'P2', 3)`,
    t.signal,
  );

  assert.deepEqual(
    rows(
      books.read(
        `SELECT "id", "collectionId", "libraryAssetId", "assetId", "sortKey" FROM collection_members ORDER BY "id"`,
      ),
    ),
    [
      { id: 1, collectionId: 1, libraryAssetId: 2, assetId: 'P2', sortKey: 1 },
      {
        id: 2,
        collectionId: 2,
        libraryAssetId: null,
        assetId: 'LEFT',
        sortKey: 2,
      },
      { id: 3, collectionId: 1, libraryAssetId: 2, assetId: 'P2', sortKey: 3 },
    ],
  );
});

test('Books loads every annotation when two rows hold one annotation UUID', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');

  const books = await loadedAfter(
    scratch.path,
    'annotations',
    `INSERT INTO ZAEANNOTATION (Z_PK, Z_ENT, Z_OPT, ZANNOTATIONUUID, ZANNOTATIONASSETID, ZANNOTATIONTYPE, ZANNOTATIONISUNDERLINE, ZANNOTATIONDELETED, ZANNOTATIONSELECTEDTEXT)
       VALUES (5, 1, 1, 'H-1', 'A1', 2, 0, 0, 'Grids, again')`,
    t.signal,
  );

  assert.deepEqual(
    rows(
      books.read(
        `SELECT "id", "uuid", "selectedText" FROM annotations WHERE "uuid" = 'H-1' ORDER BY "id"`,
      ),
    ),
    [
      { id: 1, uuid: 'H-1', selectedText: 'Grids and rhythm' },
      { id: 5, uuid: 'H-1', selectedText: 'Grids, again' },
    ],
  );
});

test('Books loads every purchase when two rows hold one store ID', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');

  const books = await loadedAfter(
    scratch.path,
    'purchases',
    `INSERT INTO ZBLJALISCOSERVERITEM (Z_PK, Z_ENT, Z_OPT, ZSTOREID, ZTITLE)
       VALUES (2, 4, 1, '1587320271', 'Bought, in another list')`,
    t.signal,
  );

  assert.deepEqual(
    rows(
      books.read(
        `SELECT "id", "storeId", "title" FROM purchases ORDER BY "id"`,
      ),
    ),
    [
      { id: 1, storeId: '1587320271', title: 'Bought' },
      { id: 2, storeId: '1587320271', title: 'Bought, in another list' },
    ],
  );
});

test('Books loads every theme when two rows hold one theme identifier', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');

  const books = await loadedAfter(
    scratch.path,
    'themes',
    `INSERT INTO ZBOOKTHEME (Z_PK, Z_ENT, Z_OPT, ZIDENTIFIER, ZLINEHEIGHT)
       VALUES (2, 1, 1, 'Quiet', 1.6)`,
    t.signal,
  );

  assert.deepEqual(
    rows(
      books.read(
        `SELECT "id", "identifier", "lineHeight" FROM themes ORDER BY "id"`,
      ),
    ),
    [
      { id: 1, identifier: 'Quiet', lineHeight: 1.4 },
      { id: 2, identifier: 'Quiet', lineHeight: 1.6 },
    ],
  );
});

// A business identifier is a column, not a key (ADR 0022 of elt), so a row
// that lacks one is a row like any other.
test('Books loads a library asset and its book file that have no asset identifier', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');

  const books = await loadedAfter(
    scratch.path,
    'library',
    `INSERT INTO ZBKLIBRARYASSET (Z_PK, Z_ENT, Z_OPT, ZASSETID, ZTITLE, ZCONTENTTYPE, ZPATH)
       SELECT 5, Z_ENT, Z_OPT, NULL, 'Design, unnamed', ZCONTENTTYPE, ZPATH FROM ZBKLIBRARYASSET WHERE Z_PK = 1`,
    t.signal,
  );

  assert.deepEqual(
    rows(
      books.read(
        `SELECT "id", "assetId", "title" FROM library_assets WHERE "id" = 5`,
      ),
    ),
    [{ id: 5, assetId: null, title: 'Design, unnamed' }],
  );
  assert.deepEqual(
    rows(
      books.read(
        `SELECT "libraryAssetId", "assetId", "attachmentRef" IS NOT NULL AS stored FROM book_files WHERE "libraryAssetId" = 5`,
      ),
    ),
    [{ libraryAssetId: 5, assetId: null, stored: 1 }],
  );
});

test('Books loads a collection that has no collection identifier', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');

  const books = await loadedAfter(
    scratch.path,
    'library',
    `INSERT INTO ZBKCOLLECTION (Z_PK, Z_ENT, Z_OPT, ZCOLLECTIONID, ZTITLE, ZDELETEDFLAG, ZHIDDEN, ZPLACEHOLDER)
       VALUES (3, 2, 1, NULL, 'Unnamed', 0, 0, 0)`,
    t.signal,
  );

  assert.deepEqual(
    rows(
      books.read(
        `SELECT "id", "identifier", "title" FROM collections WHERE "id" = 3`,
      ),
    ),
    [{ id: 3, identifier: null, title: 'Unnamed' }],
  );
});

test('Books loads a collection member that has no asset identifier', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');

  const books = await loadedAfter(
    scratch.path,
    'library',
    `INSERT INTO ZBKCOLLECTIONMEMBER (Z_PK, Z_ENT, Z_OPT, ZCOLLECTION, ZASSET, ZASSETID, ZSORTKEY)
       VALUES (3, 3, 1, 1, 2, NULL, 3)`,
    t.signal,
  );

  assert.deepEqual(
    rows(
      books.read(
        `SELECT "id", "collectionId", "libraryAssetId", "assetId" FROM collection_members WHERE "id" = 3`,
      ),
    ),
    [{ id: 3, collectionId: 1, libraryAssetId: 2, assetId: null }],
  );
});

test('Books loads an annotation that has no annotation UUID', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');

  const books = await loadedAfter(
    scratch.path,
    'annotations',
    `INSERT INTO ZAEANNOTATION (Z_PK, Z_ENT, Z_OPT, ZANNOTATIONUUID, ZANNOTATIONASSETID, ZANNOTATIONTYPE, ZANNOTATIONISUNDERLINE, ZANNOTATIONDELETED, ZANNOTATIONSELECTEDTEXT)
       VALUES (5, 1, 1, NULL, 'A1', 2, 0, 0, 'Grids, unnamed')`,
    t.signal,
  );

  assert.deepEqual(
    rows(
      books.read(
        `SELECT "id", "uuid", "selectedText" FROM annotations WHERE "id" = 5`,
      ),
    ),
    [{ id: 5, uuid: null, selectedText: 'Grids, unnamed' }],
  );
});

test('Books loads a purchase that has no store ID', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');

  const books = await loadedAfter(
    scratch.path,
    'purchases',
    `INSERT INTO ZBLJALISCOSERVERITEM (Z_PK, Z_ENT, Z_OPT, ZSTOREID, ZTITLE)
       VALUES (2, 4, 1, NULL, 'Bought, unnamed')`,
    t.signal,
  );

  assert.deepEqual(
    rows(
      books.read(
        `SELECT "id", "storeId", "title" FROM purchases WHERE "id" = 2`,
      ),
    ),
    [{ id: 2, storeId: null, title: 'Bought, unnamed' }],
  );
});

test('Books loads a theme that has no theme identifier', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');

  const books = await loadedAfter(
    scratch.path,
    'themes',
    `INSERT INTO ZBOOKTHEME (Z_PK, Z_ENT, Z_OPT, ZIDENTIFIER, ZLINEHEIGHT)
       VALUES (2, 1, 1, NULL, 1.6)`,
    t.signal,
  );

  assert.deepEqual(
    rows(
      books.read(
        `SELECT "id", "identifier", "lineHeight" FROM themes WHERE "id" = 2`,
      ),
    ),
    [{ id: 2, identifier: null, lineHeight: 1.6 }],
  );
});

test('a malformed or missing Books store, column or value fails only the streams that read it', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');
  // The failures one load has after running sql on one store of a fresh
  // fixture.
  const afterSql = (
    name: string,
    store: keyof BooksFixture['files'],
    sql: string,
  ) =>
    failedAfter(
      join(scratch.path, name),
      async ({ files }) => {
        using database = open(files[store]);
        database.exec(sql);
      },
      t.signal,
    );
  const withoutKey = (
    name: string,
    store: keyof BooksFixture['files'],
    table: string,
  ) =>
    failedAfter(
      join(scratch.path, name),
      async ({ files }) => withoutPrimaryKey(files[store], table),
      t.signal,
    );
  const library = [
    'bookFiles',
    'collectionMembers',
    'collections',
    'libraryAssets',
  ];
  const reading = ['readingDays', 'readingMonths', 'streakRecords'];

  const viewMode = await afterSql(
    'view-mode',
    'library',
    'ALTER TABLE ZBKCOLLECTION DROP COLUMN ZVIEWMODE',
  );
  const note = await afterSql(
    'note',
    'annotations',
    'ALTER TABLE ZAEANNOTATION DROP COLUMN ZANNOTATIONNOTE',
  );
  const justify = await afterSql(
    'justify',
    'themes',
    'ALTER TABLE ZBOOKTHEME DROP COLUMN ZJUSTIFY',
  );
  const genre = await afterSql(
    'genre',
    'purchases',
    'ALTER TABLE ZBLJALISCOSERVERITEM DROP COLUMN ZGENRE',
  );
  const unkeyedMembers = await withoutKey(
    'members',
    'library',
    'ZBKCOLLECTIONMEMBER',
  );
  const unidentified = {
    annotations: await withoutKey(
      'annotations',
      'annotations',
      'ZAEANNOTATION',
    ),
    purchases: await withoutKey(
      'purchases',
      'purchases',
      'ZBLJALISCOSERVERITEM',
    ),
    themes: await withoutKey('themes', 'themes', 'ZBOOKTHEME'),
  };
  const unkeyed = {
    assetDetails: await withoutKey('details', 'assetData', 'ZBCASSETDETAIL'),
    reviews: await withoutKey('reviews', 'assetData', 'ZBCASSETREVIEW'),
  };
  const blobId = await afterSql(
    'blob-id',
    'assetData',
    "UPDATE ZBCASSETDETAIL SET ZASSETID = x'454c5345' WHERE ZASSETID = 'ELSEWHERE'",
  );
  const noGroup = await failedAfter(
    join(scratch.path, 'no-group'),
    async ({ groupContainer }) => {
      await rm(groupContainer, { recursive: true });
    },
    t.signal,
  );
  const emptyHistory = await afterSql(
    'empty-history',
    'readingHistory',
    "UPDATE ZCRDTMODELSYNCENTITY SET ZPROTODATA = x''",
  );
  const badMonth = await failedAfter(
    join(scratch.path, 'bad-month'),
    async ({ files }) => {
      using database = open(files.readingHistory);
      database
        .prepare('UPDATE ZCRDTMODELSYNCENTITY SET ZPROTODATA = ?')
        .run(
          readingHistoryDocument(
            [{ key: 202613, lastDayStreakOrdinal: -1, days: [] }],
            [],
          ),
        );
    },
    t.signal,
  );

  // A store missing a column a stream reads fails every stream of that store.
  assert.deepEqual(Object.keys(viewMode).sort(), library);
  assert.deepEqual(
    unlike(
      viewMode,
      /^MissingColumnsError: /,
      /BKLibrary-1-091020131601\.sqlite" /,
      /lacks the columns ZBKCOLLECTION\.ZVIEWMODE/,
    ),
    [],
  );
  assert.deepEqual(Object.keys(note), ['annotations']);
  assert.match(note.annotations ?? '', /^MissingColumnsError: /);
  assert.match(
    note.annotations ?? '',
    /AEAnnotation_v10312011_1727_local\.sqlite" /,
  );
  assert.match(
    note.annotations ?? '',
    /lacks the columns ZAEANNOTATION\.ZANNOTATIONNOTE/,
  );
  assert.deepEqual(Object.keys(justify), ['themes']);
  assert.match(justify.themes ?? '', /^MissingColumnsError: /);
  assert.match(justify.themes ?? '', /BookTheme\.sqlite" /);
  assert.match(justify.themes ?? '', /lacks the columns ZBOOKTHEME\.ZJUSTIFY/);
  assert.deepEqual(Object.keys(genre), ['purchases']);
  assert.match(genre.purchases ?? '', /^MissingColumnsError: /);
  assert.match(
    genre.purchases ?? '',
    /BKJaliscoServerSource-v09182016\.sqlite" /,
  );
  assert.match(
    genre.purchases ?? '',
    /lacks the columns ZBLJALISCOSERVERITEM\.ZGENRE/,
  );
  // Z_PK is the key of these streams, so a table without it is a layout the
  // source does not know, and every stream of its store fails.
  assert.deepEqual(Object.keys(unkeyedMembers).sort(), library);
  assert.deepEqual(
    unlike(unkeyedMembers, /lacks the columns ZBKCOLLECTIONMEMBER\.Z_PK/),
    [],
  );
  const onlyItself = (cases: Readonly<Record<string, object>>) =>
    Object.keys(cases).map((stream) => [stream]);
  assert.deepEqual(
    Object.values(unidentified).map((failed) => Object.keys(failed)),
    onlyItself(unidentified),
  );
  assert.deepEqual(
    Object.values(unidentified).flatMap((failed) =>
      unlike(failed, /^MissingColumnsError: .*\.Z_PK/),
    ),
    [],
  );
  // Where Z_PK only orders rows, a table without it fails only its own
  // stream, when its query runs, and the store's other streams load.
  assert.deepEqual(
    Object.values(unkeyed).map((failed) => Object.keys(failed)),
    onlyItself(unkeyed),
  );
  assert.deepEqual(
    Object.values(unkeyed).flatMap((failed) =>
      unlike(failed, /no such column: Z_PK/),
    ),
    [],
  );
  assert.deepEqual(Object.keys(blobId), ['assetDetails']);
  assert.match(blobId.assetDetails ?? '', /invalid assetDetails\.assetId/);
  // Without the group container, everything bookdatastored keeps fails, and
  // each failure names its own file and what creates it, never the grant.
  assert.deepEqual(Object.keys(noGroup).sort(), [
    'assetDetails',
    'purchases',
    'readingDays',
    'readingGoal',
    'readingMonths',
    'reviews',
    'streakRecords',
  ]);
  assert.deepEqual(
    unlike(
      noGroup,
      /^StoreUnavailableError: /,
      /is not there\. Open Books once so it creates its stores\.$/,
    ),
    [],
  );
  assert.deepEqual(
    Object.values(noGroup).filter((error) =>
      error.includes('Full Disk Access'),
    ),
    [],
  );
  assert.match(noGroup.assetDetails ?? '', /BCAssetData is not there/);
  assert.match(noGroup.reviews ?? '', /BCAssetData is not there/);
  assert.deepEqual(
    reading.filter((stream) =>
      noGroup[stream]?.includes(
        'CRDTModelSync-ReadingHistoryModel is not there',
      ),
    ),
    reading,
  );
  assert.match(
    noGroup.purchases ?? '',
    /BKJaliscoServerSource-v09182016\.sqlite is not there/,
  );
  assert.match(
    noGroup.readingGoal ?? '',
    /group\.com\.apple\.iBooks\.plist is not there/,
  );
  assert.deepEqual(Object.keys(emptyHistory).sort(), reading);
  assert.deepEqual(
    unlike(
      emptyHistory,
      /^BooksSchemaError: /,
      /CRDTModelSync-ReadingHistoryModel /,
      /missing reading history signature/,
    ),
    [],
  );
  assert.deepEqual(Object.keys(badMonth).sort(), reading);
  assert.deepEqual(
    unlike(
      badMonth,
      /^BooksSchemaError: /,
      /CRDTModelSync-ReadingHistoryModel /,
      /missing reading history month key 202613/,
    ),
    [],
  );
});

test(
  'Books names the preference file it cannot read, and only readingGoal fails',
  {
    // chmod denies nothing on Windows, and nothing to root.
    skip: process.platform === 'win32' || process.getuid?.() === 0,
  },
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('books-');
    await using denial = new AsyncDisposableStack();
    // The app's preferences as an XML property list, which Books never writes.
    const xmlPreferences = (path: string) =>
      writeFile(
        path,
        `<?xml version="1.0" encoding="UTF-8"?><plist version="1.0">${xml({
          'ReadingGoals.StreakDay': { goal: 1800 },
          'ReadingHistory.CurrentStreak': 0,
        })}</plist>`,
      );

    // chmod stands in for macOS withholding Full Disk Access: the file is
    // there and the process may not read it.
    const sharedDenied = await failedAfter(
      join(scratch.path, 'shared-denied'),
      async ({ files }) => {
        await chmod(files.sharedPreferences, 0o000);
        denial.defer(() => chmod(files.sharedPreferences, 0o644));
      },
      t.signal,
    );
    const appXml = await failedAfter(
      join(scratch.path, 'app-xml'),
      async ({ files }) => {
        await xmlPreferences(files.appPreferences);
      },
      t.signal,
    );
    const both = await failedAfter(
      join(scratch.path, 'both'),
      async ({ files }) => {
        await xmlPreferences(files.appPreferences);
        await rm(files.sharedPreferences);
      },
      t.signal,
    );

    assert.deepEqual(Object.keys(sharedDenied), ['readingGoal']);
    assert.match(sharedDenied.readingGoal ?? '', /^StoreUnavailableError: /);
    assert.match(
      sharedDenied.readingGoal ?? '',
      /group\.com\.apple\.iBooks\.plist cannot be read\..*Full Disk Access/,
    );
    // The app's file is read first, so its layout fails the read even when the
    // shared file is gone.
    assert.deepEqual(
      [appXml, both].map((failed) => Object.keys(failed)),
      [['readingGoal'], ['readingGoal']],
    );
    assert.deepEqual(
      [appXml, both].flatMap((failed) =>
        unlike(
          failed,
          /^BooksSchemaError: /,
          /com\.apple\.iBooksX\.plist /,
          /binary property list/,
        ),
      ),
      [],
    );
  },
);

test('a Books watch with a missing database loads the other streams, and the read of the missing store says why, as the user’s to fix', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');
  const location = await booksFixture(scratch.path);
  await rm(location.files.themes);
  const source = new AppleBooksSource(location);
  const controller = new AbortController();
  const passes: CopyOutcome<SQLiteTable>[][] = [];

  for await (const event of watchBooks(
    source,
    [source.libraryAssets, source.themes],
    join(scratch.path, 'import'),
    AbortSignal.any([controller.signal, t.signal]),
  )) {
    if (event.kind !== 'pass') continue;
    const { outcomes } = event;
    passes.push([...outcomes]);
    controller.abort();
  }

  const failures = (name: string) =>
    passes[0]?.find(({ copy }) => copy.from.name === name)?.failures ?? [];
  assert.deepEqual(failures('libraryAssets'), []);
  const [failure] = failures('themes');
  assert.ok(failure?.error instanceof StoreUnavailableError);
  assert.match(
    failure.error.message,
    /BookTheme\.sqlite is not there\. Open Books once so it creates its stores\.$/,
  );
  assert.doesNotMatch(failure.error.message, /Full Disk Access/);
  assert.equal(failure.failureType, 'config');
});

test('a Books watch loads the streams of each store and preference file that changes', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');
  const location = await booksFixture(scratch.path);
  const source = new AppleBooksSource(location);
  const streams = [
    source.libraryAssets,
    source.collections,
    source.collectionMembers,
    source.bookFiles,
    source.readingMonths,
    source.readingDays,
    source.streakRecords,
    source.purchases,
    source.themes,
    source.readingGoal,
  ];
  // Books and bookdatastored hold their connections, and so their WALs, open.
  using library = open(location.files.library);
  using history = open(location.files.readingHistory);
  using purchases = open(location.files.purchases);
  using themes = open(location.files.themes);
  const controller = new AbortController();
  const woken: string[][] = [];

  for await (const event of watchBooks(
    source,
    streams,
    join(scratch.path, 'import'),
    // A pass that never comes ends the watch, so the assertion fails.
    AbortSignal.any([controller.signal, t.signal]),
  )) {
    if (event.kind !== 'pass') continue;
    const { outcomes } = event;
    woken.push(outcomes.map(({ copy }) => copy.from.name));
    if (woken.length === 1)
      await writePlist(location.files.sharedPreferences, {
        BKReadingGoalsUserDefaultsKey: false,
        streakDatUserDefaultsKey: {
          date: new Date('2026-09-20T08:00:00.000Z'),
          goal: 2400,
        },
      });
    else if (woken.length === 2) await rm(location.files.appPreferences);
    else if (woken.length === 3)
      await writePlist(location.files.appPreferences, {
        'ReadingGoals.StreakDay': { goal: 1800 },
        'ReadingHistory.CurrentStreak': 2,
      });
    else if (woken.length === 4)
      history
        .prepare('UPDATE ZCRDTMODELSYNCENTITY SET ZPROTODATA = ?')
        .run(readingHistoryDocument(defaultHistory.months.slice(0, 1), []));
    else if (woken.length === 5)
      library.exec(
        "UPDATE ZBKLIBRARYASSET SET ZTITLE = 'Watched' WHERE ZASSETID = 'A1'",
      );
    else if (woken.length === 6)
      purchases.exec("UPDATE ZBLJALISCOSERVERITEM SET ZTITLE = 'Watched'");
    else if (woken.length === 7)
      themes.exec('UPDATE ZBOOKTHEME SET ZLINEHEIGHT = 1.6');
    else controller.abort();
  }

  assert.deepEqual(woken, [
    streams.map((stream) => stream.name),
    // The shared preference file is rewritten, then the app's goes and
    // comes back.
    ['readingGoal'],
    ['readingGoal'],
    ['readingGoal'],
    ['readingMonths', 'readingDays', 'streakRecords'],
    ['libraryAssets', 'collections', 'collectionMembers', 'bookFiles'],
    ['purchases'],
    ['themes'],
  ]);
});

test('Books reads no reading history when Books holds no live document, and loads the reading streams empty', async () => {
  await using scratch = await new TemporaryFiles().directory('books-');
  const location = await booksFixture(scratch.path);
  const source = new AppleBooksSource(location);
  // Each reading stream's records, read on its own.
  const readHistory = async () =>
    Object.fromEntries(
      await Promise.all(
        [source.readingMonths, source.readingDays, source.streakRecords].map(
          async (stream): Promise<[string, Record<string, unknown>[]]> => [
            stream.name,
            await readStream(source, stream),
          ],
        ),
      ),
    );
  // bookdatastored holds its connection open.
  using history = open(location.files.readingHistory);

  const live = await readHistory();
  history.exec('UPDATE ZCRDTMODELSYNCENTITY SET ZDELETEDFLAG = 1');
  const deleted = await readHistory();
  history.exec(
    'UPDATE ZCRDTMODELSYNCENTITY SET ZDELETEDFLAG = 0, ZPROTODATA = NULL',
  );
  const noData = await readHistory();
  history.exec('DELETE FROM ZCRDTMODELSYNCENTITY');
  const noRow = await readHistory();

  const empty = { readingMonths: [], readingDays: [], streakRecords: [] };
  // The same document reads while it is live.
  assert.deepEqual(
    Object.values(live).map((records) => records.length),
    [2, 2, 2],
  );
  assert.deepEqual(deleted, empty);
  assert.deepEqual(noData, empty);
  assert.deepEqual(noRow, empty);
});

// Loads the fixture once, then again after change; what the second load
// failed and the reading history rows it left exported.
async function reloadedHistory(
  root: string,
  change: (readingHistory: DatabaseSync) => void,
  signal: AbortSignal,
) {
  const location = await booksFixture(root);
  const books = await appleImport(
    new AppleBooksSource(location),
    join(root, 'import'),
    signal,
  );
  const exported = () =>
    ['reading_months', 'reading_days', 'streak_records'].map(
      (view) => books.read(`SELECT count(*) AS n FROM ${view}`)[0]?.n,
    );
  await books.load();
  const before = exported();
  {
    using history = open(location.files.readingHistory);
    change(history);
  }
  const failure = await books.load().then(
    () => null,
    (error: unknown) => error,
  );
  assert.ok(failure instanceof PipelineError);
  const failed = Object.fromEntries(
    failure.results
      .filter(({ failures }) => failures.length > 0)
      .map(({ copy, failures }) => [
        copy.from.name,
        String(failures[0]?.error),
      ]),
  );
  return { before, after: exported(), failed, location };
}

test('Books refuses reading history it holds twice, and keeps the history it exported', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');

  const { before, after, failed, location } = await reloadedHistory(
    scratch.path,
    (history) =>
      history.exec(
        "INSERT INTO ZCRDTMODELSYNCENTITY (Z_ENT, Z_OPT, ZTYPE, ZDELETEDFLAG, ZPROTODATA) SELECT Z_ENT, Z_OPT, ZTYPE, 0, ZPROTODATA FROM ZCRDTMODELSYNCENTITY WHERE ZTYPE = 'ReadingHistoryModel'",
      ),
    t.signal,
  );

  assert.deepEqual(Object.keys(failed).sort(), [
    'readingDays',
    'readingMonths',
    'streakRecords',
  ]);
  assert.deepEqual(
    unlike(
      failed,
      /^BooksSchemaError: /,
      new RegExp(RegExp.escape(location.files.readingHistory)),
      /a single live reading history document \(2 found\)/,
    ),
    [],
  );
  assert.deepEqual(before, [2, 2, 2]);
  assert.deepEqual(after, before);
});

test('Books refuses a reading history document that is not bytes, and keeps the history it exported', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');

  const { before, after, failed, location } = await reloadedHistory(
    scratch.path,
    (history) =>
      history.exec(
        "UPDATE ZCRDTMODELSYNCENTITY SET ZPROTODATA = 'not a document' WHERE ZTYPE = 'ReadingHistoryModel'",
      ),
    t.signal,
  );

  assert.deepEqual(Object.keys(failed).sort(), [
    'readingDays',
    'readingMonths',
    'streakRecords',
  ]);
  assert.deepEqual(
    unlike(
      failed,
      /^BooksSchemaError: /,
      new RegExp(RegExp.escape(location.files.readingHistory)),
      /reading history document bytes/,
    ),
    [],
  );
  assert.deepEqual(before, [2, 2, 2]);
  assert.deepEqual(after, before);
});

// Each stream's primary keys, joined by |, in the order Books yields them for
// booksFixture with the rows the order test adds: Z_PK order, which differs
// from key order where the key is not the Z_PK, and reading history in its
// document's order.
const PRIMARY_KEY_ORDER: Readonly<Record<string, readonly string[]>> = {
  libraryAssets: ['1', '2', '3', '4'],
  collections: ['1', '2'],
  collectionMembers: ['1', '2', '3'],
  bookFiles: ['1', '2', '3', '4'],
  annotations: ['1', '2', '3', '4'],
  assetDetails: ['A1', 'ELSEWHERE', '0-ELSEWHERE'],
  reviews: ['REVIEW-9', 'REVIEW-1'],
  readingMonths: ['2026-09', '2022-08'],
  readingDays: ['2026-09-14', '2026-09-08'],
  streakRecords: ['7', '1'],
  readingGoal: ['current'],
  purchases: ['1', '2'],
  themes: ['1', '2'],
};

test('Books writes every stream with its fields in schema order and its rows in store order', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');
  const location = await booksFixture(scratch.path);
  {
    using library = open(location.files.library);
    library.exec(
      "INSERT INTO ZBKCOLLECTIONMEMBER (Z_PK, Z_ENT, Z_OPT, ZCOLLECTION, ZASSET, ZASSETID, ZSORTKEY) VALUES (3, 3, 1, 1, 1, 'A1', 2)",
    );
  }
  {
    using assetData = open(location.files.assetData);
    assetData.exec(`
      INSERT INTO ZBCASSETDETAIL (Z_PK, Z_ENT, Z_OPT, ZASSETID, ZDELETEDFLAG) VALUES (3, 2, 1, '0-ELSEWHERE', 0);
      INSERT INTO ZBCASSETREVIEW (Z_PK, Z_ENT, Z_OPT, ZASSETREVIEWID, ZDELETEDFLAG) VALUES (2, 3, 1, 'REVIEW-1', 0)`);
  }
  {
    using purchases = open(location.files.purchases);
    purchases.exec(
      "INSERT INTO ZBLJALISCOSERVERITEM (Z_PK, Z_ENT, Z_OPT, ZSTOREID, ZTITLE) VALUES (2, 4, 1, '1000000001', 'Bought earlier')",
    );
  }
  {
    using themes = open(location.files.themes);
    themes.exec(
      "INSERT INTO ZBOOKTHEME (Z_PK, Z_ENT, Z_OPT, ZIDENTIFIER) VALUES (2, 1, 1, 'Calm')",
    );
  }
  {
    // A document whose months, days and streaks are not in key order.
    using history = open(location.files.readingHistory);
    history
      .prepare('UPDATE ZCRDTMODELSYNCENTITY SET ZPROTODATA = ?')
      .run(
        readingHistoryDocument(
          defaultHistory.months
            .map((month) => ({ ...month, days: month.days.toReversed() }))
            .toReversed(),
          defaultHistory.streaks.toReversed(),
        ),
      );
  }
  const source = new AppleBooksSource(location);
  const { streams } = await source.discover({ signal: t.signal });

  const read = await Promise.all(
    streams.map(async (stream) => ({
      stream,
      records: await readStream(source, stream),
    })),
  );

  assert.deepEqual(
    read.map(({ stream, records }) => [
      stream.name,
      records.map((record) => Object.keys(record)),
    ]),
    read.map(({ stream, records }) => [
      stream.name,
      records.map(() => Object.keys(stream.jsonSchema.properties ?? {})),
    ]),
  );
  assert.deepEqual(
    Object.fromEntries(
      read.map(({ stream, records }) => [
        stream.name,
        records.map((record) =>
          stream.primaryKey.map((key) => record[key]).join('|'),
        ),
      ]),
    ),
    PRIMARY_KEY_ORDER,
  );
});

test('Books keeps each stored value as Books means it', async () => {
  await using scratch = await new TemporaryFiles().directory('books-');
  const location = await booksFixture(scratch.path);
  const lastRead = at('2026-09-14T11:38:00.000Z');
  {
    using library = open(location.files.library);
    // A supplement of P2 with empty text, an unverified content type, a
    // fractional rating, archived names, every flag value, and times at the
    // edges of what Core Data means by none.
    library
      .prepare(
        "INSERT INTO ZBKLIBRARYASSET (Z_PK, Z_ENT, Z_OPT, ZASSETID, ZTITLE, ZSTOREID, ZCONTENTTYPE, ZRATING, ZAUTHORNAMES, ZGENRES, ZISFINISHED, ZISSAMPLE, ZISHIDDEN, ZNOTFINISHED, ZISEXPLICIT, ZISLOCKED, ZISNEW, ZSUPPLEMENTALCONTENTPARENT, ZDATEFINISHED, ZLASTOPENDATE, ZLASTENGAGEDDATE, ZCREATIONDATE, ZMODIFICATIONDATE, ZPURCHASEDATE) VALUES (5, 5, 1, 'T5', '', '', 2, 2.5, x'0102', x'', NULL, 2, 1, NULL, 0, 1, 2, 2, ?, ?, ?, ?, ?, ?)",
      )
      .run(
        distantPast,
        distantPast + 1,
        distantFuture,
        distantFuture - 1,
        // Each rounds differently when the parts are rounded or truncated
        // apart from the sum.
        lastRead + 0.0005,
        lastRead + 0.0055,
      );
    library.exec(
      "INSERT INTO ZBKCOLLECTION (Z_PK, Z_ENT, Z_OPT, ZCOLLECTIONID, ZTITLE, ZDELETEDFLAG, ZHIDDEN, ZPLACEHOLDER) VALUES (3, 2, 1, 'DELETED-C', '', 1, NULL, 2)",
    );
  }
  {
    using themes = open(location.files.themes);
    themes.exec(
      "INSERT INTO ZBOOKTHEME (Z_PK, Z_ENT, Z_OPT, ZIDENTIFIER, ZHASCUSTOMLAYOUT, ZISFONTBOLDED, ZJUSTIFY, ZMULTIPLECOLUMNMODE, ZLETTERSPACING, ZLINEHEIGHT, ZMARGINADJUSTMENT, ZWORDSPACING) VALUES (2, 1, 1, 'Calm', 1, 0, 2, 1, 0.05, 2, -1, 0)",
    );
  }
  const source = new AppleBooksSource(location);

  const assets = await readStream(source, source.libraryAssets);
  const collections = await readStream(source, source.collections);
  const reviews = await readStream(source, source.reviews);
  const annotations = await readStream(source, source.annotations);
  const themes = await readStream(source, source.themes);

  assert.deepEqual(
    fieldsOf(assets, 'assetId', 'T5', [
      'title',
      'storeId',
      'contentType',
      'contentTypeCode',
      'rating',
      'authorNames',
      'genres',
      'narratorNames',
      'isFinished',
      'isSample',
      'isHidden',
      'notFinished',
      'isExplicit',
      'isLocked',
      'isNew',
      'supplementalContentParentId',
      'seriesContainerId',
      'finishedAt',
      'lastOpenedAt',
      'lastEngagedAt',
      'createdAt',
      'modifiedAt',
      'purchasedAt',
    ]),
    {
      title: null,
      storeId: null,
      contentType: null,
      contentTypeCode: 2,
      rating: null,
      authorNames: 'AQI=',
      genres: null,
      narratorNames: null,
      // Flags: NULL and 2 are false; Core Data booleans that may be unset
      // keep NULL.
      isFinished: false,
      isSample: false,
      isHidden: true,
      notFinished: null,
      isExplicit: false,
      isLocked: true,
      isNew: false,
      supplementalContentParentId: 2,
      seriesContainerId: null,
      // distantPast and distantFuture mean none; a second inside is a time.
      finishedAt: null,
      lastOpenedAt: '0000-12-30T00:00:01.000Z',
      lastEngagedAt: null,
      createdAt: '4000-12-31T23:59:59.000Z',
      modifiedAt: '2026-09-14T11:38:00.001Z',
      purchasedAt: '2026-09-14T11:38:00.005Z',
    },
  );
  assert.deepEqual(
    fieldsOf(assets, 'assetId', 'G3', [
      'isFinished',
      'seriesContainerId',
      'supplementalContentParentId',
    ]),
    {
      isFinished: false,
      seriesContainerId: 1,
      supplementalContentParentId: null,
    },
  );
  assert.deepEqual(
    fieldsOf(collections, 'identifier', 'DELETED-C', [
      'title',
      'deleted',
      'hidden',
      'placeholder',
    ]),
    { title: null, deleted: true, hidden: false, placeholder: false },
  );
  assert.deepEqual(reviews, [
    {
      id: 'REVIEW-9',
      deleted: false,
      starRating: 4,
      title: 'Worth it',
      body: 'Clear and practical.',
      userId: '1234567',
      modifiedAt: '2025-01-02T03:04:05.000Z',
    },
  ]);
  assert.deepEqual(
    ['D-4', 'H-1', 'R-3'].map((id) =>
      fieldsOf(annotations, 'uuid', id, ['assetId', 'kind', 'kindCode']),
    ),
    [
      // A deletion marker's empty book is none, and its kind has no name.
      { assetId: null, kind: null, kindCode: 0 },
      { assetId: 'A1', kind: 'highlight', kindCode: 2 },
      { assetId: 'A1', kind: 'readingPosition', kindCode: 3 },
    ],
  );
  assert.deepEqual(themes, [
    {
      id: 1,
      identifier: 'Quiet',
      hasCustomLayout: null,
      boldText: true,
      justify: false,
      multipleColumns: null,
      letterSpacing: null,
      lineHeight: 1.4,
      marginAdjustment: null,
      wordSpacing: null,
    },
    {
      id: 2,
      identifier: 'Calm',
      hasCustomLayout: true,
      boldText: false,
      justify: false,
      multipleColumns: true,
      letterSpacing: 0.05,
      lineHeight: 2,
      marginAdjustment: -1,
      wordSpacing: 0,
    },
  ]);
});

test('Books takes the reading goal from whichever preference file holds it', async () => {
  await using scratch = await new TemporaryFiles().directory('books-');
  const location = await booksFixture(scratch.path);
  const source = new AppleBooksSource(location);
  const sharedDate = new Date('2022-03-05T08:02:05.000Z');
  const appDate = new Date('2024-06-01T09:00:00.000Z');
  // The goal one read yields after Books writes both preference files.
  const goalWith = async (app: unknown, shared: unknown) => {
    await writePlist(location.files.appPreferences, app);
    await writePlist(location.files.sharedPreferences, shared);
    return readStream(source, source.readingGoal);
  };

  const both = await goalWith(
    {
      'ReadingGoals.StreakDay': { goal: 900, date: appDate },
      'ReadingHistory.CurrentStreak': 3,
    },
    {
      BKReadingGoalsUserDefaultsKey: true,
      streakDatUserDefaultsKey: { goal: 1800, date: sharedDate },
    },
  );
  const sharedOnly = await goalWith(
    { 'ReadingGoals.StreakDay': { date: appDate } },
    {
      BKReadingGoalsUserDefaultsKey: 1,
      streakDatUserDefaultsKey: {
        goal: 1800,
        date: fromAppleSeconds(distantPast),
      },
    },
  );
  const zero = await goalWith(
    { 'ReadingGoals.StreakDay': { goal: 0, date: appDate } },
    {
      streakDatUserDefaultsKey: {
        goal: 1800,
        date: fromAppleSeconds(distantFuture),
      },
    },
  );
  const appArray = await goalWith(
    [{ 'ReadingGoals.StreakDay': { goal: 900, date: appDate } }],
    {
      BKReadingGoalsUserDefaultsKey: false,
      streakDatUserDefaultsKey: { goal: 1800, date: sharedDate },
    },
  );

  // The app's goal and streak win; the shared file's date does.
  assert.deepEqual(both, [
    {
      id: 'current',
      enabled: true,
      dailyGoalSeconds: 900,
      goalSetAt: '2022-03-05T08:02:05.000Z',
      currentStreakDays: 3,
    },
  ]);
  // Without an app goal the shared one counts, and a shared date at
  // distantPast falls back to the app's; enabled is a boolean or nothing.
  assert.deepEqual(sharedOnly, [
    {
      id: 'current',
      enabled: null,
      dailyGoalSeconds: 1800,
      goalSetAt: '2024-06-01T09:00:00.000Z',
      currentStreakDays: null,
    },
  ]);
  // A goal of 0 is a goal; a shared date in year 4001 is none.
  assert.deepEqual(zero, [
    {
      id: 'current',
      enabled: null,
      dailyGoalSeconds: 0,
      goalSetAt: '2024-06-01T09:00:00.000Z',
      currentStreakDays: null,
    },
  ]);
  // An app file whose root is not a dictionary holds no values.
  assert.deepEqual(appArray, [
    {
      id: 'current',
      enabled: false,
      dailyGoalSeconds: 1800,
      goalSetAt: '2022-03-05T08:02:05.000Z',
      currentStreakDays: null,
    },
  ]);
});

test('Books classifies each book file by what is on disk', async (t) => {
  await using scratch = await new TemporaryFiles().directory('books-');
  // A book Books added from a file at path.
  const addBook = (
    location: BooksFixture,
    key: number,
    assetId: string,
    path: string,
  ) => {
    using library = open(location.files.library);
    library
      .prepare(
        "INSERT INTO ZBKLIBRARYASSET (Z_PK, Z_ENT, Z_OPT, ZASSETID, ZTITLE, ZCONTENTTYPE, ZPATH, ZISFINISHED, ZISHIDDEN, ZISSAMPLE, ZDATASOURCEIDENTIFIER) VALUES (?, 5, 1, ?, ?, 1, ?, 0, 0, 0, 'com.apple.ibooks.datasource.ubiquity')",
      )
      .run(key, assetId, assetId, path);
  };
  const addEmptyPackage = async (location: BooksFixture) => {
    const folder = join(location.documents, 'Empty.epub');
    await mkdir(folder);
    addBook(location, 5, 'E5', folder);
  };
  const location = await booksFixture(join(scratch.path, 'books'));
  addBook(location, 5, 'X5', join(location.documents, 'X.PDF'));
  addBook(location, 6, 'Y6', join(location.documents, 'Y.EPUB'));
  const folder = join(location.documents, 'Folder');
  await mkdir(folder);
  await writeFile(join(folder, 'notes.txt'), 'not a book');
  addBook(location, 7, 'F7', folder);
  // Modification times with a fraction of a millisecond, as APFS keeps them.
  const epub = join(location.documents, 'Design.epub');
  for (const file of [
    'mimetype',
    'META-INF/container.xml',
    'OEBPS/content.opf',
  ])
    await utimes(join(epub, file), 1_788_000_000, 1_788_000_000);
  await utimes(
    join(epub, 'OEBPS/chapter.xhtml'),
    1_789_000_100.456_789,
    1_789_000_100.456_789,
  );
  await utimes(
    join(location.documents, 'Notes.pdf'),
    1_789_000_000.123_789,
    1_789_000_000.123_789,
  );
  await utimes(
    join(location.documents, 'Packed.epub'),
    1_788_500_000,
    1_788_500_000,
  );
  const books = await appleImport(
    new AppleBooksSource(location),
    join(scratch.path, 'import'),
    t.signal,
  );
  const emptyLocation = await booksFixture(join(scratch.path, 'empty-listed'));
  await addEmptyPackage(emptyLocation);
  const emptySource = new AppleBooksSource(emptyLocation);
  const locked: string[] = [];

  await books.load();
  const listed = await readStream(emptySource, emptySource.bookFiles);
  const empty = await failedAfter(
    join(scratch.path, 'empty'),
    addEmptyPackage,
    t.signal,
  );

  assert.deepEqual(
    rows(
      books.read(
        `SELECT "assetId", format, "availableLocally" AS local, "fileCount" AS count, "sizeBytes" AS size, "modifiedAt", "attachmentRef" IS NOT NULL AS stored FROM book_files ORDER BY "assetId"`,
      ),
    ),
    [
      // The latest file of the package, its fraction of a millisecond cut.
      {
        assetId: 'A1',
        format: 'epub-package',
        local: 1,
        count: 4,
        size: 280,
        modifiedAt: '2026-09-10T00:28:20.456Z',
        stored: 1,
      },
      // A directory that is no EPUB package is never exported.
      {
        assetId: 'F7',
        format: 'epub-package',
        local: 0,
        count: null,
        size: null,
        modifiedAt: null,
        stored: 0,
      },
      {
        assetId: 'G3',
        format: 'epub-package',
        local: 0,
        count: null,
        size: null,
        modifiedAt: null,
        stored: 0,
      },
      {
        assetId: 'P2',
        format: 'file',
        local: 1,
        count: 1,
        size: 18,
        modifiedAt: '2026-09-10T00:26:40.123Z',
        stored: 1,
      },
      // A missing path's format comes from its extension, in any case.
      {
        assetId: 'X5',
        format: 'file',
        local: 0,
        count: null,
        size: null,
        modifiedAt: null,
        stored: 0,
      },
      {
        assetId: 'Y6',
        format: 'epub-package',
        local: 0,
        count: null,
        size: null,
        modifiedAt: null,
        stored: 0,
      },
      {
        assetId: 'Z4',
        format: 'file',
        local: 1,
        count: 1,
        size: 22,
        modifiedAt: '2026-09-04T05:33:20.000Z',
        stored: 1,
      },
    ],
  );
  // An empty package is on this Mac, but writing it as an .epub fails, and
  // fails only bookFiles.
  assert.deepEqual(
    fieldsOf(listed, 'assetId', 'E5', [
      'format',
      'availableLocally',
      'fileCount',
      'sizeBytes',
      'modifiedAt',
    ]),
    {
      format: 'epub-package',
      availableLocally: true,
      fileCount: 0,
      sizeBytes: 0,
      modifiedAt: null,
    },
  );
  assert.deepEqual(Object.keys(empty), ['bookFiles']);
  assert.match(empty.bookFiles ?? '', /no mimetype/);
  try {
    const unlistable = await failedAfter(
      join(scratch.path, 'unlistable'),
      async (fixture) => {
        const denied = join(fixture.documents, 'Locked.epub');
        await mkdir(denied);
        await writeFile(join(denied, 'mimetype'), 'application/epub+zip');
        addBook(fixture, 5, 'L5', denied);
        await chmod(denied, 0o000);
        locked.push(denied);
      },
      t.signal,
    );

    // A package it cannot list is not a missing one: bookFiles fails, and
    // only it.
    assert.deepEqual(Object.keys(unlistable), ['bookFiles']);
    assert.match(unlistable.bookFiles ?? '', /EACCES/);
    assert.match(unlistable.bookFiles ?? '', /Locked\.epub/);
  } finally {
    await Promise.all(locked.map((path) => chmod(path, 0o755)));
  }
});

test('Books reads this Mac’s stores into SQLite without opening iCloud placeholders', async (t) => {
  if (process.platform !== 'darwin') {
    t.skip('Books requires macOS');
    return;
  }
  await using scratch = await new TemporaryFiles().directory('books-live-');
  const location = booksLocation(homedir());
  const source = new AppleBooksSource(location);
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'books.sqlite'),
    }),
  );
  const files = new LocalFiles({ directory: join(scratch.path, 'files') });
  const { streams } = await source.discover({ signal: t.signal });
  const history = new SQLiteSyncHistory();
  const pipeline = new Pipeline({
    clock: globalThis,
    history,
    connections: [
      new Connection({
        name: 'live',
        source,
        destination,
        steps: streams.map(
          (stream) =>
            new Copy(
              stream,
              destination.table(
                stream.name,
                stream.supportsFileTransfer
                  ? (columns) => [
                      ...SQLiteColumns.fromSchema(stream.jsonSchema),
                      columns
                        .text('attachmentRef')
                        .from(stream.file.store(files)),
                    ]
                  : undefined,
              ),
              {
                id: stream.name,
                syncMode: 'incremental',
                destinationSyncMode: 'append_dedup',
              },
            ),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  const outcome = await pipeline.run().then(
    (results) => results,
    (error: unknown) => error,
  );
  if (
    outcome instanceof PipelineError &&
    JSON.stringify(outcome, Object.getOwnPropertyNames(outcome)).includes(
      StoreUnavailableError.name,
    )
  ) {
    t.skip(`no access to ${location.container} or ${location.groupContainer}`);
    return;
  }
  assert.ok(Array.isArray(outcome), String(outcome));

  using database = open(destination.path, { readOnly: true });
  const count = (sql: string) => Number(database.prepare(sql).get()?.n);
  // Every stored book has its bytes on this Mac; a placeholder has none.
  assert.equal(
    count(
      'SELECT count(*) AS n FROM bookFiles WHERE availableLocally <> (attachmentRef IS NOT NULL)',
    ),
    0,
  );
  assert.equal(
    count('SELECT count(*) AS n FROM bookFiles'),
    count('SELECT count(*) AS n FROM libraryAssets WHERE path IS NOT NULL'),
  );
});

test('a Books watch keeps every stream current while its stores hold still', async (t) => {
  await using dir = await new TemporaryFiles().directory('books-current-');
  const location = await booksFixture(dir.path);
  const source = new AppleBooksSource(location);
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
    assert.deepEqual(
      status
        .all()
        .filter(
          (row) =>
            row.status !== 'succeeded' ||
            row.last_successful_sync_at !== pass?.completed_at,
        ),
      [],
    );
    controller.abort();
    assert.deepEqual(await after, { done: true, value: undefined });
  } finally {
    controller.abort();
    await watching.return(undefined);
  }
});

test('a Books pass over a large annotation store holds one annotation at a time, so it loads in a small heap', async () => {
  await using scratch = await new TemporaryFiles().directory('books-large-');
  const location = await booksFixture(scratch.path);
  {
    using store = open(location.files.annotations);
    store.exec(`
      WITH RECURSIVE annotation(n) AS (
        SELECT 1 UNION ALL SELECT n + 1 FROM annotation WHERE n < 60000
      )
      INSERT INTO ZAEANNOTATION (Z_PK, Z_ENT, Z_OPT, ZANNOTATIONUUID, ZANNOTATIONASSETID, ZANNOTATIONTYPE, ZANNOTATIONSTYLE, ZANNOTATIONISUNDERLINE, ZANNOTATIONDELETED, ZANNOTATIONSELECTEDTEXT, ZANNOTATIONNOTE, ZANNOTATIONLOCATION, ZANNOTATIONCREATORIDENTIFIER, ZANNOTATIONCREATIONDATE, ZANNOTATIONMODIFICATIONDATE)
        SELECT 100 + n, 1, 1, 'LARGE-' || n, 'A1', 2, 3, 0, 0, 'highlight ' || n || ' ' || hex(randomblob(500)), 'note ' || hex(randomblob(20)), 'epubcfi(/6/4!/4/2,/1:0,/1:' || n || ')', 'com~apple~iBooks', 780000000 + n, 780000000 + n
        FROM annotation;
    `);
  }
  // The import as a host runs it, in a process whose heap is far smaller
  // than the store. Each annotation carries 1 KB of selected text, so a pass
  // that holds every annotation, or every record it keeps, at once runs out
  // of it: one that reads an annotation at a time but validates the whole
  // set at once needs about 112 MB, and one that also reads every row at
  // once needs about 192; one that reads and validates an annotation at a
  // time fits in 28. The process loads the built source from this package's
  // folder, where its dependencies resolve.
  const pass = `
    const { SemaphoreSlim } = await import('@zukhruf/async');
    const { Connection, Copy, Pipeline } = await import('@eltjs/elt');
    const { SQLiteDestination, SQLiteSyncHistory, warehouse } = await import('@eltjs/elt-sqlite');
    const { open } = await import('@zukhruf/sqlite-open');
    const { AppleBooksSource } = await import(process.env.SOURCE);
    const source = new AppleBooksSource({ container: process.env.CONTAINER, groupContainer: process.env.GROUP_CONTAINER });
    const destination = new SQLiteDestination({ path: process.env.OUT + '/data.sqlite' });
    { using database = open(destination.path); warehouse.apply(database, { rows: 'keep' }); }
    const { streams } = await source.discover({ signal: AbortSignal.timeout(60_000) });
    const history = new SQLiteSyncHistory();
    await new Pipeline({ admission: new SemaphoreSlim(1), clock: globalThis,
      history,
      connections: [
        new Connection({
          name: 'books',
          source,
          destination,
          steps: streams.map((stream) => new Copy(stream, destination.table(stream.name), {
            id: stream.name,
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          })),
        }),
      ],
    }).run();
  `;

  const run = spawnSync(
    process.execPath,
    ['--max-old-space-size=64', '--input-type=module', '-e', pass],
    {
      // The package's own folder, where its dependencies resolve.
      cwd: join(import.meta.dirname, '..'),
      env: {
        ...process.env,
        SOURCE: pathToFileURL(
          join(import.meta.dirname, 'apple-books-source.ts'),
        ).href,
        CONTAINER: location.container,
        GROUP_CONTAINER: location.groupContainer,
        OUT: scratch.path,
      },
      encoding: 'utf8',
      timeout: 120_000,
    },
  );

  // V8 names a heap limit it reached in the first lines it writes.
  assert.equal(
    run.status,
    0,
    `${run.signal ?? ''} ${run.error?.message ?? ''}\n${run.stderr.slice(0, 1000)}`,
  );
  using imported = open(join(scratch.path, 'data.sqlite'), {
    readOnly: true,
  });
  assert.deepEqual(
    {
      ...imported
        .prepare(
          "SELECT count(*) AS n FROM annotations WHERE uuid LIKE 'LARGE-%'",
        )
        .get(),
    },
    { n: 60_000 },
  );
});
