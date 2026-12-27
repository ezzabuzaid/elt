# @eltjs/source-chromium-browser

An ELT source for the history, the downloads, the searches and the bookmarks of one Chromium browser on this Mac, such as Dia, Chrome, Arc or Edge. It reads the files of the browser in each profile folder. The browser does not need to run, and the source needs no Full Disk Access.

The words in this README have one meaning each. See the glossary in [CONTEXT.md](./CONTEXT.md).

```ts
import { homedir } from 'node:os';

import { SemaphoreSlim } from '@zukhruf/async';
import { open } from '@zukhruf/sqlite-open';

import { Connection, Copy, Pipeline } from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';
import { dia } from '@eltjs/sdk-chromium-browser';
import { ChromiumSource } from '@eltjs/source-chromium-browser/chromium-source';

const source = new ChromiumSource({ browser: dia, home: homedir() });
const destination = new SQLiteDestination({ path: './dia.sqlite' });
// The host applies the warehouse declaration before the first pass.
{
  using database = open(destination.path);
  warehouse.apply(database, { rows: 'keep' });
}

await new Pipeline({
  clock: globalThis,
  history: new SQLiteSyncHistory(),
  connections: [
    new Connection({
      name: 'dia',
      source,
      destination,
      steps: [
        new Copy(source.profiles, destination.table('profiles'), {
          id: 'profiles',
          syncMode: 'incremental',
          destinationSyncMode: 'append_dedup',
        }),
        new Copy(source.historyItems, destination.table('historyItems'), {
          id: 'historyItems',
          syncMode: 'incremental',
          destinationSyncMode: 'append_dedup',
        }),
        new Copy(source.historyVisits, destination.table('historyVisits'), {
          id: 'historyVisits',
          syncMode: 'incremental',
          destinationSyncMode: 'append_dedup',
        }),
        new Copy(source.downloads, destination.table('downloads'), {
          id: 'downloads',
          syncMode: 'incremental',
          destinationSyncMode: 'append_dedup',
        }),
        new Copy(source.searchTerms, destination.table('searchTerms'), {
          id: 'searchTerms',
          syncMode: 'incremental',
          destinationSyncMode: 'append_dedup',
        }),
        new Copy(source.bookmarks, destination.table('bookmarks'), {
          id: 'bookmarks',
          syncMode: 'incremental',
          destinationSyncMode: 'append_dedup',
        }),
      ],
    }),
  ],
  admission: new SemaphoreSlim(1),
}).run();
```

`@eltjs/sdk-chromium-browser` exports `dia`, `chrome`, `arc`, `edge` and `brave`. The identity of the source is `chromium:<browser id>`, for example `chromium:dia`, so each browser keeps its own checkpoints.

## Streams

| Stream          | Store       | Key                 | Holds                                                                                         |
| --------------- | ----------- | ------------------- | --------------------------------------------------------------------------------------------- |
| `profiles`      | Local State | `id`                | Each profile folder that holds a History or Bookmarks file, with the name from Local State    |
| `historyItems`  | History     | `profileId`, `id`   | Each URL, with its title and visit counts                                                     |
| `historyVisits` | History     | `profileId`, `id`   | Each visit: its time, its transition, its source, what led to it, and its context annotations |
| `downloads`     | History     | `profileId`, `id`   | Each download in the list of the browser, with its chain of URLs                              |
| `searchTerms`   | History     | `profileId`, `id`   | Each search from the address bar, with its results page                                       |
| `bookmarks`     | Bookmarks   | `profileId`, `guid` | Each bookmark and folder, with its root folder, its parent and its position                   |

`keyword_search_terms` in History declares no `PRIMARY KEY` and no `UNIQUE` index, so `searchTerms` is keyed by `id`, the rowid of the row: the only identity that the store keeps ([elt ADR 0022](../../../elt/docs/adr/0022-a-stream-s-key-is-an-identity-its-upstream-enforces.md)). The browser keeps one row for each `keywordId` and `urlId`, but History does not enforce it, so two such rows each load. A `VACUUM` can renumber the rowids, and then the next run deletes the old rows and inserts the new ones.

The description of each field in the schema tells readers what the field holds. Times are UTC instants to the microsecond, as the browser keeps them. A random 64-bit task ID is `int64` text, because a JSON number cannot hold it. `transition` keeps the number that the browser stores, and `transitionType` and `transitionQualifiers` decode it. `source` keeps the number of `visit_source`: no row is 1 (browsed on this Mac), and Dia writes 6 on the visits that it imported from Arc.

## How the stores are read

- **History** is a SQLite database with a rollback journal. A running browser holds it in exclusive locking mode, so no other connection can read it. The SDK `@eltjs/sdk-chromium-history` reads a checked copy at the last commit of the browser (`Snapshot.ofExclusiveOwner` of `@zukhruf/sqlite-snapshot`). A History with no tables, as in a profile that never kept history, gives no rows. A History without a column that the SDK reads fails with `MissingColumnsError`.
- **Bookmarks** is JSON that the browser replaces whole. The SDK `@eltjs/sdk-chromium-bookmarks` reads it into flat nodes. A time of `"0"` is no time.
- **Local State** names the profiles. A profile folder that Local State does not list loads with a `null` name.

`open` opens only the stores that the selected streams read. A store that cannot be read fails only its streams, and their rows stay loaded. A History or a Bookmarks file that this process may not read is a `config` failure. A missing one is no failure: the profile has no such store, so the next pass takes the rows that it loaded from it as removed ([Sync and deletions](#sync-and-deletions)). A file that is not in the format of the browser is a `system` failure.

A folder that this process may not enter can be a profile with a History and a Bookmarks file. Thus it counts as one: the History and the Bookmarks streams fail as `config`, their rows stay loaded, and the error names the file. `profiles` keeps the folder. To leave a denied folder out, select the other profiles with [`scope.collectionIds`](#scope).

A browser that left no Local State, no History and no Bookmarks in the home folder is not there. Each stream then fails with `StoreUnavailableError`, whose `missing` is `true`: a `config` failure. The rows that loaded stay. The same rule holds when other files are in the data folder, such as the `NativeMessagingHosts` files that extensions of other apps put there. See [ADR 0002](./docs/adr/0002-a-browser-runs-while-its-singleton-lock-names-a-live-process.md).

## Sync and deletions

Each pass reads each selected Bookmarks, Local State, and the downloads and searches of each History whole, and a snapshot diff writes only the rows that changed. `historyVisits` and `historyItems` read their table by ranges of 1,000 ids. A pass reads again only a range whose digest changed: a range checksum, as pt-table-checksum compares a table chunk by chunk. A second pass with no change reads no range and writes nothing. See [ADR 0003](./docs/adr/0003-history-visits-and-urls-are-read-by-id-range.md).

- A browser that removes old history (Chrome, Edge, Brave) gives `historyItems`, `historyVisits` and `searchTerms` an `expiresAt` field. A row that went after its expiry stays loaded, and a row that went before it is deleted. See [ADR 0001](./docs/adr/0001-history-expires-only-for-a-browser-that-removes-it.md).
- A browser that keeps its history (Dia, Arc) has no `expiresAt`. Each row that went is deleted.
- `downloads` and `bookmarks` delete each row that went: the user removed it.

## Scope

`scope.collectionIds` holds profile folders. It selects the rows of each stream. `scope.startAt` (inclusive) and `scope.endAt` (exclusive) select visits only. A visit compares with them by its millisecond.

## Watch and currency

Each store has one change signal, a gauge that the pipeline reads each second. A commit to a History, a new Bookmarks file, a new Local State, or a profile that gets or loses one of these files wakes the streams of that store only.

A check reads the profile folders one time for all the stores. macOS changes the modification time of a folder when an entry in it is added, removed or renamed. So a check lists the data folder again only when the time of the data folder changed, and looks into a profile folder again only when the time of that folder changed. A check that finds no change lists no folder, unless the browser has no profile yet: that check also looks for its Local State, and lists the data folder. A folder that Local State does not list, and that gets a History or a Bookmarks file, is a profile at the next check too.

A data folder that this process may not list or enter does not stop the watch. The streams fail as `config`, and their rows stay loaded. When the access is given back, the next check finds a change, and the streams load again. The same is true for a browser that left no store: its first run is a change for each stream, also for `bookmarks` of a browser that writes no Bookmarks file.

While the browser is closed, the source answers `stopped` for the History and Bookmarks streams, with the browser as the app, at the [last write](./CONTEXT.md) of the browser. While the browser runs, it answers `live`. For `profiles` it answers `live` in both cases. A stream that was current as of a later time keeps that time. See [how current a stream is](../../../elt/README.md#how-current-a-stream-is) and [ADR 0002](./docs/adr/0002-a-browser-runs-while-its-singleton-lock-names-a-live-process.md).

## Live checks

On 2026-11-02, on macOS 27, with Dia running, the source loaded each installed browser, and a second pass wrote nothing:

| Browser | Profiles | URLs   | Visits  | Downloads | Searches | Bookmarks | First pass | Second pass |
| ------- | -------- | ------ | ------- | --------- | -------- | --------- | ---------- | ----------- |
| Dia     | 5        | 29,211 | 82,300  | 18        | 92       | 960       | 4.3 s      | 2.5 s       |
| Chrome  | 2        | 634    | 320     | 3         | 5        | 577       | 0.2 s      | 0.2 s       |
| Arc     | 3        | 41,047 | 108,227 | 157       | 5,193    | 0         | 7.3 s      | 3.6 s       |
| Edge    | 1        | 7      | 61      | 0         | 0        | 0         | 0.3 s      | 0.1 s       |

- History has version 70 in each of these browsers, with the same columns.
- Chrome keeps random 64-bit task IDs in `context_annotations`, past what a JavaScript number holds.
- Arc and Edge have no Bookmarks file. Dia's Default profile has a History with no tables.

## Limits

- A pass copies each selected History and computes the digest of each id range. The copy is an APFS clone, but the digests and the grouped snapshot grow with the History: with no change, Dia's 95,833 visits and 36,650 URLs took 0.9 s of CPU on 2026-12-21. In a watch, the grouped snapshot is kept from one pass to the next (elt ADR 0049), which halves that time; a first pass or a one-shot run fills it again.
- The source reads only what the browser keeps on this Mac. Visits of other devices come only while the browser runs and syncs.
- Dia keeps its tabs and other data in encrypted databases. This source does not read them.
