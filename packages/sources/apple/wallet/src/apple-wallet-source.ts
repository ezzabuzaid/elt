import { ClosedWorld } from '@zukhruf/snapshot-differential';

import {
  Catalog,
  type ChangeSignal,
  type CopyConfiguration,
  type ExtractionCoverage,
  type PartitionStates,
  Source,
  type SourceMessage,
  type Stream,
  diffSnapshot,
} from '@eltjs/elt';
import { StoreUnavailableError, WalletStore } from '@eltjs/sdk-apple-wallet';
import { localAppleStoreCoverage } from '@eltjs/source-apple-macos/local-apple-store-coverage';

import type { WalletReader } from './apple-wallet-stream.ts';
import { PassBarcodesStream } from './streams/pass-barcodes-stream.ts';
import { PassBeaconsStream } from './streams/pass-beacons-stream.ts';
import { PassFieldsStream } from './streams/pass-fields-stream.ts';
import { PassImagesStream } from './streams/pass-images-stream.ts';
import { PassLocalizationsStream } from './streams/pass-localizations-stream.ts';
import { PassLocationsStream } from './streams/pass-locations-stream.ts';
import { PassRelevantDatesStream } from './streams/pass-relevant-dates-stream.ts';
import { PassesStream } from './streams/passes-stream.ts';
import { WalletScan } from './wallet-scan.ts';

const readers = {
  passes: new PassesStream(),
  passFields: new PassFieldsStream(),
  passBarcodes: new PassBarcodesStream(),
  passLocations: new PassLocationsStream(),
  passBeacons: new PassBeaconsStream(),
  passRelevantDates: new PassRelevantDatesStream(),
  passLocalizations: new PassLocalizationsStream(),
  passImages: new PassImagesStream(),
} satisfies Record<string, WalletReader>;
const catalog = new Catalog(
  Object.values(readers).map((reader) => reader.describe()),
);
const readersByName = new Map<string, WalletReader>(
  Object.values(readers).map((reader) => [reader.name, reader]),
);
// How often a watch checks the store for commits.
const pollIntervalMs = 1000;

// Reads the passes in this Mac's Wallet from the store passd keeps, without
// Wallet or PassKit, which show an app only the passes its issuer signed.
export class AppleWalletSource extends Source<WalletScan> {
  readonly identity = 'apple-wallet';
  protected readonly catalog = catalog;
  readonly passes = catalog.get(readers.passes.name);
  readonly passFields = catalog.get(readers.passFields.name);
  readonly passBarcodes = catalog.get(readers.passBarcodes.name);
  readonly passLocations = catalog.get(readers.passLocations.name);
  readonly passBeacons = catalog.get(readers.passBeacons.name);
  readonly passRelevantDates = catalog.get(readers.passRelevantDates.name);
  readonly passLocalizations = catalog.get(readers.passLocalizations.name);
  readonly passImages = catalog.get(readers.passImages.name);

  readonly #store: WalletStore;

  constructor({ directory }: { directory: string }) {
    super();
    this.#store = new WalletStore(directory);
    Object.freeze(this);
  }

  protected override async open(): Promise<WalletScan> {
    return new WalletScan(await this.#store.passes());
  }

  protected override readonly configErrors = [StoreUnavailableError];

  override coverage(_stream: Stream): ExtractionCoverage {
    return localAppleStoreCoverage;
  }

  // passd fetches the passes other devices sync through iCloud once a day,
  // so the store is current only as of its last fetch. A Mac that does not
  // sync Wallet holds only its own passes.
  override async currentAsOf(): Promise<Date | null> {
    return this.#store.lastFetch();
  }

  // passd commits to its database whenever a pass is added, updated,
  // archived or removed, and data_version cannot say which table a commit
  // touched, so each commit wakes every selected stream; the snapshot diff
  // writes nothing for the ones that did not change.
  override changeSignals(streams: readonly Stream[]): Iterable<ChangeSignal> {
    return [
      {
        gauge: this.#store.version(),
        streams,
        interval: pollIntervalMs,
        // A data_version read is local: a check that takes the whole interval
        // is stuck.
        timeout: pollIntervalMs,
      },
    ];
  }

  protected override async *extract(
    configuration: CopyConfiguration,
    _state: unknown,
    _partition: null,
    scan: WalletScan,
    signal: AbortSignal | undefined,
    states: PartitionStates,
  ): AsyncGenerator<SourceMessage> {
    const { stream } = configuration;
    const reader = readersByName.get(stream.name);
    if (reader === undefined)
      throw new TypeError(`Wallet has no stream ${stream.name}`);
    const records = reader.read(scan);
    const messages = diffSnapshot(configuration, records, states, {
      policy: new ClosedWorld(),
      signal,
    });
    for await (const message of messages) {
      if ('type' in message || configuration.fileReads.length === 0)
        yield message;
      else yield { ...message, file: reader.file(message.data) };
    }
  }
}
