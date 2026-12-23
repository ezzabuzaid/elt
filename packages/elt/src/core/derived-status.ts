import { errorMessage } from '../state/sync-history.ts';
import type { PipelineClock } from './clock.ts';
import { EscalatedFailure } from './escalated-failure.ts';

// The counts of a computed dataset's rows, as its refresh tells them.
export type DerivedCounts = {
  readonly inputs: number;
  readonly computed: number;
  readonly empty: number;
  readonly failed: number;
  readonly pending: number;
};

// What one refresh of a derived dataset tells readers, as Snowflake keeps the
// state and DATA_TIMESTAMP of each dynamic table, and pgai the pending items
// of each vectorizer. A refresh that begins keeps as_of, the data of the
// last refresh that ended, until it ends too. Each destination writes the
// values into its own derived_status (a Template Method).
export abstract class DerivedStatus {
  readonly #clock: PipelineClock;
  // When this refresh began to read, which its end gives as as_of.
  readonly #since: string;

  constructor(clock: PipelineClock) {
    this.#clock = clock;
    this.#since = this.#now();
  }

  waiting(): Promise<void> {
    return this.write({ state: 'waiting', refreshing_since: null });
  }

  refreshing(counts: DerivedCounts): Promise<void> {
    return this.write({
      state: 'refreshing',
      refreshing_since: this.#since,
      ...counts,
    });
  }

  // refreshed: the counts of a computed dataset that compared its rows, and
  // the fingerprint of the rule that it compared them by; a rule of null is a
  // dataset that no Rule makes. Without it the stored counts and rule stay: a
  // view has none, and a refresh that finds no change counts nothing.
  current(
    refreshed?: DerivedCounts & { readonly rule: string | null },
  ): Promise<void> {
    return this.write({
      state: 'current',
      as_of: this.#since,
      refreshed_at: this.#now(),
      refreshing_since: null,
      error: null,
      ...refreshed,
    });
  }

  // Runs the refresh of the dataset and records its failure, and rejects with
  // that failure whatever the record does. A stop is not the dataset's failure,
  // and neither is an escalated failure (ADR 0037). A status that cannot be
  // written, such as on a lost connection, does not hide why the refresh
  // failed. signal is a required key, so a kind of dataset cannot forget that
  // its refresh stops.
  async record(
    refresh: () => Promise<void>,
    { signal }: { readonly signal: AbortSignal | undefined },
  ): Promise<void> {
    try {
      await refresh();
    } catch (error) {
      if (signal?.aborted !== true && !(error instanceof EscalatedFailure))
        try {
          await this.#failed(errorMessage(error));
        } catch (unrecorded) {
          process.emitWarning(
            'derived_status could not record a failed refresh',
            {
              type: 'UnrecordedRefreshWarning',
              code: 'ELT_UNRECORDED_REFRESH',
              detail: errorMessage(unrecorded),
            },
          );
        }
      throw error;
    }
  }

  #failed(error: string): Promise<void> {
    return this.write({ state: 'failed', refreshing_since: null, error });
  }

  // Writes the row of the dataset with these columns, keeping the others.
  protected abstract write(
    values: Readonly<Record<string, string | number | null>>,
  ): Promise<void>;

  #now(): string {
    return new Date(this.#clock.Date.now()).toISOString();
  }
}
