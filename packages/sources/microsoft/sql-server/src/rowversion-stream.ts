import type {
  CopyConfiguration,
  ExtractionCoverage,
  SourceMessage,
} from '@eltjs/elt';
import type {
  SqlServerRead,
  SqlServerSession,
  SqlServerTable,
} from '@eltjs/sdk-microsoft-sql-server';

import { SqlServerStream, pageSize } from './sql-server-stream.ts';
import type { WatchGauges } from './watch-gauges.ts';

// Where a read stands: the last rowversion it read, and the fields it read.
type RowversionState = {
  readonly above: string;
  readonly fields: readonly string[];
};

function parse(state: unknown): RowversionState | null {
  if (state === null) return null;
  if (
    typeof state === 'object' &&
    'above' in state &&
    typeof state.above === 'string' &&
    'fields' in state &&
    Array.isArray(state.fields) &&
    state.fields.every((field) => typeof field === 'string')
  )
    return { above: state.above, fields: state.fields };
  throw new TypeError(`Unknown rowversion state ${JSON.stringify(state)}`);
}

// A keyed table with a rowversion column and no Change Tracking the login
// can read: each read takes the rows inserted or updated since the last,
// in rowversion order, up to the oldest write still open. A deleted row is
// never seen, so it stays loaded. Adding a column bumps no rowversion, so a
// table that gained one is read again from its first row.
export class RowversionStream extends SqlServerStream {
  constructor(table: SqlServerTable) {
    super(table, {
      supportedSyncModes: ['full_refresh', 'incremental'],
      sourceDefinedCursor: true,
      strategy: `Read by its rowversion column ${String(table.rowversion?.name)}: inserts and updates apply; deletions are not seen.`,
    });
  }

  gauges(watch: WatchGauges) {
    return [watch.rowversion];
  }

  coverage(): ExtractionCoverage {
    return {
      description: `Every row of ${this.table.quoted} the login can read, inserted or updated since the last read`,
      selection: { table: this.table.quoted },
    };
  }

  async *extract(
    configuration: CopyConfiguration,
    state: unknown,
    session: SqlServerSession,
    read: SqlServerRead,
  ): AsyncGenerator<SourceMessage> {
    if (configuration.syncMode === 'full_refresh') {
      yield* this.everyRow(session, read);
      return;
    }
    const column = this.#column();
    const below = await session.minActiveRowversion();
    const saved = parse(state);
    let above = saved === null || this.gained(saved.fields) ? '0' : saved.above;
    const fields = this.fieldNames;
    for (;;) {
      let count = 0;
      for await (const row of session.rowversions(
        this.table,
        above,
        below,
        pageSize,
        read,
      )) {
        yield this.message(row);
        const version = row.value(column);
        if (typeof version !== 'string')
          throw new TypeError(
            `${this.table.quoted} gave a row without its rowversion`,
          );
        above = version;
        count += 1;
      }
      if (count === 0) return;
      yield {
        type: 'STATE',
        stream: this.stream.name,
        state: { above, fields },
      };
      if (count < pageSize) return;
    }
  }

  #column() {
    const column = this.table.rowversion;
    if (column === undefined)
      throw new TypeError(`${this.table.quoted} has no rowversion column`);
    return column;
  }
}
