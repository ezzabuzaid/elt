import type { Gauge } from '@zukhruf/async';
import { SqlServerError } from '@zukhruf/sql/sqlserver';

import type {
  SqlServerSession,
  SqlServerTable,
} from '@eltjs/sdk-microsoft-sql-server';

import type { WatchGauges } from './watch-gauges.ts';

type TableCollector = 'statistics' | 'rowCounts' | 'lastWrites';

// The gauges of a stream that reads its whole table: its statistics, its
// row count, when the login may read them its last write, and the hour.
// Without the last write, an update of a column with no statistics waits for
// the hour, and hint says which grant would wake the stream at once.
export class WholeTableGauges {
  readonly hint: string;
  readonly #collectors: readonly TableCollector[];

  private constructor(collectors: readonly TableCollector[], hint: string) {
    this.#collectors = collectors;
    this.hint = hint;
  }

  // Tries to read the last writes once, as a watch would. The signal cancels
  // the read.
  static async discover(
    session: SqlServerSession,
    { signal }: { readonly signal: AbortSignal | undefined },
  ): Promise<WholeTableGauges> {
    try {
      await session.lastWrites({ signal });
      return new WholeTableGauges(
        ['statistics', 'rowCounts', 'lastWrites'],
        '',
      );
    } catch (error) {
      // The login may not read the state of the server or database: 297, or
      // first 300 on SQL Server 2022 and later, which name VIEW SERVER
      // PERFORMANCE STATE before 297, and 262 on Azure SQL Database, which
      // names VIEW DATABASE PERFORMANCE STATE.
      if (!(
        error instanceof SqlServerError &&
        [262, 297, 300].includes(error.number)
      ))
        throw error;
      return new WholeTableGauges(
        ['statistics', 'rowCounts'],
        ' Granting the login VIEW SERVER STATE (VIEW DATABASE STATE on Azure SQL Database) would wake a watch on any write, also to a column with no statistics.',
      );
    }
  }

  gauges(table: SqlServerTable, watch: WatchGauges): readonly Gauge[] {
    return [
      ...this.#collectors.map((name) => watch[name].gauge(table.quoted)),
      watch.hour,
    ];
  }
}
