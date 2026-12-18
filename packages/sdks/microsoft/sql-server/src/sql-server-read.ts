import type { SqlServerDataSource } from '@zukhruf/sql/mssql';
import {
  type SqlServerRow as ResultRow,
  SqlServerConnectionClosedError,
  type SqlServerParameters,
} from '@zukhruf/sql/sqlserver';

// What one read waits on: the caller's clock, and the signal that stops it.
export type SqlServerRead = {
  readonly clock: {
    setTimeout(callback: () => void, ms: number): unknown;
    clearTimeout(timer: unknown): void;
  };
  readonly signal: AbortSignal | undefined;
};

// How often a read checks that rows still arrive. A read that got no row from
// one check to the next fails, so a server or network that stopped
// sending fails it within two hours, the limit of Airbyte's source-mssql
// (maxSecondsBetweenMessages: 7200 in its metadata.yaml). A stream has no
// such limit, and a read of a whole table can take any length of time.
const silenceCheckMs = 3_600_000;

// The rows of one statement as the server sends them, from a data source or a
// transaction. A read that got no row between two checks aborts the statement
// and fails with SqlServerConnectionClosedError: the session sends nothing.
export async function* readRows(
  from: Pick<SqlServerDataSource, 'stream'>,
  text: string,
  parameters: SqlServerParameters,
  { clock, signal }: SqlServerRead,
): AsyncGenerator<ResultRow> {
  const silence = new AbortController();
  let arrived = false;
  const check = () => {
    if (arrived) {
      arrived = false;
      timer = clock.setTimeout(check, silenceCheckMs);
    } else
      silence.abort(
        new SqlServerConnectionClosedError(
          `The server sent no row for over ${silenceCheckMs} ms`,
          undefined,
        ),
      );
  };
  let timer = clock.setTimeout(check, silenceCheckMs);
  try {
    for await (const row of from.stream(text, parameters, {
      signal: AbortSignal.any(
        signal === undefined ? [silence.signal] : [signal, silence.signal],
      ),
    })) {
      arrived = true;
      yield row;
    }
  } finally {
    clock.clearTimeout(timer);
  }
}
