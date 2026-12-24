import { Latch } from '@zukhruf/async';
import type { SqlServerQueryable } from '@zukhruf/sql/sqlserver';

// Runs text in a transaction of dataSource, and holds the transaction open
// until its disposal, which commits it (a copy of `holding` in the tests of
// sdk-microsoft-sql-server and source-microsoft-sql-server).
export async function holding(dataSource: SqlServerQueryable, text: string) {
  const ran = new Latch();
  const release = new Latch();
  const transaction = dataSource.transaction(async (open) => {
    await open.query(text, {});
    ran.open();
    await release.wait();
  });
  await Promise.race([ran.wait(), transaction]);
  return {
    [Symbol.asyncDispose]: async () => {
      release.open();
      await transaction;
    },
  };
}
