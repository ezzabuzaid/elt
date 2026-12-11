// Reading needs SQL Server 2016 or later (or Azure SQL): the masking and
// external-table metadata and the text styles the reads rely on start there.
export class SqlServerVersionError extends Error {
  override name = 'SqlServerVersionError';

  constructor(database: string, version: number) {
    super(
      `The SQL Server of ${database} is version ${version}; reading it needs SQL Server 2016 (13) or later.`,
    );
  }
}

// The saved Change Tracking version is no longer one the table's change
// history covers: cleanup removed what followed it, the table was truncated,
// or the database was restored. The table has to be read in full again.
export class ChangeHistoryExpiredError extends Error {
  override name = 'ChangeHistoryExpiredError';

  constructor(table: string, since: string) {
    super(
      `The change history of ${table} no longer covers version ${since}; read the table in full again.`,
    );
  }
}
