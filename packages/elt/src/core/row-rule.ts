import {
  type LoadedRow,
  type RuleColumns,
  type RuleResult,
  type RuleValues,
  UniformRule,
} from './rule.ts';

// The value that compute gets for each kind of column that a RowRule reads.
type ReadValue = {
  readonly text: string;
  readonly integer: number;
};

// The columns that a RowRule reads, by name, each with its kind.
type RowReads = Readonly<Record<string, keyof ReadValue>>;

// A loaded row as compute gets it: each column that the rule reads, with a
// value of its kind.
type Row<Reads extends RowReads> = {
  readonly [Name in keyof Reads]: ReadValue[Reads[Name]];
};

// What compute makes of a row: a result of a rule, but never gone, since a
// loaded row does not go away before the function reads it.
type RowResult<Columns extends RuleColumns> = Exclude<
  RuleResult<RuleValues<Columns>>,
  { readonly gone: true }
>;

// A rule that makes the output of one row from that row alone, with a plain
// synchronous function. A rule that waits, such as for a model or a file,
// needs a batch and a concurrency of its own, so it is a UniformRule.
export class RowRule<
  const Reads extends RowReads,
  const Columns extends RuleColumns,
> extends UniformRule<Row<Reads>, Columns, readonly string[]> {
  override readonly key: {
    readonly name: string;
    readonly description: string;
  };
  override readonly output: Columns;
  override readonly reads: readonly string[];
  // The rows of one call go to the store in one commit. For 20,000 rows of 2 KB,
  // calls of 10 rows take 1.6 to 3.4 times as long as calls of 500 on SQLite,
  // Postgres and SQL Server. Larger calls gain at most a sixth, and hold the
  // thread longer: on Postgres 6 ms for 500 rows and 41 ms for 5,000.
  override readonly batch = 500;
  // A synchronous function holds the thread, so a second call cannot run
  // beside the first.
  override readonly concurrency = 1;
  readonly #madeBy: string;
  readonly #keyColumns: readonly string[];
  readonly #kinds: Reads;
  readonly #compute: (row: Row<Reads>) => RowResult<Columns>;

  constructor({
    madeBy,
    key: { name, description, columns },
    reads,
    output,
    compute,
  }: {
    // What makes every output, such as the name of the function and its
    // version: a new one makes each output again.
    readonly madeBy: string;
    // The key column of the output, and the columns whose values make the key
    // of a row: the value of one column as text, or the JSON array of the
    // values of several, in this order.
    readonly key: {
      readonly name: string;
      readonly description: string;
      readonly columns: readonly [
        keyof NoInfer<Reads> & string,
        ...(keyof NoInfer<Reads> & string)[],
      ];
    };
    readonly reads: Reads;
    readonly output: Columns;
    readonly compute: (row: Row<NoInfer<Reads>>) => RowResult<NoInfer<Columns>>;
  }) {
    super();
    this.key = { name, description };
    this.output = output;
    this.reads = Object.keys(reads);
    this.#madeBy = madeBy;
    this.#keyColumns = columns;
    this.#kinds = reads;
    this.#compute = compute;
  }

  override read(row: LoadedRow<string>): {
    readonly key: string;
    readonly input: Row<Reads>;
  } {
    const input = Object.fromEntries(
      Object.entries(this.#kinds).map(([name, kind]) => [
        name,
        kind === 'integer' ? parsedInteger(row[name]) : row[name],
      ]),
    );
    refuseOtherKinds(this.#kinds, input);
    const values = this.#keyColumns.map((name) => input[name]);
    return {
      key: values.length === 1 ? String(values[0]) : JSON.stringify(values),
      input,
    };
  }

  override async madeBy(): Promise<string> {
    return this.#madeBy;
  }

  // read depends on the key columns and the kinds too.
  override async fingerprint(): Promise<string> {
    return JSON.stringify([
      this.#madeBy,
      this.#keyColumns,
      Object.entries(this.#kinds),
    ]);
  }

  override async compute(
    rows: readonly Row<Reads>[],
  ): Promise<readonly RowResult<Columns>[]> {
    return rows.map((row) => this.#compute(row));
  }
}

// An integer column as a number: the drivers of Postgres and SQL Server give
// a bigint as its decimal text. The other rules read that text as it is, and
// it is part of their input hash, so it becomes a number here and not where a
// destination reads the row.
function parsedInteger(value: unknown): unknown {
  return typeof value === 'string' && /^(?:0|-?[1-9]\d*)$/.test(value)
    ? Number(value)
    : value;
}

// Throws for the first column whose value is not of its kind.
function refuseOtherKinds<Reads extends RowReads>(
  kinds: Reads,
  row: LoadedRow<string>,
): asserts row is Row<Reads> {
  for (const [name, kind] of Object.entries(kinds)) {
    const value = row[name];
    if (
      kind === 'integer'
        ? Number.isSafeInteger(value)
        : typeof value === 'string'
    )
      continue;
    throw new TypeError(
      `The rule reads the column ${name} as ${kind}, and the row has ${found(value, kind)}`,
    );
  }
}

function found(value: unknown, kind: keyof ReadValue): string {
  if (value === undefined) return 'no such column';
  if (value === null) return 'NULL';
  return kind === 'integer' && typeof value === 'number'
    ? 'a number that is not a safe integer'
    : `a value of the type ${typeof value}`;
}
