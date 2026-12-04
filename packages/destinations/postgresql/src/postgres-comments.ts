import { type Queries, fixedText } from './postgres-session.ts';

// A target's descriptions as Postgres keeps them: one comment on the table or
// its view, and one on each column.
export class TargetComments {
  readonly #table: string;
  readonly #columns: Readonly<Record<string, string | null>>;

  constructor(table: string, columns: Readonly<Record<string, string | null>>) {
    this.#table = table;
    this.#columns = columns;
    Object.freeze(this);
  }

  // The COMMENT statements, as one text. COMMENT does not accept bind
  // parameters, so Postgres quotes identifiers and literals, including NULL
  // to clear annotations removed from the schema. The read goes out when
  // this is called, so a caller sends it with its other statements and runs
  // the text later.
  formatted(
    sql: Queries,
    kind: 'TABLE' | 'VIEW',
    schema: string,
    name: string,
  ): Promise<string> {
    return sql
      .unsafe<{ statement: string }[]>(
        `SELECT format('COMMENT ON ${kind} %I.%I IS %L', $1::text, $2::text, $3::text) AS statement
       UNION ALL
       SELECT format('COMMENT ON COLUMN %I.%I.%I IS %L', $1::text, $2::text, key, value)
       FROM jsonb_each_text($4::text::jsonb)`,
        [schema, name, this.#table, JSON.stringify(this.#columns)],
        fixedText,
      )
      .then((rows) => rows.map(({ statement }) => statement).join(';'));
  }
}
