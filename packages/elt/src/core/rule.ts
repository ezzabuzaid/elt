import type { Vector } from '@zukhruf/vectors';

// One row a copy loaded, as its destination reads it back, by column.
export type LoadedRow = Readonly<Record<string, unknown>>;

// The text of fields of a loaded row, joined with line breaks, as a rule
// reads its input; a field with no text is left out, and a row with none has
// no text (null).
export function rowText(
  row: LoadedRow,
  fields: readonly string[],
): string | null {
  const text = fields
    .map((field) => row[field])
    .filter((value) => typeof value === 'string' && value.trim() !== '')
    .join('\n');
  return text === '' ? null : text;
}

// What a rule made of one input: a value, nothing to store (a photo with no
// text), its own failure, which the output row records, or the input was gone
// before the rule read it (a stop ended the refresh), so no row is written.
export type RuleResult<Output> =
  | { readonly value: Output }
  | { readonly empty: true }
  | { readonly error: string }
  | { readonly gone: true };

// A column a rule adds to its output rows. Each destination keeps each kind
// in its own form, such as a vector as the bytes of @zukhruf/vectors/sqlite
// in SQLite.
export type RuleColumn =
  | { readonly type: 'text'; readonly description: string }
  | { readonly type: 'blob'; readonly description: string }
  | {
      readonly type: 'vector';
      readonly dimensions: number;
      readonly description: string;
    }
  | { readonly type: 'integer'; readonly description: string };

// The columns a rule adds to its output rows, by name.
export type RuleColumns = Readonly<Record<string, RuleColumn>>;

// The value of each kind of column: an integer is a safe integer, and a
// vector has the dimensions of its column.
type ColumnValue = {
  readonly text: string;
  readonly blob: Uint8Array;
  readonly vector: Vector;
  readonly integer: number;
};

// The values of one output row, each of the type of its column's kind. A
// column with no value is NULL.
export type RuleValues<Columns extends RuleColumns> = {
  readonly [Name in keyof Columns]?: ColumnValue[Columns[Name]['type']];
};

// How a computed dataset turns each input into its stored output, such as a
// file's text or a listing's vector (a Strategy). Its identity names what made
// an output, the parser's format or the model, so an output made otherwise
// is made again, as pgai's vectorizer re-embeds rows after a model change.
export abstract class Rule<Input, Columns extends RuleColumns> {
  // The output's key column: the input's own key, such as a file's ref.
  abstract readonly key: {
    readonly name: string;
    readonly description: string;
  };
  // The columns the rule adds to each output row.
  abstract readonly output: Columns;
  // How many inputs one compute call takes, such as the texts of one model
  // call, and how many calls run at once, such as files parsed side by side;
  // a refresh reads that many identities at once too.
  // A call holds its place only while it computes: it hands its rows to the
  // refresh's writer, which commits them with the rows of the calls that end
  // while its previous commit runs (ADR 0041). A slow call never holds back
  // the calls after it.
  abstract readonly batch: number;
  abstract readonly concurrency: number;
  // The columns of a loaded row that read looks at, so a destination can
  // select only those (projection pushdown, as Spark's
  // SupportsPushDownRequiredColumns.pruneColumns). read looks at no other
  // column: over a row of these columns alone it gives what it gives over
  // the whole row.
  abstract readonly reads: readonly string[];

  // The key and input of one loaded row, or null when the row has none, such
  // as an attachment row with no stored file.
  abstract read(
    row: LoadedRow,
  ): { readonly key: string; readonly input: Input } | null;

  // What would make the output of input. null means the rule does not handle
  // the input: an output made before stays, and a missing one is stored empty.
  abstract identity(input: Input): Promise<string | null>;

  // A value that changes whenever identity could change for some input, such
  // as after a new parser, model or prompt, made from what identity reads. A
  // rule whose identity does not depend on its input gives that identity. It
  // only tells a refresh whether it may skip: each output is still made again
  // by the identity of its own input, so a new speech model remakes only the
  // audio files, and this is not the one identity of the whole rule that ADR
  // 0005 rejected.
  abstract fingerprint(): Promise<string>;

  // One result for each input, in order.
  abstract compute(
    inputs: readonly Input[],
    signal?: AbortSignal,
  ): Promise<readonly RuleResult<RuleValues<Columns>>[]>;
}
