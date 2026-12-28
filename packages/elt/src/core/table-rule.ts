import type { LoadedRow, RuleColumns, RuleValues } from './rule.ts';
import type { UnidentifiedInput } from './unidentified.ts';

// What a table rule made of one input: its parts in order, nothing to store,
// its own failure, or the input was gone before the rule read it. An input
// with no parts is empty, so a list of parts always holds one or more.
export type TableRuleResult<Part> =
  | { readonly parts: readonly [Part, ...Part[]] }
  | { readonly empty: true }
  | { readonly error: string }
  | { readonly gone: true };

// How a computed dataset turns each input into many parts, such as the chunks
// of a text (a table function, as Postgres's set-returning functions). The
// dataset keeps one output row for each key, as for a Rule, and one row for
// each part beside it. A part gives the values of its content columns, what
// the part is, and of its place columns, where the part is in its input, as
// LlamaIndex keeps the offsets of a node beside its text. Reads is the list
// of the columns of a loaded row that read looks at, as for a Rule.
export abstract class TableRule<
  Input,
  Columns extends RuleColumns,
  Place extends RuleColumns,
  Reads extends readonly string[],
> {
  // The output's key column: the input's own key, such as a file's ref.
  abstract readonly key: {
    readonly name: string;
    readonly description: string;
  };
  // The content columns of each part: what the part is.
  abstract readonly output: Columns;
  // The place columns of each part: where the part is in its input.
  abstract readonly place: Place;
  // As for a Rule: the inputs of one compute call, and the calls at once.
  abstract readonly batch: number;
  abstract readonly concurrency: number;
  // As for a Rule: the only columns of a loaded row that read looks at.
  abstract readonly reads: Reads;

  // The key and input of one loaded row, or null when the row has none.
  abstract read(
    row: LoadedRow<Reads[number]>,
  ): { readonly key: string; readonly input: Input } | null;

  // What would make the parts of input. null means the rule does not handle
  // the input: an output made before stays, and a missing one is stored empty.
  // As for a Rule, an UnidentifiedInput means the rule cannot tell now.
  abstract identity(input: Input): Promise<string | UnidentifiedInput | null>;

  // As for a Rule: a value that changes whenever identity could change for
  // some input, or read gives another key or input of the same row; it only
  // tells a refresh whether it may skip. A table rule
  // whose identity does not depend on its input is a UniformTableRule.
  abstract fingerprint(): Promise<string>;

  // One result for each input, in order.
  abstract compute(
    inputs: readonly Input[],
    signal?: AbortSignal,
  ): Promise<
    readonly TableRuleResult<RuleValues<Columns> & RuleValues<Place>>[]
  >;
}

// As a UniformRule: a table rule that makes the parts of every input the same
// way, such as with one tokenizer and one size, so one identity names every
// output and is also its fingerprint.
export abstract class UniformTableRule<
  Input,
  Columns extends RuleColumns,
  Place extends RuleColumns,
  Reads extends readonly string[],
> extends TableRule<Input, Columns, Place, Reads> {
  // What makes the parts of every input, such as the code that cuts and its
  // sizes.
  abstract madeBy(): Promise<string>;

  override identity(): Promise<string> {
    return this.madeBy();
  }

  override fingerprint(): Promise<string> {
    return this.madeBy();
  }
}
