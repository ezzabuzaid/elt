import type { Rule, RuleColumns } from './rule.ts';
import { TableRule } from './table-rule.ts';

// What decides the rows of a computed dataset beside the rows of from, the names
// of the relations that it reads, in their order: a key that two of them have
// takes its first row.
export async function computedDefinition<Input>({
  from,
  rule,
}: {
  readonly from: readonly string[];
  readonly rule:
    | Rule<Input, RuleColumns, readonly string[]>
    | TableRule<Input, RuleColumns, RuleColumns, readonly string[]>;
}): Promise<string> {
  return JSON.stringify([
    from,
    rule.key.name,
    rule.reads,
    [rule.output, rule instanceof TableRule ? rule.place : {}].map((columns) =>
      Object.entries(columns).map(([name, column]) => [
        name,
        column.type,
        ...(column.type === 'vector' ? [column.dimensions] : []),
      ]),
    ),
    await rule.fingerprint(),
  ]);
}
