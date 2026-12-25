import type { Identifiers } from './identifiers.ts';

export type KeptColumns = {
  // The columns that the table stores and the stream no longer has, without the
  // destination's own, by their stored names and in stored order.
  readonly kept: readonly string[];
  // The declared columns that the table kept while the stream did not have
  // them, by their declared names: the table stores them and its reader view
  // does not show them.
  readonly returning: ReadonlySet<string>;
};

// How the columns that a table stores compare with those a stream declares,
// since no destination drops a column that the stream no longer has. shown is
// the columns of the stored reader view, or null when none is stored: nothing
// then tells a kept column from a live one, so none is returning, and no live
// column is taken for one whose values may go.
export function keptColumns(
  declared: readonly { readonly name: string }[],
  stored: Iterable<{ readonly name: string }>,
  shown: readonly string[] | null,
  identifiers: Identifiers,
): KeptColumns {
  const columns = new Map<string, string>();
  for (const { name } of stored) columns.set(identifiers.key(name), name);
  const visible =
    shown === null ? null : new Set(shown.map((name) => identifiers.key(name)));
  const returning = new Set<string>();
  for (const { name } of declared) {
    const key = identifiers.key(name);
    if (columns.delete(key) && visible?.has(key) === false) returning.add(name);
  }
  return {
    kept: [...columns.values()].filter((name) => !identifiers.owns(name)),
    returning,
  };
}
