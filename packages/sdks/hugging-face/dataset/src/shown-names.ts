const shown = 3;

export function shownNames(names: readonly string[]): string {
  const first = names.slice(0, shown).map((name) => JSON.stringify(name));
  const more = names.length > shown ? ` and ${names.length - shown} more` : '';
  return `${first.join(', ')}${more}`;
}
