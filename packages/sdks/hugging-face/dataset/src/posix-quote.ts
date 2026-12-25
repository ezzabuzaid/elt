// One word of a POSIX shell, in which no character has a meaning.
export function posixQuote(text: string): string {
  return `'${text.replaceAll("'", String.raw`'\''`)}'`;
}
