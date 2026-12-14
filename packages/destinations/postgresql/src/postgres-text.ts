// A string as the destination writes it: Postgres text and jsonb hold no NUL
// character (U+0000), so it is stripped, as Airbyte's destination-postgres
// does, since stripping beats failing the record.
export function storedText(value: string): string {
  return value.replaceAll('\0', '');
}
