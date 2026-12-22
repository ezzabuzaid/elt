import { Identifiers } from '@eltjs/elt';

// A table is a folder, whose name holds at most 255 bytes on the file systems
// of macOS, Linux and Windows. macOS and Windows take two folder names that
// differ only in case for one, and so does DuckDB with two column names.
class ParquetIdentifiers extends Identifiers {
  protected readonly maxBytes = 255;
  protected readonly ownColumns = [];

  key(name: string): string {
    return name.toLowerCase();
  }
}

export const identifiers = Object.freeze(new ParquetIdentifiers());
