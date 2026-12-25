import { isUtf8 } from 'node:buffer';
import { isDeepStrictEqual } from 'node:util';

// The value that a file has for each partition key, in the order of the keys of
// the listing. It is a text, whose type nothing says, or null.
export type ParquetPartition = ReadonlyMap<string, string | null>;

const noPartition: ParquetPartition = new Map();

// The partition keys of a set of files: the names of its folders `key=value`,
// which the writer of a partitioned set takes out of the files themselves.
//
// The set has them only when every file has the same keys in the same order, as
// the detection of DuckDB asks. A set where only some files have them, or where
// one path has a key twice, is read as not partitioned: such a folder name then
// means nothing, and no file has a value.
export class HivePartitions {
  readonly keys: readonly string[];
  readonly #byPath: ReadonlyMap<string, ParquetPartition>;

  constructor(paths: readonly string[]) {
    const files = paths.map((path) => {
      const pairs = pairsIn(path);
      return { path, pairs, keys: pairs.map(([key]) => key) };
    });
    const keys = files[0]?.keys ?? [];
    const partitioned =
      new Set(keys).size === keys.length &&
      files.every((file) => isDeepStrictEqual(file.keys, keys));
    this.keys = partitioned ? keys : [];
    this.#byPath = new Map(
      partitioned ? files.map(({ path, pairs }) => [path, new Map(pairs)]) : [],
    );
  }

  at(path: string): ParquetPartition {
    return this.#byPath.get(path) ?? noPartition;
  }
}

function pairsIn(path: string): [string, string | null][] {
  return path
    .split('/')
    .slice(0, -1)
    .flatMap((folder): [string, string | null][] => {
      const [key = '', ...value] = folder.split('=');
      if (key === '' || value.length === 0) return [];
      const text = value.join('=');
      return [
        [
          decoded(key),
          text === '__HIVE_DEFAULT_PARTITION__' ? null : decoded(text),
        ],
      ];
    });
}

// Hive writes a character that a folder name cannot have as its bytes, %XX. A %
// of another tool that is no such byte, or bytes that are no text, stay as they
// are, where decodeURIComponent throws.
function decoded(text: string): string {
  return text.replaceAll(/(?:%[\da-f]{2})+/gi, (escaped) => {
    const bytes = Uint8Array.fromHex(escaped.replaceAll('%', ''));
    return isUtf8(bytes) ? new TextDecoder().decode(bytes) : escaped;
  });
}
