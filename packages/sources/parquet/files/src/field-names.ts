import { freeName } from '@eltjs/elt';

// The name of the field of each partition key and of each column of the files.
//
// A field of the row comes before a partition key, and both come before a
// column: only the later one gets another name. A free name is one that no file
// and no partition has, so a column `split_1` keeps its name beside a column
// `split` that is renamed. Names compare with case, as Parquet compares them.
export class FieldNames {
  readonly #partitions: ReadonlyMap<string, string>;
  readonly #columns: ReadonlyMap<string, string>;

  constructor({
    ofRow,
    partitionKeys,
    columns,
  }: {
    readonly ofRow: readonly string[];
    readonly partitionKeys: readonly string[];
    readonly columns: readonly string[];
  }) {
    const used = new Set([...ofRow, ...partitionKeys, ...columns]);
    const beside = (names: readonly string[], taken: ReadonlySet<string>) =>
      new Map(
        names.map((name): [string, string] => {
          if (!taken.has(name)) return [name, name];
          const field = freeName(name, (each) => used.has(each));
          used.add(field);
          return [name, field];
        }),
      );
    this.#partitions = beside(partitionKeys, new Set(ofRow));
    this.#columns = beside(
      columns,
      new Set([...ofRow, ...this.#partitions.values()]),
    );
  }

  ofPartition(key: string): string {
    return this.#field(this.#partitions, key);
  }

  ofColumn(name: string): string {
    return this.#field(this.#columns, name);
  }

  #field(names: ReadonlyMap<string, string>, name: string): string {
    const field = names.get(name);
    if (field === undefined)
      throw new TypeError(
        `The stream has no field for ${JSON.stringify(name)}`,
      );
    return field;
  }
}
