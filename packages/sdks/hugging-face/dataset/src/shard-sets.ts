// `train-00000-of-00003.parquet`. An older `datasets` wrote a hash after the
// count, another one for each shard of a set.
const shardName = /^(.*)-(\d{5})-of-(\d{5})[^/.]*((?:\.[^/]*)?)$/s;

interface Shard {
  readonly path: string;
  // The same text for each shard of one set.
  readonly set: string;
  readonly number: number;
  readonly total: number;
}

export interface ShardGap {
  // One shard of the set that is there.
  readonly file: string;
  // The numbers that no file has, from 0.
  readonly missing: readonly [number, ...number[]];
}

// The sets of shards among some files. The name of a shard says how many there
// are, so the files themselves tell that one of them is not there.
export class ShardSets {
  readonly #sets: ReadonlyMap<string, readonly Shard[]>;

  constructor(paths: readonly string[]) {
    this.#sets = Map.groupBy(this.#shards(paths), ({ set }) => set);
  }

  // One for each set that one of these paths is a shard of and that is not whole.
  gaps(paths: readonly string[]): readonly ShardGap[] {
    const sets = Map.groupBy(this.#shards(paths), ({ set }) => set);
    return [...sets.values()].flatMap(([shard]) => {
      if (shard === undefined) return [];
      const there = new Set(
        this.#sets.get(shard.set)?.map(({ number }) => number),
      );
      const [first, ...others] = Array.from(
        { length: shard.total },
        (_, number) => number,
      ).filter((number) => !there.has(number));
      return first === undefined
        ? []
        : [{ file: shard.path, missing: [first, ...others] as const }];
    });
  }

  #shards(paths: readonly string[]): readonly Shard[] {
    return paths.flatMap((path) => {
      const [name, before, number, total, suffix] = shardName.exec(path) ?? [];
      if (name === undefined) return [];
      return [
        {
          path,
          set: JSON.stringify([before, total, suffix]),
          number: Number(number),
          total: Number(total),
        },
      ];
    });
  }
}
