import type { ParquetColumn } from './parquet-column.ts';

// The deepest column that DuckDB 2.0.1 reads, by the elements of the file on
// one path into it: how many there are, and how many of them may be null or
// repeat, which Parquet counts in the definition level of a value. One more of
// the first is refused as a malformed schema, and one more of the second is an
// internal error, after which that DuckDB instance answers nothing more. A list
// is two elements, of which one repeats, and an object is one. Found by a
// search over lists, objects and mixes of both (2026-12-25).
const deepest = { elements: 500, definitionLevel: 255 };

// Whether DuckDB can read a column with everything inside it.
export function readable({ elements }: ParquetColumn): boolean {
  const following = elements.values();
  const reads = (count: number, depth: number, level: number): boolean => {
    for (const { repetition_type, num_children = 0 } of following.take(count)) {
      const defined = level + (repetition_type === 'REQUIRED' ? 0 : 1);
      if (
        depth > deepest.elements ||
        defined > deepest.definitionLevel ||
        !reads(num_children, depth + 1, defined)
      )
        return false;
    }
    return true;
  };
  return reads(1, 1, 0);
}
