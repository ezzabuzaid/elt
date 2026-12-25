// The suffixes are those that `datasets` reads as Parquet
// (packaged_modules/__init__.py). Here they count in every letter case, since the
// rows of `other.PARQUET` are rows all the same. `datasets` 5.2.0 loads
// `train.parquet` beside it and does not name it, and fails for `test.PARQUET`,
// which is a split of its own.
export function isParquetPath(path: string): boolean {
  return /\.(?:parquet|geoparquet|gpq)$/i.test(path);
}
