// The suffixes are those that `datasets` reads as Parquet
// (packaged_modules/__init__.py). It passes over one in capitals, whose rows are
// rows all the same.
export function isParquetPath(path: string): boolean {
  return /\.(?:parquet|geoparquet|gpq)$/i.test(path);
}
