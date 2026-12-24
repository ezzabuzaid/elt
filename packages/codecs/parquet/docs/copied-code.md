# Code copied between packages

Code that another package also has, as the Rule of Three asks. Make each fix in every place that its section lists, and name those files in the commits.

## The buffer that reads an open file

hyparquet's `AsyncBuffer` over one `FileHandle`: each slice is positional reads of the open file, and a slice that the file cannot fill is refused. It is in three places:

- `buffer` of `src/open-file.ts` in this package, a copy of the one in evals
- `asyncBuffer` of `packages/evals/src/ranking/parquet-file.ts` in zukhruf, a copy of the one in offers-evals
- `recordsOf` of `apps/sob/src/tests.ts` in offers-evals

Ezz deferred the extraction into a package (backlog #8994).

What differs here:

- Each slice throws the reason of a signal that is aborted, before its first read and after each, since hyparquet takes no signal. Evals reads a file to its end.
- The file remembers each error that stopped a slice from being read, such as one of the file system or of the memory for the bytes, and each error of the memory for a page that the package decompresses, so that a row group gives it to the caller unchanged and calls only the rest damage. Evals has no error for damage.
- The size comes from the `stat` that the open makes, since the footer is checked by it before hyparquet reads. In evals, the function makes the `stat` itself.

A fix that the other two do not have yet:

- A slice is filled by reads of at most 1 GiB. The other two ask for a slice in one read, which Node refuses from 2 GiB, so a row group with a column chunk of that size cannot be read there.
