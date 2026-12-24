# One file handle serves every read until the file is disposed

Status: Accepted 2026-12-24 (backlog #10078).

Decision-makers: the Claude Code session 0278e0c6-49b0-4f3b-92e2-abaffeb32f13 of 2026-12-24, on the evidence of a probe of hyparquet 1.35.3.

The codec reads a Parquet file in more than one step. It reads the footer when it opens the file, and it reads the rows later, one row group at a time. The footer gives the place of each column chunk, so the footer and the rows must come from the same file. hyparquet reads bytes through an `AsyncBuffer`: an object with a `byteLength`, and a `slice(start, end)` that gives the bytes of a range. The caller chooses what is behind it.

hyparquet has an `AsyncBuffer` for a path, [`asyncBufferFromFile`](https://github.com/hyparam/hyparquet/blob/master/src/node.js). It keeps no file handle: each `slice` opens the path again. The probe showed what follows from this:

- **A rename mixes two files.** A program can replace a file by a rename while a caller reads it. The next `slice` then opens the new file, and hyparquet reads its bytes by the footer of the old one. In the probe, the read failed with `parquet unsupported page type: undefined`. Wrong rows with no error are possible in principle, but no probe produced them.
- **A read cannot be stopped.** hyparquet takes no `AbortSignal` for the read of a file. The probe gave it one, and the read ran to its end. A buffer that the caller writes can check a signal in `slice`.

In the same probe, an `AsyncBuffer` over one `FileHandle` read the old file correctly after the rename.

## Decision

`openParquet` opens the path one time. Every read of the footer and of the rows goes through that one `FileHandle`, until the caller disposes the `ParquetFile`. The buffer is in [`open-file.ts`](../../src/open-file.ts).

- **The `ParquetFile` owns the handle.** It is `AsyncDisposable`, and its dispose closes the handle. The caller writes `await using file = await openParquet(path)`. When the open is refused or stopped, `openParquet` closes the handle itself.
- **Each slice is positional reads of at most 1 GiB**, until the slice is full. Node.js refuses one read of 2 GiB, and a column chunk can be larger than that.
- **A slice that the file cannot fill is refused.** The file then lost bytes after it was opened. The read of the row group fails with `DamagedParquetError`.
- **A signal stops a slice** before its first read and after each read. The signal of `openParquet` applies to every later read, and the signal of `rows()` applies to that read only.
- **An error that is not about what the file holds passes unchanged.** This is an error of the file system, an error of the memory for the bytes, or the reason of a signal. The caller can thus tell it from damage.

## Considered Options

- **`asyncBufferFromFile` of hyparquet.** The caller has nothing to dispose. But a rename mixes the old footer with the new bytes, and in the probe it used more memory. A check of a signal around its `slice` stops a read, but each `slice` still opens the path again.
- **One read for each slice.** The two other copies of this buffer do this. A valid DuckDB file with a column chunk of more than 2 GiB then fails with a `RangeError` of Node.js. The first review of the codec found this, and the reads of at most 1 GiB fixed it.
- **A shared package for the buffer, now.** The buffer is a copy of the one in `@zukhruf/evals`, and offers-evals has a third. Backlog #8994 defers the extraction, so [copied-code.md](../copied-code.md) records the copy and its differences.

## Consequences

- A file that is replaced by a rename still reads as the old file. A caller that wants the new file opens the path again.
- The caller must dispose each file. An open file holds one file descriptor, also between two reads. After the dispose, a read of rows rejects with the `EBADF` error of the file system.
- The handle protects from a rename, not from a program that writes into the same file. A file that is cut short is refused as damaged. The codec has no check for bytes that change in place.
- A fix of the buffer goes into the three copies, until #8994 replaces them. The other two do not have the reads of at most 1 GiB yet.
- The codec has more code than a call of `asyncBufferFromFile`.

## Confirmation

The code and its tests came in one commit, `39b101830` (#10078).

- [`open.test.ts`](../../src/open.test.ts), "a file that is replaced by a rename while it is open still reads as the old file": it opens a file of 5,000 rows, renames another file over it, and gets the 5,000 old rows.
- `open.test.ts`, "a file that is cut short while it is open is an error", "a file reads on after one of its reads is stopped" and "a read of a file that is disposed rejects with the error of the file system".
- [`handles.test.ts`](../../src/handles.test.ts), "no open and no read leaves a handle behind": it counts the descriptors of the process. The count is one higher while the file is open. It is back at its start after an open that is refused, an open that is stopped, and a dispose.
- [`stopped.test.ts`](../../src/stopped.test.ts), "a read that is stopped before it starts asks the file system for nothing": 0 requests for a stopped read, and 1 for the next read of the same file.
- [`large.test.ts`](../../src/large.test.ts), "a column chunk of more than 2 GiB gives its rows": the last value is past 2 GiB.
- No test reaches the error of the memory for the bytes, because the memory that a process can have differs with the machine.

The probe also measured the peak memory (RSS) of a read of 1,500,000 rows, one row group at a time. The file had 1.55 GB, and the process had a heap of 256 MB. The machine was under load, so the times are rough and are not given here.

| Row groups                  | `asyncBufferFromFile` | One `FileHandle` |
| --------------------------- | --------------------- | ---------------- |
| 49 of 30,000 rows (30 MB)   | 336 to 360 MB         | 266 to 268 MB    |
| 13 of 122,880 rows (120 MB) | 586 to 629 MB         | 437 to 588 MB    |
