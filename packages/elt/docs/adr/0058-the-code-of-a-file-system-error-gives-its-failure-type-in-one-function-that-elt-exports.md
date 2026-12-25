# The code of a file-system error gives its failure type in one function that elt exports

Status: Accepted 2026-12-25 (backlog #10427).

Decision-makers: Ezz, on 2026-12-25 in a dialog, on two splits: that `@eltjs/elt` exports the function (the option "Yes (Recommended)" over "No"), and that the predicate of `@zukhruf/fs` is named `isPermissionError` (the option "isPermissionError (Recommended)" over "isDeniedFileError"). The elt session 0278e0c6 wrote these option names; they are not Ezz's own words. The session decided the rest from the leading tools that it read: a result that is a failure type or `undefined`, no transient codes, `EROFS` in the function of elt only, and no default in `Source.failureType`.

Each side names the failure type of the errors that it raises ([ADR 0012](./0012-every-failure-says-whose-it-is-to-fix.md), [ADR 0029](./0029-the-side-that-raised-a-failure-names-its-type.md)). When the system keeps a file or folder from the process, only a person can change that, so the type is `config`. Five places held this rule, and they did not have the same codes (#10427):

| Place                                | Codes that were `config`   | Every other file-system error                       |
| ------------------------------------ | -------------------------- | --------------------------------------------------- |
| `LocalFiles` of elt                  | `EACCES`, `EPERM`, `EROFS` | `system`                                            |
| `failureType` of elt-sqlite          | `EACCES`, `EPERM`, `EROFS` | `system`                                            |
| `failureType` of elt-parquet         | `EACCES`, `EPERM`, `EROFS` | `system`                                            |
| `OriginalFiles` of the local folders | `EACCES`, `EPERM`          | `transient` for `ENOENT`, else `system`             |
| `ParquetFilesSource`                 | `EACCES`, `EPERM`          | `transient` for `ENOENT`, else `Source.failureType` |

## Decision

elt exports one function that gives the failure type that the code of a file-system error gives alone:

```ts
function fileSystemFailureType(error: unknown): FailureType | undefined;
```

- It gives `config` for `EACCES` and `EPERM`, and for `EROFS`, a read-only file system. It gives `undefined` for every other error, and the side that asks then decides: `fileSystemFailureType(error) ?? 'system'`.
- **The fact and the rule have two owners.** Which codes are a permission error is a fact of the file system, so `isPermissionError` of `@zukhruf/fs` holds it. An SDK can use it, although an SDK knows no `FailureType`. That such an error is `config` is a rule of elt, which owns `FailureType`.
- **A side calls the function itself.** `Source.failureType` does not call it, because a code does not say whose file it is.

All five places call the function.

## Considered Options

- **Do not export the function.** Each side then calls `isPermissionError` and writes `'config'` itself. The rule stays in five places, and `EROFS` in three.
- **A function that gives a boolean.** A lookup that gives a type or nothing composes with `??`. The CDK of Airbyte also maps codes to types, in a table for HTTP: `DEFAULT_ERROR_MAPPING` gives `config_error` for `401` and `403`.
- **`EROFS` in `isPermissionError`.** Go, Python, .NET and chokidar do not have it in their sets. A read-only file system refuses the write of every process, not only of this one.
- **Transient codes, such as `ENOENT`.** None of the three writers called a code of the file system `transient`. In the two readers, `ENOENT` is a file that went away after the listing, and only the reader knows that.
- **A default in `Source.failureType`.** An `EACCES` from the start of a helper program is not a grant that the user can give. For the same reason, `DirectorySource` calls an `ENOENT` `transient` only for a path in its folders.

## Consequences

- No error changed its type in the three writers: `LocalFiles`, elt-sqlite and elt-parquet.
- **The two readers, `OriginalFiles` and `ParquetFilesSource`, now call `EROFS` `config`.** Before, it was `system`. They open files only to read, and [`open`](https://man7.org/linux/man-pages/man2/open.2.html) gives `EROFS` only when write access was requested, so no host is expected to see the change.
- A source that reads files itself must call the function in its own `failureType`. If it does not, a permission error with no class in `configErrors` is `system`.
- elt-parquet still has a declared copy of the classifier of elt-sqlite, now for the SQLite errors only ([ledger](../../../destinations/parquet/docs/copied-from-elt-sqlite.md)).

## Confirmation

- **The function** (c4d2d9fa9): [`file-system-failure-type.test.ts`](../../src/file-system-failure-type.test.ts) takes a real `EACCES`, `EROFS` and `ENOENT` from the system, and an `EPERM` made by hand. On 2026-12-25, on Linux with Node.js 26.15.0, its four tests passed and none was skipped. The `EROFS` test needs a read-only bind mount in a user namespace of Linux, and is skipped where there is none, such as on macOS. A mutant that knows only `EACCES` fails the `EPERM` test.
- **The callers** (c4d2d9fa9, 0413af875, 9ca6ad5e8, 136025437): tests with a file or folder that the process may not use expect `config` from [`LocalFiles`](../../../destinations/sqlite/src/stored-files.test.ts), [elt-parquet](../../../destinations/parquet/src/overwrite.test.ts), [`OriginalFiles`](../../../sources/local/directory/src/original-files.test.ts) and [`ParquetFilesSource`](../../../sources/parquet/files/src/parquet-files-source.test.ts). No test found reaches this branch in elt-sqlite's own classifier, and none gives a caller an `EROFS`.
- **The leading tools**, as the session read them: `syscall.Errno.Is` of Go, `PermissionError` of Python (PEP 3151) and `isPermissionError` of chokidar have `EACCES` and `EPERM`. .NET (`Interop.IOErrors.cs`, lines 140 to 142) also has `EBADF`. Airbyte has the types `system_error`, `config_error` and `transient_error` (`airbyte_protocol.yaml`, lines 307 to 313). dlt marks the class of an exception as terminal or transient (`dlt/common/exceptions.py`), as `configErrors` does with `config`. An error of the file system has only a code, so it needs a function.
