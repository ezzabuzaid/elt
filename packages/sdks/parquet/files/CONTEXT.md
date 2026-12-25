# sdk-parquet-files

A caller wants to read a folder of Parquet files that another program wrote, and to know when the files change. This SDK lists the files, unites their columns and says what each folder name `key=value` gives. The words for the inside of one file, such as footer, footer digest and leaf, are in the [glossary of codec-parquet](../../../codecs/parquet/CONTEXT.md).

## Language

### The folder

**Root**:
The folder that a `ParquetFolder` reads, as an absolute path with no `..` part (`src/parquet-folder.ts`). The globs and the path of each file are relative to it.
_Avoid_: Base path, directory

**Listing**:
The files of a folder at one moment: each file that a glob matches, once, in the byte order of the paths. A listing goes through symbolic links. `list()` of a `ParquetFolder` gives it as a `ParquetListing` (`src/listing.test.ts`).
_Avoid_: Scan (a listing opens no file), snapshot (the files can change after the listing)

**Unavailable**:
Said of a folder that a listing cannot read whole, so a file that is not found is not proof that the file was deleted. The root can be missing, refused or replaced during the listing. A glob can also reach a refused folder, a link that leads to nothing, or a name that is not UTF-8. The error is `ParquetFolderUnavailableError` (`src/parquet-folder-unavailable-error.ts`).
_Avoid_: Empty (an empty folder has a listing, with no files), missing (only one of the causes)

**Folder identity**:
A text that says which folder is at a path: its inode and its birth time (`src/folder-identity.ts`). It does not depend on the path or on the files in the folder (`src/listing.test.ts`). A listing gives it for the root as `identity`. When it is another one, another folder is in that place, such as the empty mount point of a disk that is not mounted (`src/disks.test.ts`).
_Avoid_: Fingerprint (that is of one file), version (that is of the files), inode (two disks can have the same one)

**Attached folder**:
A folder below the root that can go away while the root stays. `by` says what attaches it: `link` for a symbolic link that leads to the folder, or `device` for a folder on another device than the folder that holds it. A link to another device is a `link`. `attachedFolders` of a listing has only those that a glob goes into, each with its folder identity (`src/linked-file-system.ts`).
_Avoid_: Mount (a link is not a mount), external folder

### What tells of a change

**Fingerprint**:
A text for the content of one file: its size, its modification time and its [footer digest](../../../codecs/parquet/CONTEXT.md). To give it, the SDK opens the file. A copy that keeps the modification time has the same fingerprint. A rewrite that keeps the size, the modification time and the footer also keeps it, even when a value is another (`src/fingerprint.test.ts`).
_Avoid_: Hash, checksum (each says that the rows are covered), version (that is of the whole folder)

**Version**:
The value of the gauge `ParquetFolderVersion` for the whole folder: the paths of its files and the stamp of each. To read it, the SDK opens no file. For an unavailable folder the value is `unavailable`, so the version changes when the folder goes away and again when it is back (`src/parquet-folder-version.test.ts`).
_Avoid_: Fingerprint (that is of one file), folder identity (that stays when the files change)

### The columns of many files

**Merged column**:
One column for all the files, which unites their columns of the same name. Its type is the narrowest one that holds every value of each file's type. It is nullable when a file does not have the column. Each file keeps its own type in `byFile`, and the rows of the file have that type (`src/merged-columns.test.ts`).
_Avoid_: Common column (one file is enough to give a merged column)

**Conflict**:
Two files give one column, or a value inside it, two types, and no type holds every value of both. For example, a signed integer and an unsigned integer of 64 bits conflict. It is an error, `ParquetColumnConflictError`, which names the column, the two types and their files (`src/merged-fields.ts`, `src/merged-columns.test.ts`).
_Avoid_: Clash (that is about a partition key, and is no error), type mismatch (two types that differ can have a type that holds both)

### Partitions

**Partition key**:
The name before the first `=` in a folder name `key=value`, as in the [Hive partitioning of DuckDB](https://duckdb.org/docs/stable/data/partitioning/hive_partitioning). A listing has partition keys only when every file has the same keys in the same order, and no path has a key twice. It is not a merged column (`src/partitions.test.ts`, `src/merged-columns.test.ts`).
_Avoid_: Partition column, primary key

**Partition value**:
What a file has for a partition key: all the text after the first `=` of the folder name, with its `%XX` escapes decoded when their bytes are UTF-8. It is always text, because the path does not say a type. It is null for `__HIVE_DEFAULT_PARTITION__` (`src/hive-partitions.ts`).
_Avoid_: Column value (the file does not store it as one)

**Clash**:
A partition key and a merged column have the same name, in the same case. A row can then have two values for that name. It is not an error: `clashes` of `columns()` lists the partition keys, and the caller decides which value a row gets (`src/partitions.test.ts`, `src/parquet-listing.ts`).
_Avoid_: Conflict (that is about two types, and is an error), duplicate column (one file with two columns of one name gives `RepeatedParquetColumnError`)
