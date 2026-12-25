# sdk-parquet-files

A caller wants to read a folder of Parquet files that another program wrote, and to know when the files change. This SDK lists the files that globs match or that a manifest names, and unites their columns. It gives each file its partition values, from its folder names `key=value` or from the manifest. The words for the inside of one file, such as footer, footer digest and leaf, are in the [glossary of codec-parquet](../../../codecs/parquet/CONTEXT.md).

## Language

### The folder

**Root**:
The folder that a `ParquetFolder` reads, as an absolute path with no `..` part (`src/parquet-folder.ts`). The globs, the paths in a manifest and the path of each file of a listing are relative to it.
_Avoid_: Base path, directory

**Manifest**:
The list `files` of a `ParquetFolder`, which names each file with the values of its partition. It is the other form of a folder than globs, and a folder has one of the two (`src/parquet-folder.ts`). The log of Delta Lake is alike: "[Actual partition values for a file must be read from the transaction log](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#data-files)", and not from the folder names.
_Avoid_: Listing (that is what the SDK finds on the disk), transaction log (a manifest has no history)

**Listed file**:
A file that a manifest names, of the type `ListedParquetFile`: a path and its partition values (`src/listed-files.ts`). A manifest can name one path more than once, each time with other partition values. Each is then a listed file of its own (`src/manifest.test.ts`).
_Avoid_: Expected file (it says nothing of a manifest)

**Listing**:
The files of a folder at one moment, which `list()` of a `ParquetFolder` gives as a `ParquetListing`. It goes through symbolic links in both forms:

- With globs, it has each file that a glob matches, once, in the byte order of the paths (`src/listing.test.ts`).
- With a manifest, it has each listed file, in the order of the manifest, and no other file (`src/manifest.test.ts`).

_Avoid_: Scan (a listing opens no file), snapshot (the files can change after the listing)

**File id**:
The `id` of a file, which says which file of the listing it is: its path, then `:["key","value"]` for each partition value, with the keys sorted. A null value is `null` there. With no partition values, the id is the path alone. `byFile` of `columns()` has the columns of each file by this id (`src/parquet-folder-file.ts`, `src/manifest.test.ts`).
_Avoid_: Path (a manifest can name one path more than once), folder identity (that is of a folder)

**Walk**:
What `atOneMoment` of a `LinkedFileSystem` gives to its callback, to read the folders of one listing through symbolic links. Its type is `LinkedWalk`. It keeps each answer of the disk about a folder, so each call of `atOneMoment` makes a new walk (`src/linked-file-system.ts`, `src/linked-file-system.test.ts`, `src/manifest.test.ts`).
_Avoid_: Listing (that is the files that a walk finds), traversal, crawl

**Unavailable**:
Said of a folder that a listing cannot read whole, so a file that is not found is not proof that the file was deleted. The error is `ParquetFolderUnavailableError` (`src/parquet-folder-unavailable-error.ts`). The causes are:

- In both forms, the root is missing, refused or replaced during the listing, or an attached folder is replaced during it. A glob or the path of a listed file can also reach a refused folder or a link that leads to nothing.
- With globs, a glob reaches a name that is not UTF-8.
- With a manifest, nothing or a folder is at the path of a listed file. When this is the only cause, the error is the subclass `MissingListedFileError` (`src/manifest.test.ts`).

_Avoid_: Empty (with globs, an empty folder has a listing, with no files), missing (only one of the causes)

**Folder identity**:
A text that says which folder is at a path: its inode and its birth time (`src/folder-identity.ts`). It does not depend on the path or on the files in the folder (`src/listing.test.ts`). A listing gives it for the root as `identity`. When it is another one, another folder is in that place, such as the empty mount point of a disk that is not mounted (`src/disks.test.ts`).
_Avoid_: Fingerprint (that is of one file), version (that is of the files), inode (two disks can have the same one)

**Attached folder**:
A folder below the root that can go away while the root stays. `by` says what attaches it: `link` for a symbolic link that leads to the folder, or `device` for a folder on another device than the folder that holds it. A link to another device is a `link`. `attachedFolders` of a listing has only those that a glob goes into, or that the path of a listed file goes through, each with its folder identity (`src/linked-file-system.ts`, `src/manifest.test.ts`).
_Avoid_: Mount (a link is not a mount), external folder

### What tells of a change

**Fingerprint**:
A text for the content of one file and its partition values: its size, its modification time, its [footer digest](../../../codecs/parquet/CONTEXT.md) and each partition value. To give it, the SDK opens the file. When the partition values stay the same:

- A copy that keeps the modification time has the same fingerprint (`src/fingerprint.test.ts`, `src/manifest.test.ts`).
- A rewrite that keeps the size, the modification time and the footer also keeps it, even when a value in a row is another (`src/fingerprint.test.ts`).

Other partition values give another fingerprint, although nothing wrote the file. A manifest can give the file other values (`src/manifest.test.ts`). With globs, one more file that has other partition keys leaves every file with no partition values (`src/hive-partitions.ts`).

_Avoid_: Hash, checksum (each says that the rows are covered), version (that is of the whole folder)

**Version**:
The value of the gauge `ParquetFolderVersion` for the whole folder: the paths of its files and the stamp of each. To read it, the SDK opens no file. For an unavailable folder the value is `undefined`, so the version changes when the folder goes away and again when it is back (`src/parquet-folder-version.test.ts`). With a manifest, it is `undefined` also while one listed file is missing, and it does not change for a file that the manifest does not name (`src/manifest.test.ts`).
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
A name for which every file of a listing has a partition value. It is not a merged column (`src/merged-columns.test.ts`). `partitionKeys` of a listing gives the keys:

- With globs, a key is the name before the first `=` in a folder name `key=value`, as in the [Hive partitioning of DuckDB](https://duckdb.org/docs/stable/data/partitioning/hive_partitioning). A listing has partition keys only when every file has the same keys in the same order, and no path has a key twice. They come in the order of the path (`src/partitions.test.ts`).
- With a manifest, the keys are those of `partition` of each listed file, sorted. A manifest whose files have different keys is refused with a `TypeError` (`src/manifest.test.ts`).

_Avoid_: Partition column, primary key

**Partition value**:
What a file has for a partition key, the same for all its rows. It is a text or null, because nothing says its type:

- With globs, it is all the text after the first `=` of the folder name, with its `%XX` escapes decoded when their bytes are UTF-8. It is null for `__HIVE_DEFAULT_PARTITION__` (`src/hive-partitions.ts`).
- With a manifest, it is the text that the manifest gives, and never null. The folder names of the path give none (`src/listed-files.ts`, `src/manifest.test.ts`).

_Avoid_: Column value (the file does not store it as one)

**Clash**:
A partition key and a merged column have the same name, in the same case. A row can then have two values for that name. It is not an error: `clashes` of `columns()` lists the partition keys, and the caller decides which value a row gets (`src/partitions.test.ts`, `src/parquet-listing.ts`).
_Avoid_: Conflict (that is about two types, and is an error), duplicate column (one file with two columns of one name gives `RepeatedParquetColumnError`)
