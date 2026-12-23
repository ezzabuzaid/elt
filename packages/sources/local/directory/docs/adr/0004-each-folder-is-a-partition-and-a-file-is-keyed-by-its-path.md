# Each folder is a partition, and a file is keyed by its path

Amended on 2026-12-23 (#7168): each spelling of a path, such as one with a slash at the end, is one folder. The constructor does no I/O, so it does not see that a symbolic link in `directories` leads to another folder of the list: each file then has two rows.

Status: Accepted 2026-12-22 (backlog #7168).

Decision-makers: the elt session of #7168.

A user chooses several folders and wants one table. A target has one writer (elt ADR 0008), so one source for each folder cannot fill one table. A key must be an identity that the upstream enforces (elt ADR 0022).

## Decision

One `DirectorySource` takes the list of folders. The stream `files` has the partition key `directory` and the primary key `directory`, `path`. A folder that fails does not stop the others. The constructor refuses a folder that is in another one, since its files would have two rows.

## Considered Options

- **The inode as the key.** It would keep the row of a file that moves, but the system gives the inode of a deleted file to a new one.
- **The hash of the content as the key.** Two equal files would be one row, and each pass would have to read every changed file before it knows the key.
- **Several streams, each with its own globs, as Airbyte has.** One stream with a `path` column answers the same questions with a `WHERE`. A host that needs two tables makes two sources.

## Consequences

- A file that moves is a deletion and a new row. A copy that stores the bytes keeps the stored file, since its name is the hash of the content.
- On Linux a name can be bytes that are not UTF-8. Two such names read as one text, so the source reports them as unread entries. macOS refuses such a name.
- The `path` keeps the name as the system gives it, with no Unicode normalization.
