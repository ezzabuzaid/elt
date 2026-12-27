# A commit reads the owner of its target by its key

Status: Accepted 2026-12-27 (elt backlog #11491, finding 3). Decided from the measurements below and two rounds of an independent review. Ezz has not reviewed it.

The first commit of each load records the owner of its target in `_warehouse._elt_writers`, or checks it, in its own transaction. Two writers must never both own one target. The commit first deleted the owner of each target whose table is gone. That `DELETE` read every row with an update lock, so it waited for each row that another open commit held. When each load of an existing table also did this, a load waited for the first commit of every other load. On SQL Server 2025 in Docker, an unchanged load of 0.7 s took 6.3 s beside a first commit of 8 s, and 45 s beside a session that held the owner of another target for 45 s.

## Decision

A commit reads and writes only the owner of its own target. The primary key of `_elt_writers` on `target`, which is its clustered index, serves each read. `FORCESEEK` makes the plan use it, because a plan that scans a table of a few rows takes locks on other rows. The transaction is `READ COMMITTED` with row versions, where a plain read takes no lock, so the table hints give each read the isolation that it needs:

- **The target exists.** `REPEATABLEREAD` reads its owner with a shared lock on that key until the commit ends. A clear or a drop that releases the owner waits for the commit, so no other writer can own the target before the commit ends.
- **The target has no owner, or its table is gone.** `UPDLOCK, HOLDLOCK` (`SERIALIZABLE`) reads the key with an update lock, and an absent key with a lock on the range where it would be. The second of two commits that would both insert the owner waits for the first and then finds its owner, which refuses it. The primary key refuses a second row in all cases. The commit takes over the owner of a table that is gone after it has the lock.

A clear and a drop release the owner, so each one takes it before it touches a record or a row, and keeps it to its end. `holdOwner` reads the key with `UPDLOCK, HOLDLOCK`, then writes the row over itself, which makes the lock exclusive. The exclusive lock waits for each open commit that read the owner. With no owner, only the update lock on the range stays, which lets a load read the owner next to it. Before, a clear read the owner with a plain read: another writer could commit its first load after that read, and the clear then deleted its rows and its owner, while its checkpoint stayed. A clear ignores the owner of a table that is gone, as `prepare` does, and deletes its row.

The first commit of a load, a clear and a drop take their locks in one order:

1. the checkpoint, when the copy has one;
2. the number of the commit;
3. the owner of the target;
4. the record of the copy in `_elt_copies`;
5. the hidden target and the row of an open reload, the table, the reader view and the history.

A clear or a drop that finds no table takes its number back. Before, a clear took the rows and then the owner, and a drop took the record and then the owner. A full refresh, which no checkpoint fences, takes the owner first, so SQL Server stopped one of the two with error 1205.

Two commits of one writer share the lock on the owner, so the record of the copy has a lock of its own: `sp_getapplock` on the target, as the record of the checks has one on its connection ([ADR 0009](./0009-each-lock-is-an-application-lock-of-sql-server.md)). Without it, two connections that load one copy with no record yet both insert it, and one fails with error 2627.

## Considered Options

- **An update lock for each read.** A commit that inserts an owner keeps a lock on the next key of the index, in mode `RangeS-U`. An update lock on that key waits for it, so a load into an existing table would still wait for the commit that makes the table before it in the order of the names. A shared lock does not wait.
- **A plain read of the owner, as elt-postgresql does.** It reads a row version and takes no lock, so a clear could release the owner between the read and the end of the commit, and another writer could then own the target too.
- **The scan, with `READPAST`.** It skips the rows that other commits hold, but each commit still reads every owner to delete rows that nothing reads: `prepare` ignores the owner of a table that is gone, and the next writer of that target takes its row over.
- **An exclusive range lock for a clear, as one `UPDATE … WITH (HOLDLOCK)` takes.** With no owner it holds the next key in mode `RangeX-X`, so a clear waits for an open load into the next table, and that load for the clear.
- **`UPDLOCK, HOLDLOCK` on the record of the copy.** With no record it holds the next key of `_elt_copies`, whose load deletes and inserts its own record in each first commit. That load then waits for the commit that makes the table before it, which is the wait that this decision removes from `_elt_writers`.

## Consequences

- A load into an existing table does not wait on `_elt_writers` for a commit of another target. The same two measurements then gave 0.7 s and 0.7 s.
- It still waits in the system catalog for a commit that makes another table and is still open after its DDL. The check of the warehouse declaration reads the catalog when the load opens. Beside a first commit that stayed open for 10 s after its `CREATE VIEW`, a load of 0.7 s took 7.8 s, with this decision and without it (elt backlog #11630).
- Two commits that each make a table still wait for each other when no owner is between the two names. A clear or a drop of a target with no owner waits, and is waited for, in the same way. A commit that makes a table also waits for a clear or a drop of the next owner.
- The owner of a table that a host dropped stays in `_elt_writers` until a load of that target takes it over, or a clear of any copy of that target or a drop of its copy deletes it.
- A full refresh whose commit waits for a drop of its target then finds no table and fails its copy. The next run makes the table again.
- The one row of `_elt_epoch` is not in the order. A commit takes it with its number when the retention moves `min_valid`; a clear or a drop takes it last, when it expires the positions before it. So a clear beside the first commit of a full refresh of the same target can still stop with error 1205, when the retention moves for the commit and did not move for the clear. A probe that forced this case stopped the clear, on the writer before this decision too. A clear that takes the row with its number removes the case, but then the open of each load of the database waits until the clear has deleted its rows.

Sources: [table hints](https://learn.microsoft.com/sql/t-sql/queries/hints-transact-sql-table); [key-range locks](https://learn.microsoft.com/sql/relational-databases/sql-server-transaction-locking-and-row-versioning-guide#key-range-locking).
