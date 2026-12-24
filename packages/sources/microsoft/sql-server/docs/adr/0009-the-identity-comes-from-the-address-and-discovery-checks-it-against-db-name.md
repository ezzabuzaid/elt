# The identity comes from the address, and discovery checks it against DB_NAME()

Superseded in part on 2026-12-24 (#9891) for an address that is a connection string. An address is always the parts of a login, so it always gives a `database`, and the source has no check for an address that names none ([ADR 0004 of the SDK](../../../../../sdks/microsoft/sql-server/docs/adr/0004-an-address-is-the-parts-of-a-login.md)). The identity still comes from the address, and discovery still checks it against `DB_NAME()`.

Status: Accepted 2026-12-18 (backlog #9334, #9318).

Decision-makers: Ezz chose, on 2026-12-18, on two splits that the evidence did not decide: that the identity comes from the address and discovery checks it ("Address, checked"), not from discovery; that each host writes the ID of its copies ("Host writes it"), not elt's binding; and that `sqlServerCopies`, a wrapper of `new Copy`, goes ("if this is wrapper function, remove it using remove code skill"). The elt session "elt #9318 staged copy binding" chose the rest from the evidence below.

elt's pipeline discovers each source at the start of each run ([ADR 0048 of elt](../../../../elt/docs/adr/0048-a-copy-names-its-stream-and-the-pipeline-discovers-each-source-at-the-start-of-each-run-within-a-limit.md)), so a host can declare its copies with no I/O. A `SqlServerSource` could be made only by the static `SqlServerSource.discover(database, { schemas, signal })`, which connected. Its identity was `sql-server:` and `DB_NAME()`, read after it connected, and every copy ID is `<source identity>/<schema>.<table>` ([ADR 0004](./0004-a-copy-id-carries-the-source-identity.md)).

elt reads a source's `identity` as soon as the source exists: each sync history records it when an attempt begins, also the attempt that records a failed discovery, and it is part of each copy's checkpoint stream and writer (`packages/elt/src/core/source.ts`, `configured-copy.ts`, `copy.ts`). A source made with no I/O cannot read `DB_NAME()`. The address does not always give the name either: a connection string can name no database, and SQL Server finds a database whatever the letter case of its name, so an address can name it in a case that `DB_NAME()` does not give. An identity taken from such an address would give each copy a new ID, and its copy would start over.

## Decision

`new SqlServerSource(database)` does no I/O. Its identity is `sql-server:` and `database.name`, the name that the address gives: `database` of the parts, or `Database=` (`Initial Catalog=`) of a connection string, as the parser of mssql reads it (`SqlServerDatabase.name` of the SDK). It refuses an address that names no database.

- `discover({ signal })` connects and checks that `DB_NAME()` gives the name of the address, letter case included. When it does not, discovery fails with `SqlServerDatabaseNameError`, a `config` failure, before it reads: no copy ID changes in silence, and the user gives the address the name that `DB_NAME()` gives. Then discovery lists the readable tables, as the static method did.
- The source keeps what its last discovery found. Before the first discovery its catalog is empty, so `validate` refuses each configuration.
- The static `discover`, its `schemas` option, the `streams` getter and `sqlServerCopies` go. A host declares each copy in plain sight, `new Copy({ name: 'dbo.orders' }, target, { id: `${source.identity}/dbo.orders`, … })`.

## Considered Options

- **The identity comes with discovery.** Every ID stays the same with no host change, but elt's identity of a source becomes state of a run, and a failed discovery has no identity for its record.
- **The identity from the address, with no check.** An address that names the database in another case than `DB_NAME()` gives every copy a new ID in silence.
- **elt's binding gives the ID of a copy from its stream.** The host then writes no ID, but each reader of `copy.id` before the binding, such as the check that IDs are distinct, sees none.

## Consequences

- A host whose address names its database as `DB_NAME()` does keeps every copy ID.
- A host whose address names it in another case, or names none, gets an error at the start of the run or when it makes the source, and fixes its address once.
- A host that copied every table with `sqlServerCopies` lists its tables.

## Confirmation

- `src/sql-server-source.test.ts`: "a source's identity is sql-server: and the name of the database that DB_NAME() gives…" passed on the static discovery before this change and passes on `new SqlServerSource` before and after its discovery.
- `src/source-identity.test.ts`: "a source whose address names no database is refused…" and "a source whose address names its database in another letter case than DB_NAME() fails its discovery for a config reason…", on a real SQL Server. write-test's `mutate.mjs` breaks `sql-server-source.ts` three ways, and each break fails a test (CAUGHT): no check of `DB_NAME()`, a source made from an address that names no database, and a check that ignores letter case.
