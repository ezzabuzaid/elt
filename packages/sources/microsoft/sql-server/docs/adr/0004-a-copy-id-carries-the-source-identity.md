# A copy ID carries the source identity

Superseded in part on 2026-12-18 (#9334) for who writes the ID and where the identity comes from. `sqlServerCopies` is gone: each host writes the ID `<source identity>/<schema>.<table>` of each copy, and the identity is `sql-server:` and the name of the database that the address gives, which discovery checks against `DB_NAME()` ([ADR 0009](./0009-the-identity-comes-from-the-address-and-discovery-checks-it-against-db-name.md)).

`sqlServerCopies` named each copy by its stream, for example `dbo.orders`. Copy IDs must be different across a pipeline. Thus two SQL Server databases that each have a table with the same name could not be in one pipeline: it threw "Pipeline copy IDs must be distinct".

Thus the ID of each copy is `<source identity>/<schema>.<table>`, for example `sql-server:shop/dbo.orders`. The source identity is `sql-server:<database>`, from `SqlServerDatabase.name`. It names what the source reads, not where the server is. Thus a server that a host gets to through a different host name keeps its checkpoints.

## Considered Options

- **Name each copy by its stream.** Two databases with a table of the same name then cannot be in one pipeline.
- **Put the source identity before the stream name.** This option was selected.

## Consequences

- Two databases that each have a table with the same name load next to each other in one pipeline.
- The checkpoint store keeps a checkpoint by copy ID.

## Sources

- Commit 30852f46: the copy ID carries the source identity.
- Commit df71b90d, backlog #2804: a source's identity names what it reads, and SQL Server's identity is `sql-server:<database>`.
