# An address is the parts of a login

Superseded in part on 2026-12-31 for the sign-in. `user` and `password` are no longer parts of the address: `signIn` holds them, or a token credential ([ADR 0005](./0005-a-login-signs-in-with-a-password-or-a-credential.md)). A connection string is still refused.

Status: Accepted 2026-12-24 (backlog #9891).

Decision-makers: Ezz chose, on 2026-12-24, that the connection string form goes ("Remove it").

`SqlServerDatabase` took the parts of a login, or an ADO.NET connection string (`Server=host,1433;Database=shop;User Id=u;Password=p`). The source of SQL Server needs the name of the database with no I/O, because its identity comes from the address ([ADR 0009 of the source](../../../../../sources/microsoft/sql-server/docs/adr/0009-the-identity-comes-from-the-address-and-discovery-checks-it-against-db-name.md)). The parts hold that name. A string must be parsed for it, so:

- the SDK imported mssql for its parser, against [ADR 0003](./0003-the-sdk-reads-through-sql-server-data-source-of-zukhruf-sql.md);
- a string can name no database, so `name` was `string | undefined`, and the source checked it at run time;
- a string cuts a value at its first `;` and removes its braces, so a password that holds them did not get to the server whole.

datahub, the one host that loads SQL Server, gives the parts. Only the tests and the docs of elt gave a string.

## Decision

`SqlServerDatabase` takes one form of address: `{ server, port?, database, user, password, trustServerCertificate? }`. `name` is `database`, a `string`. The login of elt-sqlserver is the same type, so its destination, its sync history, `readPassStatus` and `readDerivedStatus` take the parts only.

## Considered Options

- **The two forms, with a function of `@zukhruf/sql` that reads the name from a string** (#9416). The import of mssql goes, but the check at run time and the cut password stay, for a form that no host uses.
- **A parser of our own.** It is a second copy of the rules of mssql.

## Consequences

- An address with no `database` does not compile.
- A host that holds a connection string gives its parts instead.
- The package keeps `mssql` and `@types/mssql` in its `dependencies`: `@zukhruf/sql/mssql` loads them as peers.

## Confirmation

- `src/sql-server-database.test.ts`: "an address gives the server a password that holds a semicolon and braces whole, and trusts a self-signed certificate only when it says so", on a real SQL Server.
- `src/source-identity.test.ts` of the source: "a source whose address names its database in another letter case than DB_NAME() fails its discovery for a config reason…".
