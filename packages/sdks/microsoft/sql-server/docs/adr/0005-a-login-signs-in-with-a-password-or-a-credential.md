# A login signs in with a password or a credential

Status: Accepted 2026-12-31.

Decision-makers: Ezz chose, on 2026-12-31, that the clients accept a sign-in by identity as a breaking change ("yes with no backward compatability").

[ADR 0004](./0004-an-address-is-the-parts-of-a-login.md) made `user` and `password` required parts of an address. A host in Azure can have a managed identity, which signs in to Azure SQL with a token and has no password.

## Decision

`SqlServerDatabase` takes a `SqlServerLogin`: the address `{ server, port?, database, trustServerCertificate? }` and `signIn`, which is one of two:

- `{ kind: 'password', user, password }`;
- `{ kind: 'credential', credential }`, with a `TokenCredential` of `@azure/core-auth`. The SDK gives it to tedious as the authentication `token-credential`.

elt-sqlserver exports the same type. Its `sameDatabase` compares the address, and then the user of two passwords or the object of two credentials.

## Considered Options

- **`user`, `password` and `credential` as optional fields of one object.** A login with none of them, or with all of them, compiles.
- **The flat `user` and `password` stay beside `signIn`.** Two forms of one login stay alive.
- **A fixed access token.** It expires, so the host must refresh it. tedious asks a credential for a token at each new connection.
- **The SDK makes the credential, from a client id.** It then depends on `@azure/identity`, and decides for the host which identity signs in.
- **`sameDatabase` compares the JSON text of two logins, as before.** The text depends on the order of the keys, two different credentials can have one text, and a credential that refers to itself has none.

## Consequences

- A login with no sign-in, or with two, does not compile.
- Each host moves `user` and `password` into `signIn`.
- A login in a `const` needs the type `SqlServerLogin`, because TypeScript widens `kind` to `string` without it.
- Two credential objects of one identity count as two databases, so a host makes one credential and gives it to each login.

## Confirmation

- `src/sql-server-database.test.ts`: "a credential reaches the driver as the sign-in, and a server without Microsoft Entra ID refuses it", on a real SQL Server. No test signs in to a server with Microsoft Entra ID.
- `src/same-database.test.ts` of elt-sqlserver.
- tedious 20.6.0, `lib/connection.js`: `performSentLogin7WithFedAuth` calls `getToken` of the credential for each login.
