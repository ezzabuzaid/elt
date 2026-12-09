# Code copied from the hop of source-microsoft-sql-server

A test of this package must see what a query does when SQL Server never acknowledges its cancel. The SQL Server of the tests always acknowledges one, so the test puts a TCP hop between the driver and the server: a `Server` of `@zukhruf/net` whose connections a `Proxy` of `@zukhruf/chaos` forwards, with a `StallAfter` that stops forwarding what the server sends. `@zukhruf/chaos` owns the hop's faults. One test needs to know which socket the hop accepted, and `@eltjs/source-microsoft-sql-server` already has a handler that records each accepted socket for its tests: `recordAccepts` in `sql-server-source.test.ts`. This package keeps its own copy in `sql-server-request.test.ts`, because packages export no shared test modules (AGENTS.md).

The reason is the Rule of Three. It counts places, not packages. Code that a second place needs is copied, and it is extracted only when a third place needs it. The count says when, never the shape: the shared code is designed from the leading tools and the copies are forced onto it. When a third test file needs to record what a hop accepted, the shared parts move to one place (backlog #5655). Until then, a fix in one copy is made in the other copy too, and the commit names both files. This note is the input for that step.

Paths on the left are in `packages/sources/microsoft/sql-server/src`. Paths on the right are in `packages/sdks/microsoft/sql-server/src`.

## Copied without a change

These rules are the same in both copies:

- The handler that the hop's `Server` serves keeps each socket that it accepts, in the order of the accepts, and then hands it to the proxy's `forward`.
- What the client received through the hop is the accepted socket's `bytesWritten`. Node's `net.Socket` keeps it after the socket closed.

## Copied with changes

**`sql-server-source.test.ts` `recordAccepts` → the handler of the gauge test in `sql-server-request.test.ts`.**

- Not copied: the `connection` event that `recordAccepts` emits at each accept.
  Why: no test of this package waits for a connection; the gauge test reads the bytes of the session's pooled connection after the session opened.
- Written inline in the one test that uses it, not as a function.
  Why: only one test of this file records what the hop accepted.
