# The pipeline orders its derived datasets by what they read

Status: Accepted 2026-12-26 (backlog #9248, step 2). Extended the same day with Postgres (step 2b) and SQL Server (step 2c). Extended 2026-12-28 by [ADR 0065](./0065-the-pipeline-records-what-each-derived-dataset-is-made-from.md): a `known` answer also names the other relations that the dataset reads, and a dataset that could not tell is asked again at its turn.

Decision-makers: Ezz approved the design on 2026-12-26, in three steps. This is the second one, with SQLite as the first store that tells what a view reads.

The pipeline refreshed its derived datasets in the order of the list ([ADR 0002](./0002-a-run-refreshes-its-derived-data-also-when-copies-failed.md)). A host had to write a right order by hand, and a wrong one was not always an error. With three computed datasets, each with a view that the next one reads, a list in reverse failed the first run with `no such table`. Once each relation was there, a run left the last dataset with the row of an earlier run, while its status said `current`.

## Decision

**A dataset tells where it writes and what it reads.** `DerivedDataset` has two more abstract members:

```ts
abstract readonly into: Destinations<Target>[Engine];

abstract reads(options: {
  readonly among: readonly DerivedDataset<Target>[];
  readonly signal?: AbortSignal;
}): Promise<Reads<Target>>;

type Reads<Target> =
  | { readonly kind: 'known'; readonly datasets: readonly DerivedDataset<Target>[] }
  | { readonly kind: 'missing'; readonly maker: DerivedDataset<Target> | undefined }
  | { readonly kind: 'unknown' };
```

- **A relation is a name in a store.** Two files can each hold a `notes`. So a read matches a dataset of `among` when that dataset writes the store that the reader reads, and one of its `relations` has the same name there. Each destination package tells both: elt-sqlite compares the path of the file (`sameFile`), elt-postgresql the connection URL and elt-sqlserver the login (`sameDatabase`). The core compares no stores and no names. A table that a copy, another pipeline or the host made is no dataset, whatever name a dataset of another store has.
- A `ComputedDataset` and the kinds of `@eltjs/vectorizer` answer from their declaration, with no I/O. A `ComputedDataset` reads each `View` of its `from` in the store of that view, which can be another one than its own.
- A `View` of elt-sqlite asks SQLite. On a read-only connection, a TEMP table takes the place of each relation that a dataset of `among` makes in the file of the view. SQLite resolves a bare name to the TEMP table first, so it does not go on to what a stored view of that name reads. Then the view prepares its SQL with an authorizer that hears each read. The TEMP table of a relation that a `View` or a `ComputedDataset` makes has the columns that its declaration gives, so the relation need not be in the file (for a `ComputedDataset` since 2026-12-31, #11357). Any other relation has the columns that the file holds.
- SQLite also reports what each stored view below the SQL reads, with that view as the reader. The view leaves out the reads whose reader is a relation of `among`, because it reads that relation and not what is below it. Every other read counts, so a read through a stored view that the pipeline does not declare counts, and so does `main.<name>` in a CTE.
- A relation whose columns SQLite cannot read or name has no TEMP table, such as a stored view over a table that was dropped, or a view with a NUL in the name of a column. That is no fault of the view that asks.
- SQLite reports a CTE of which no column is read in the same way as `count(*)` of a TEMP table. So such a CTE with the name of a dataset is a link too many.
- A `View` of elt-postgresql asks Postgres. It makes its SQL as a TEMP view in a transaction that it takes back, with the `search_path` of a publication, and reads the relations of that view from `pg_depend`. Postgres resolves the names itself and gives the direct relations only, so no CTE is a read. Below a view that no dataset of `among` makes, the question goes on to what that view reads, as in elt-sqlite. It needs each relation in the database. When one is not there, the error `42P01` names the first one, and the answer is `missing`. When only a column is not there, the answer is `unknown`. It is `unknown` too when the view calls a function of the host or of an extension, because Postgres keeps the function and not the tables that it reads. So it is when the view reads a foreign table, or a table with row level security, whose policies can read another table. A function that is declared `IMMUTABLE` does not count, since [Postgres asks](https://www.postgresql.org/docs/current/sql-createfunction.html) that it does no database lookup.
- A question to Postgres locks the relations of the SQL as a reader does. It waits at most 250 ms for all of its locks, and then gives `unknown`. So a load that changes a table does not wait longer than that for it, and the load is not the one that Postgres ends for a deadlock, which it looks for after a second. A question that fails in any other way is `unknown` too: the refresh meets the same error, and it fails the view alone and names it. After a question that could not reach the database, no view asks that database again until a refresh of a view reached it. Else each question would wait for the timeout of the connection.
- A `View` of elt-sqlserver asks SQL Server. One batch makes its SQL as a view of `marts` with a name of its own, reads the direct references of that view from `sys.dm_sql_referenced_entities`, and rolls back. `sys.sql_expression_dependencies` would need two more grants, and it gives no rows and no error when `VIEW DEFINITION` is missing. Below a view or a T-SQL function that no dataset of `among` makes, the question goes on to what its text reads. When a relation is not there, the error 208 names the first one, and the answer is `missing`. The answer is `unknown` when a reference is neither a table nor a view or function whose text the login can see: a synonym, an object of another database, a CLR function, an encrypted text, a method of an `xml` column. A table that reads more than its rows is `unknown` too: an external table, and one with a security policy or with a computed column whose function reads data. So is a bare name that finds a table of `dbo` while a dataset of that name is not made yet, because SQL Server looks in `marts` first, and the name means the dataset from then on. It is also `unknown` when a column is not there.
- A question to SQL Server waits for no lock (`SET LOCK_TIMEOUT 0`), and it gives `unknown` when it meets one. A session that never waits is in no deadlock. In a probe with four sessions that asked without a pause, a wait of 250 ms for each lock made a load the victim of a deadlock 22 times in 36 loads, and no wait made it one 0 times in 180. An outage counts as in elt-postgresql.

**The graph is an object of its own.** `DerivedGraph` (`src/core/derived-graph.ts`) holds the declared datasets and what each one reads. A composite is one node, and it reads what its members read outside it. The graph holds no state of a run: `DerivedRefreshes` keeps the failures, the retries and the keys that it tried. A composite tells in part while one of its members cannot tell, such as a view over a table that the composite makes at its first refresh, in a store that needs the table there.

**What a dataset reads is inferred**, because it comes from what a store says about SQL. So it can hold a link too many or a link too few. The rule that every other rule here keeps:

> A list in a right order refreshes no dataset before one that it really reads, whatever links too many the datasets tell, and whichever of them cannot tell.

So neither a link too many nor a dataset that cannot tell costs a host anything that worked with the order of the list. A link too few in a `known` answer can cost it: the dataset is then ready before the one that it reads, while that one cannot tell or waits. So a dataset that knows that its answer can lack a link gives `unknown`, and the limits below name each link that a store loses with no sign of it.

**The next dataset** to refresh is:

1. the first one of the list whose reads are known and all refreshed;
2. else the same, once those that could not tell were asked again;
3. else the first one of the list. In a list in a right order, all that the first one really reads has refreshed. No other one that cannot tell goes before it, since it can really read the first one and not tell it.

Rules 1 and 2 are safe in a right list too: what a dataset told, when it told all, holds all that it really reads.

**A circle is not refused.** The links of a false circle cost nothing, by rule 3. A real circle fails when the store refuses it, as SQL that is wrong in another way does: `no such table: b`, or `view a is circularly defined` once the file holds both views. When the first one of rule 3 waits for a circle, its `DerivedDatasetError` names the circle too: `Derived dataset a failed: no such table: b. The datasets read each other in a circle: a -> b -> a`. Its `cause` stays the error of the store. The other datasets still refresh ([ADR 0031](./0031-a-dataset-failure-fails-only-its-dataset-and-a-watch-gives-it-beside-its-passes.md)).

**A dataset is asked again only when the answer can be another one:**

- `known` is kept while the process runs.
- `missing` with a `maker` is a read of the maker. The dataset is asked again once the maker refreshed.
- `missing` with no maker is asked once in an order. No refresh of a dataset makes the relation, such as a table that no copy loaded yet.
- `unknown` is asked again once in an order, when no dataset is ready and another one refreshed since.

So the questions of an order grow with the datasets and not with their square. 40 datasets that all miss a table that nothing loads are 40 questions, 40 that never can tell are 79, and 20 that never can tell with 20 that each read one of them are 59. A stop of the run or the watch ends the order before the next question, and also in a question, whatever error `reads` rejects with. A turn of the event loop comes before each one, because SQLite answers in the turn that asks it.

A dataset that failed, or that a commit refresh passes over, counts as refreshed for the order. The datasets that told that they read a failed one are given in their place too, and are skipped there ([ADR 0061](./0061-a-dataset-that-reads-a-failed-one-is-skipped-and-keeps-its-data.md)).

## Precedents

- **A graph with no state of a run, and another object for the run:** dbt (`Linker` and `GraphQueue`), SQLMesh (`DAG` and `ConcurrentDAGExecutor`), Dagster (`AssetGraph` and `ActiveExecution`) and Spark Declarative Pipelines (`DataflowGraph` and `TriggeredGraphExecution`).
- **Ask again for what does not resolve yet:** a flow of Spark that reads a dataset that is not resolved is resolved again later, and the order in which the flows resolve is the order of the graph.
- **A tie goes to the declared order:** Bruin starts the first asset of its list whose inputs ended. dbt, SQLMesh and Dagster sort a tie by name.
- **A circle of inferred links does not stop a pipeline:** Bruin infers links from SQL and leaves out, with no error, each one that is part of a circle, so that a pipeline that loaded before still loads (`pkg/pipeline/sql_dependencies.go`). dbt and SQLMesh refuse a circle, but their links are declared (`ref()`) or parsed exactly.
- **One node for a declaration that makes many relations:** an asset definition of Dagster with many outputs runs and fails as one.

## Considered Options

- **A SQL parser**, as SQLMesh has. `@polyglot-sql/sdk` 0.14.12 was right for 72 of 73 real views, and it refused the other one, which has `NOT GLOB`. The TEMP tables were right for all 73, because SQLite itself resolves the names.
- **Inputs that the author lists**, as `ref()` of dbt. The hosts have 43 views, and a list can differ from the SQL.
- **The authorizer with no TEMP tables.** SQLite then goes on to what the stored views below the SQL read, and it names a CTE as the reader in the same way as a view. So a CTE with the name of another dataset would hide what it reads by a bare name.
- **An order that the pipeline finds once, before the copies read**, as dbt does. On a new store the tables are not there yet, so SQLite cannot compile the SQL.

## Consequences

- Where the store tells what each dataset reads, the order of the list no longer decides whether data is right. It decides only between datasets that are ready.
- A list in a right order, whose datasets all tell exactly, refreshes in the order of the list.
- A dataset that cannot tell comes after each dataset that can tell and is ready. So a `View` over a synonym of SQL Server refreshes after a computed dataset that reads only tables, also when the view is first in the list.
- **Limit: what elt cannot see in elt-sqlite.** A link is lost in the cases below. The list then decides the order, except while a dataset before the two cannot tell: the view can then refresh before the dataset that it reads.
  - a CTE with the name of a dataset that reads `main.<other>`. SQLite reports the read as one of a stored view of that name;
  - SQL that reads no column of `main.<view>`, such as `SELECT count(*) FROM main.<view>`. SQLite reports the tables below the view and not the view;
  - a column written with its schema over a bare name, such as `SELECT main.a.id FROM a`. The TEMP table takes the bare name, so SQLite finds no such column and the view never can tell;
  - a stored view that the pipeline does not declare and that has a CTE with the name of a dataset, or that reads no column of a `View`, also with bare names;
  - a stored view that the pipeline does not declare and that the host replaces while the process runs. The pipeline keeps the known answer.
- **Limit: what elt cannot see in elt-postgresql.** A link is lost in the same way in these cases:
  - a table that is read by a function that is declared `IMMUTABLE` in spite of that, by the function of an operator, a cast or an aggregate of the host, or by a function of Postgres that takes SQL as a text, such as `query_to_xml`;
  - a stored view that the pipeline does not declare and that the host replaces while the process runs. The pipeline keeps the known answer.
- **Limit: what elt cannot see in elt-sqlserver.** A link is lost in the same way in these cases:
  - a table that the SQL names only in a text, such as `OPENQUERY` or `OBJECT_ID('marts.notes')`;
  - a table that a security policy reads, when the login of the pipeline does not see the policy;
  - a stored view or a function that the pipeline does not declare and that the host replaces while the process runs. The pipeline keeps the known answer.
- **Limit: a view of Postgres or SQL Server that cannot tell now.** While a load changes a relation of the SQL, while a column is not there yet, and in the first refreshes after an outage that began before the view told, a view gives `unknown`. The rules above then hold, and a list in a wrong order can fail once.
- **Limit: stores that differ in how they are named.** Two connection URLs or two logins of one database, or two paths of one file through a link, count as two stores, so a read across them gives no order.
- **Limit: a list in a wrong order beside datasets that cannot tell.** Such a list worked before only by luck, and here it can still fail once: a dataset that cannot tell refreshes before what it reads when it is the first one of the list. The next refresh finds what the first one made. A composite whose own view reads a table that the composite makes cannot tell all before its first refresh in elt-postgresql and elt-sqlserver, so a list of such composites needs a right order there for the first run of a new store. elt-sqlite takes the columns of a `ComputedDataset` from its declaration, so there it holds only for a table of another kind of dataset, such as the keyword index of the vectorizer.
- The tests of these rules are in `packages/destinations/sqlite/src/derived-order.test.ts`, `packages/destinations/postgresql/src/derived-order.test.ts`, `packages/destinations/sqlserver/src/derived-order.test.ts` and `packages/elt/src/index.test.ts`, which runs random graphs with links too many against the rule.
