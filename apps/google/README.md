# google

The host of the Google sources. It loads Google Search Console and Google Health into the Postgres warehouse of [infra](../../infra/README.md) in one pass, and then stops.

```sh
npx nx run infra:up       # start the warehouse
npx nx run google:start   # build, then run src/main.ts
```

## What it does

`src/main.ts` is one entry, with no exports.

- It reads `GOOGLE_OAUTH_CLIENT_ID` and `GOOGLE_OAUTH_CLIENT_SECRET`, the Desktop OAuth client of a project with `searchconsole.googleapis.com` and `health.googleapis.com` turned on.
- It opens the stored grants with `googleSession`, in `$XDG_CONFIG_HOME/elt`, or `~/.config/elt`. A grant that is missing opens a browser for consent.
- At start it applies `warehouse`, the declaration of elt-postgresql, with `rows: 'replace'`: a stale table is made again, empty, because the app can load its rows again. The declaration holds the tables of the sync history and of the numbering and the views of `marts`, `marts.catalog` too.
- It runs one `Pipeline` with a `PostgresSyncHistory`, whose install only checks the declaration before the pass, and throws `SchemaDriftError` when an object is missing or stale.
- The connection `google-search-console` reads a `SearchConsoleSource` for `sc-domain:ezz.sh`. It has one incremental `append_dedup` copy of each of its ten streams, with the id `search-console:<stream>`. Each copy names the reader view `marts.search_console_<snake_stream>`, over the raw table `_warehouse.raw_search_console_<snake_stream>`.
- The connection `google-health` reads a `GoogleHealthSource`. It has one `full_refresh` `overwrite` copy of each stream, with the id `health:<stream>`. Each copy names the reader view `marts.health_<snake_stream>`, over the raw table `_warehouse.raw_health_<snake_stream>`.
- Both connections write one `PostgresDestination` and keep their checkpoints in `_warehouse.zukhruf_checkpoints`, which the destination's checkpoint store makes at its first operation; the copy ids differ across the two.
- The app catches no error. A missing variable, a refused grant or a `PipelineError` stops the app, and Node writes the error and exits with status 1.

The coverage of each source is in its `coverage(stream)`. See [Search Console](../../packages/sources/google/search-console/README.md) and [Google Health](../../packages/sources/google/health/README.md).

## Test

```sh
npx nx run google:test          # the app without an OAuth client
npx nx run google:test-network  # the app against the real Google APIs and the warehouse
```

`test-network` runs the built app once. It is a target of its own because a whole Google Health history takes about five minutes, longer than the limit of `test`.

- It needs the warehouse. If no warehouse is on `127.0.0.1:55432`, the test skips and tells you to run `npx nx run infra:up`.
- It needs a usable grant in `$XDG_CONFIG_HOME/elt` or `~/.config/elt`. The test cannot give consent. If the app must ask for consent, the test skips and tells you to run `npx nx run google:start` one time and give consent in the browser.
