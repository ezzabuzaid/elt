# The web crawl has its own instrumentation, and the pass keeps its own

Status: Accepted 2026-12-28 (backlog #11829).

Decision-makers: Ezz, on 2026-12-28, that the bridge is split by publisher ("Split it"), that the package is `@eltjs/web-opentelemetry` with the class `WebInstrumentation`, named after the web family, and that a host of crawls registers two instrumentations. The rest follows from the evidence below.

`@eltjs/elt-opentelemetry` turns three sets of channels into OpenTelemetry: `passChannels` of `@eltjs/elt`, `crawlChannels` of `@eltjs/sdk-web-crawler` and `pageChannels` of `@eltjs/source-web-pages`. So it depends on all three, the last of them private, and a host that has only SQL sources cannot install it to get the span of a pass.

## Decision

The package is split by publisher. `@eltjs/elt-opentelemetry` keeps what `passChannels` tell and depends only on `@eltjs/elt`. `@eltjs/web-opentelemetry` takes what `crawlChannels` and `pageChannels` tell, with the crawl dashboard. Neither depends on the other: the span of a pass is the active context of its pass, so the span of a crawl takes it as its parent from the active context.

## Considered Options

- **One package that finds the channels by name and imports no publisher**, as `@opentelemetry/instrumentation-undici` and `@crawlee/otel` do. A message of elt is an exported class that a subscriber narrows with `instanceof` (Ezz, 2026-11-02), which needs the publisher at run time.
- **Release the private web packages**, so that the one bridge can be released. A SQL host then installs a crawler, jsdom and got to trace a pass.
- **One package for the crawler and one for the web source.** The span of an extraction is a child of the span of its crawl, and a crawl hands its pages to the source through an iterator, so no active context carries that link: the two need one map of the open crawls.
- **One instrumentation for each publisher that a host can install alone**, as OpenTelemetry's contrib packages, its Go packages (`otelhttp`) and its .NET packages (`OpenTelemetry.Instrumentation.SqlClient`) are. This option was selected.

## Consequences

- A host of crawls registers two instrumentations where it registered one. With only this one, the span of a crawl has no pass above it.
- This package stays private while `@eltjs/source-web-pages` is; `@eltjs/elt-opentelemetry` can be released.
- The instrumentation scope of the crawl's signals changes. No name of a span, a metric or an attribute changes.
- `infra` mounts the dashboard from this package.
