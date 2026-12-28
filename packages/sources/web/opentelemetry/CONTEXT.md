# web OpenTelemetry

A host wants to see its web crawls in a backend such as Grafana. `WebInstrumentation` turns what the crawler and the web source publish on their diagnostics channels into OpenTelemetry signals. The words of the pass are in [elt OpenTelemetry](../../../opentelemetry/CONTEXT.md).

## Language

**Crawl span**:
The `elt.crawl` span of one crawl, from its start to its end. It is a child of the span that is active when the crawl starts: the pass span, when the host also registers `EltInstrumentation`.
_Avoid_: Job span

**Request span**:
The `elt.crawl.request` span of one URL of the frontier, timed by Got's timings of its HTTP exchange. It is a child of its crawl span.
_Avoid_: Fetch span

**Outcome**:
The answer of a request as OpenTelemetry's HTTP conventions name it: `http.response.status_code`, and `error.type` when the request got no answer or a 4xx or 5xx answer.
_Avoid_: Result, status class

**Frontier gauge**:
`elt.crawl.frontier.pending` and `elt.crawl.frontier.held`: the URLs that the frontiers of the open crawls hold now, the sum of the last request of each crawl that has not ended.
_Avoid_: Queue size, backlog

**Extraction span**:
The `elt.web.extract` span of one page: its reading and its extracting. It is a child of its crawl span.
_Avoid_: Parse span

**Milestone record**:
An INFO log record of the start or the end of a crawl, in the trace of its span.
_Avoid_: Event, progress line
