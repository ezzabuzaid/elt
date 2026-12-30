# elt OpenTelemetry

A host wants to see its passes in a backend such as Grafana. The bridge turns what they publish on their diagnostics channels into OpenTelemetry signals. The words of the crawl's signals are in [web OpenTelemetry](../sources/web/opentelemetry/CONTEXT.md). This glossary gives the words that the README and the decisions use.

## Language

**Bridge**:
`EltInstrumentation`, an OpenTelemetry instrumentation that subscribes to the channels of the passes and makes spans, metrics and log records. A host gives it to its SDK ([ADR 0001](./docs/adr/0001-elt-publishes-on-channels-and-one-bridge-makes-opentelemetry.md)).
_Avoid_: Exporter, adapter, logger

**Pass span**:
The `elt.pass` span of one pass of one connection, from its start to its end. A connection that made no pass, such as one that its validation stopped, has a pass span of no length with an error status.
_Avoid_: Sync span, run span

**Milestone record**:
A log record of the start or the end of a pass, in the trace of its span. Its end is an INFO record when the pass succeeded or was cancelled. After a failure, the record is a WARN when the failure is transient, and an ERROR when it is not.
_Avoid_: Event, progress line
