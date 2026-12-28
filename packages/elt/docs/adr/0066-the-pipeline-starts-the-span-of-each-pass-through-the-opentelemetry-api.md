# The pipeline starts the span of each pass through the OpenTelemetry API

Status: withdrawn 2026-12-28 (accepted the same day). Two of its grounds were false. A program did register the bridge: `apps/logful/src/main.ts` of context-compiler, which the search behind this record never read, as that repository had no checkout on the machine. And a subscriber can make its span the active context of a pass, on the pipeline as it is: the bridge attaches its span with `context.attach()` when the pass starts, and nothing reaches the caller, the next pass or the host of a watch, because the pipeline publishes the start in a continuation of its own (`elt-instrumentation-active-pass.test.ts` of the bridge, through the real `Pipeline`). A first form of this paragraph said that the pass had to become a tracing channel for it; that came from a probe of a bare channel, which leaked where the pipeline does not. The record also reversed, unseen, Ezz's ruling of 2026-11-02 that the core stays free of OpenTelemetry, which 18 of 21 leading libraries follow. So the span and the dependency left the core again, and the bridge came back with its dashboard. Backlog #11643 holds what replaces this record: the bridge attaches its pass span (#11829) and is released (#11830).

Decision-makers: Ezz, on 2026-12-28, that the span of a pass comes from elt's core, and that the package `@eltjs/elt-opentelemetry` leaves elt in the same change. The rest follows from the evidence below.

A host that traces its SQL client got one trace for each call that the client made inside a pass, as no span was active while a pass ran. It was seen in the semantic-layer server, whose idle writer made 48 traces of one span in 75 seconds. Not all of those are calls of a pass: grouped by statement (2026-12-28), most came from the check of the watch, the refresh of the derived datasets, the lease of `@zukhruf/mutex` and the server's own work. This decision gives a parent to the calls of a pass, and to no other. The bridge `@eltjs/elt-opentelemetry` made a span `elt.pass` from the messages of `passChannels`, but a subscriber cannot make a span active for the work of its publisher. No program in elt or context-compiler ever registered the bridge.

## Decision

`@eltjs/elt` depends on `@opentelemetry/api`, and `Pipeline` runs each pass inside `tracer.startActiveSpan('elt.pass')`. The span that another instrumentation starts in the pass is thus a child of the pass. The API records nothing until a host registers an SDK. `PassStarted` and the end of the pass are published while the span is active, and the channels stay as they are ([ADR 0056](./0056-each-pass-that-starts-ends-once-also-when-its-history-cannot-record-it.md)).

The bridge is removed. Its logic belongs in three places:

- **The package that owns a unit of work starts its spans and metrics**, through the API and at its own level: a pass in `@eltjs/elt`, a crawl in `sdk-web-crawler`, and the extraction of a page in `source-web-pages`. The last two come when a host needs them, and not before.
- **The HTTP exchange belongs to the instrumentation of the HTTP library.** "The physical requests over the network should be instrumented within the libraries implementing that functionality" ([OpenTelemetry, Libraries](https://opentelemetry.io/docs/concepts/instrumentation/libraries/)).
- **What a host chooses belongs to the host**: the SDK, the exporters, the sampling, the log records and a dashboard. "All application configuration is hidden from your library through the Tracer API" (same page).

## Considered Options

- **The bridge starts the span and calls `context.attach()` in its subscriber.** The context leaks into the caller: the span was still active after the pass, and between two passes.
- **The bridge binds a store that carries OpenTelemetry's context to `passChannels.start`**, as a subclass of `AsyncLocalStorage` over `context.attach`. It works on Node 26.15, which calls `store.withScope`, so a plain object with `run` fails. But it stands on an experimental call of the API, and each host must install and register a package that depends on two private web packages.
- **Each host drops the spans that have no parent, with a sampler.** Sampling is the choice of a host, and a host may still do it. It does not tell which pass made a call, so it is no answer for the calls of a pass.
- **The core starts the span.** This option was selected.

## Consequences

- Each host installs `@opentelemetry/api`, also one that wants no traces. The range is `^1.10.0` and not an exact version, because the SDK of the host and each library must meet in one copy of the API.
- The span starts when the history answered, with `PassStarted`. What the pass does before it is outside the span: the questions to `source.upstream()` and the `begin` of the history. So are the check of a watch and the change signals, which belong to no pass.
- The spans, metrics and log records of a crawl, its requests and its extractions are gone with the bridge. `crawlChannels` and `pageChannels` still publish the facts.

## Confirmation

[`pass-span.test.ts`](../../src/pass-span.test.ts) runs a `Pipeline` with a registered provider and an `AsyncLocalStorageContextManager`. Its 6 tests failed before the change and pass after it: a pass is one root span, the spans in two passes that run at once each have their own pass as parent, the caller has no active span, and each kind of end gives its status and attributes.
