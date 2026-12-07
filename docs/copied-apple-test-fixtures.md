# Apple test fixtures copied into Context Compiler

A test of an Apple source writes a small copy of the app's store on disk. The Context Compiler tests in `~/Desktop/experiments/context-compiler` need the same stores, so they keep their own copies of these fixtures. The two repos are different repos and a package exports no test support, so the fixtures stay copied.

Mirror every fix in each copy and name each file in the commit. The ledger in the other repo is `docs/copied-apple-test-fixtures.md`, and it lists the same copies.

Paths on the left are in this repo. Paths on the right are in Context Compiler. The elt tests are the source: elt owns the code that reads these stores.

## NoteStore

Context Compiler has no copy since context-compiler 615cfeb deleted `apps/cli/src/cli.e2e.test.ts`. The source is `packages/sources/apple/notes/src/notes.test.ts`.

`packages/sources/apple/notes/src/notes-source.test.ts` is a second place in the Notes package. It has the same fixture with more rows, because its tests read them:

- `noteStoreFixture` adds an account on this Mac, a folder in that account, a gallery attachment with a scanned page, a blank mention, a second location and a title on one attachment.
- `richNote` adds a run that holds the blank mention.

A third place in the Notes package moves the fixture to `src/testing/` (backlog #4048). `packages/sdks/apple/notes/src/note-store.test.ts` is not a copy: it names the file only.

## Safari

Context Compiler has no copy since context-compiler 615cfeb deleted `apps/cli/src/cli.e2e.test.ts`. The source is `packages/sources/apple/safari/src/safari.test.ts`.

`packages/sources/apple/books/src/books.test.ts` also has `escapeXml` and `xml`, without changes, and `writePlist`, which calls `run` in place of `execute` and writes and converts the plist at `<path>.writing`, then renames it over the target: a Books watch test checks the preferences file once a second, and a check between the XML write and plutil's in-place rewrite woke a stream twice (#7237). Safari's still writes in place; mirror the staged rename there when a watch test of its reads the plist. The Books and Safari packages each have one place.

## Knowledge and Biome

`packages/sources/apple/activity/src/activity.test.ts` → `packages/connectors/activity/src/activity-presets.test.ts`.

Copied without changes: `knowledgeSchema` and `devicesSchema`.

Copied with changes: `protobuf` and `Field`. The copy has no `bytes` and no `message` field. Why: its records hold numbers and strings only.

## Messages

`packages/sources/apple/messages/src/messages-source.test.ts` → `apps/ipay/src/imports-source.test.ts`.

Copied without changes: `chatSchema` and `appleNanoseconds`.

## Mail

`packages/sources/apple/mail/src/mail.test.ts` → `apps/ipay/src/imports-source.test.ts` and `packages/connectors/mail/src/mail-presets.test.ts`.

Copied with changes: `schema`, with the same text, is `envelopeIndexSchema` in both copies. The name says which store it describes, because `imports-source.test.ts` also has `chatSchema`.

Not a copy: `mime`. In elt it is one fixed message. In `imports-source.test.ts` it is a function that builds each email of the test.
