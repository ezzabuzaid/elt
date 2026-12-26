# @eltjs/source-apple-macos

The shared macOS kit of the Apple sources. It is not the source of one app. It gives the document parser that turns stored files into text, the native Vision worker for text recognition in images, the import scope type, and other parts that several Apple sources use. Sources use the scope and schema parts. Hosts build the parser and the worker pools.

```ts
import { availableParallelism } from 'node:os';
import { fileURLToPath } from 'node:url';

import {
  HillClimbing,
  LeaderFirst,
  NoEviction,
  Pool,
  PoolWorkers,
  computerStore,
} from '@zukhruf/pool';

import { ImageFormat } from '@eltjs/source-apple-macos/image-format';
import { MacOSDocumentParser } from '@eltjs/source-apple-macos/macos-document-parser';
import { VisionWorker } from '@eltjs/source-apple-macos/vision';
import { visionKind } from '@eltjs/source-apple-macos/vision-kind';

const store = computerStore(process.env);
await using _workers = new PoolWorkers({
  kind: visionKind,
  store,
  clock: globalThis,
  size: new HillClimbing({
    memoryPerWorker: VisionWorker.memory,
    computer: {
      availableParallelism,
      availableMemory: () => process.availableMemory(),
    },
  }),
  startup: new LeaderFirst(),
  eviction: new NoEviction(),
  create: () =>
    new VisionWorker(
      fileURLToPath(
        import.meta.resolve('@eltjs/source-apple-macos/vision-worker'),
      ),
      { env: process.env, clock: globalThis },
    ),
});
await using ocr = new Pool({ kind: visionKind, store, clock: globalThis });
const parser = new MacOSDocumentParser([new ImageFormat(ocr)]);

const text = await parser.parse('./receipt.png'); // string, or null
```

Give the parser to a `DocumentText` rule to read the text of the files that a pipeline stores. The [Notes README](../notes/README.md) shows this.

## Exports

| Subpath                        | Export                                   | Use                                                                                                                                                                                                                                                             |
| ------------------------------ | ---------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `./macos-document-parser`      | `MacOSDocumentParser`                    | A `DocumentParser`. It reads PDFs with PDFKit, text documents with `textutil` (TXT, Markdown, RTF, HTML, DOC, DOCX, ODT, WordML), vCards, XML, each file in an archive, the content parts of a PowerPoint, Excel or Wallet pass file, and any other UTF-8 text. |
| `./image-format`               | `ImageFormat`                            | A format that reads text in images through a `Pool` of `visionKind`.                                                                                                                                                                                            |
| `./vision-kind`                | `visionKind`, `VisionRead`, `VisionText` | The kind of a Vision read for `@zukhruf/pool`: an absolute path goes in, and its text comes out.                                                                                                                                                                |
| `./audio-format`               | `AudioFormat`                            | A format that transcribes audio with an AI SDK transcription model that the caller gives.                                                                                                                                                                       |
| `./document-format`            | `DocumentFormat`                         | The base class of a format. Extend it to add a format to `MacOSDocumentParser`.                                                                                                                                                                                 |
| `./file-head`                  | `FileHead`                               | The first `FileHead.length` bytes of a file, which a format uses to identify the file: `FileHead.read(path)`, or `new FileHead(bytes)`.                                                                                                                         |
| `./vision`                     | `VisionWorker`                           | One native Vision process. `VisionWorker.memory` is the memory to size a pool by.                                                                                                                                                                               |
| `./vision-worker`              | the compiled helper                      | The native Vision binary. The `helper` target builds it from `src/helper/main.swift`.                                                                                                                                                                           |
| `./import-scope`               | `ImportScope`, `selected`, `withinDates` | The scope of an import: `accountIds`, `collectionIds`, `startAt` (inclusive) and `endAt` (exclusive). An absent key means all.                                                                                                                                  |
| `./local-apple-store-coverage` | `localAppleStoreCoverage`                | The extraction coverage of a source that reads its full local store.                                                                                                                                                                                            |
| `./eventkit-fields`            | `eventKitFields`                         | JSON Schema primitives that several Apple sources share.                                                                                                                                                                                                        |
| `./osa`                        | `OSA`, and a default instance            | Runs a JavaScript for Automation script through `/usr/bin/osascript`.                                                                                                                                                                                           |

## Parsing

`MacOSDocumentParser` is a `DocumentParser` of elt (see [write a document parser](../../../elt/README.md#write-a-document-parser)). Its built-in formats are:

- PDFs with a text layer, through native PDFKit.
- TXT, Markdown, RTF, HTML, DOC, DOCX, ODT and WordML, through native `textutil`. Text and Markdown keep their content. The other formats lose their rich formats when they become plain text. An HTML conversion does not load external resources.
- vCards, also the `.loc.vcf` locations of Messages, which load as their text.
- XML: a file named `.xml` or `.svg`, or whose head starts with the XML declaration `<?xml`, after an optional UTF-8 byte order mark. Thus the XML parts of a zip read too, such as the `<a:t>` of a slide. The text is the character data, text and CDATA, one line for each run between two tags. Tags, attributes, comments, processing instructions and the DOCTYPE are left out. The predefined entities and character references are decoded; an entity that the DTD declares stays as written. The encoding is the UTF-16 byte order mark, else the one the XML declaration names, else UTF-8. A document with no character data parses to null.
- Archives that macOS's `/usr/bin/tar` (libarchive) unpacks: zip and the formats built on it (such as `.epub`), tar and 7z. The parser reads each regular file in the archive as it reads any file, an archive in it too, as Apache Tika hands embedded documents back to its parser. The text is each file's text under its path in the archive, `path\ntext`, with an empty line between files; a file with no text is left out, and an archive with none parses to null. A symbolic link in an archive is not read. Archives nested more than 8 deep, or an archive that declares more than 2 GiB unpacked, fail the file with an error that names the limit. A DOCX stays with `textutil`. An archive's identity is the whole parser's, so a change of any format reads archives again.
- Packages: a zip whose format names its content parts. The parser reads only those parts, as an archive's files, and leaves out the parts that hold no content: the document properties (`docProps/`), `customXml/`, `[Content_Types].xml`, the relationships (`*.rels`), themes and styles. This follows Apache Tika's OOXML parsers, which read a package's content parts and keep `docProps` as metadata. A package is known by its extension only, because its magic number is any zip's; a package without its extension reads as an archive.
  - A PowerPoint `.pptx`: the text of its slides (`ppt/slides/slide*.xml`) and their notes (`ppt/notesSlides/notesSlide*.xml`), and its pictures (`ppt/media/`), which an `ImageFormat` reads. The layouts and masters, whose text is placeholder prompts such as `Click to edit Master title style`, are left out.
  - An Excel `.xlsx`: its shared strings (`xl/sharedStrings.xml`), the values of its sheets (`xl/worksheets/sheet*.xml`), and its pictures (`xl/media/`). A sheet reads each cell's value and inline string, one line for each, and a formula's cached value, not the formula. A cell of type `t="s"` is left out: its value is an index into the shared strings, which read as their own part. The calculation chain is left out.
  - A Wallet `.pkpass`: its `pass.json` and its PNG images. The `manifest.json`, a hash of each file, and the `signature` are left out.

- Any other UTF-8 text, such as a calendar invite (`.ics`), a CSV or JSON file, or the `pass.json` of a Wallet pass. `TextDocumentParser` of elt reads it, and knows text [by its content](../../../elt/README.md#read-plain-text). `MacOSDocumentParser` asks it only when no format claims the file, the added formats too: a file's extension first, then its magic number, then this fallback, so no order of the formats decides (a `.docx` is a zip, but its extension names `textutil`). The text is the whole file. A file whose rest is not valid UTF-8 fails the copy, and a file of only whitespace parses to null.

`new MacOSDocumentParser([...formats])` adds `DocumentFormat` instances, and keeps the built-in formats:

- `ImageFormat(ocr)` reads images (JPEG, PNG, GIF, HEIC/HEIF, TIFF, BMP, ICO, WebP) through the accurate text recognition of Vision, one line for each observation. ImageIO checks the dimensions first. An image narrower or shorter than three pixels returns null, because Vision crashes on such inputs or refuses them. Without `ImageFormat`, images parse to null.
- `AudioFormat(model)` transcribes audio with `transcribe()` of the Vercel AI SDK and a transcription model that the caller owns. It owns no credentials and no model lifetime. Without `AudioFormat`, audio parses to null.
  - It reads the speech of a video too: MP4, MOV and M4V, the movie containers that macOS's decoder opens. A movie without an audio track, such as a GIF that WhatsApp sends as an MP4, parses to null and does not reach the model. The format reads the movie's tracks from its ISO/QuickTime boxes with [music-metadata](https://github.com/Borewit/music-metadata), because the decoder fails such a movie with the same error as data it cannot read. A movie without a track that music-metadata can read fails the file.

Rules:

- A format claims a file by its extension, or by its magic number, the leading bytes that name the format. Thus a file with no usable extension, such as the `GroupPhotoImage` of Messages, is still read. Text that only starts like a magic number, such as `BMW` or `%PDF notes`, is not taken for an image or a PDF; it reads as text.
- A file that matches no format, a locked PDF, a PDF with no text layer, and an image with no text that Vision can find parse to `null`. The field then loads as null, and the copy continues.
- A file that the parser cannot read (a PDF that does not open, an image that Vision cannot decode, an error of `textutil`) fails the copy. The message of the error says why. For an image, it is the reason of the Vision worker, and the `cause` is the `JobFailedError` of `@zukhruf/pool`, which names the job.
- A pool whose store holds a newer revision of its kind rejects each read with `DeprecatedRevisionError` of `@zukhruf/pool` (pool ADR 0022): a newer host started, and this one must start again on the newer code. The parser throws it as an [`EscalatedFailure`](../../../elt/README.md#when-a-failure-escalates) of elt, with the pool's error as its `cause`, for an image and for audio. Thus no row and no copy fails, and the run or the watch of the host rejects with it. The AI SDK rethrows the error of the speech model unchanged, because `AudioFormat` makes no retries (`maxRetries: 0`).
- The identity of the parser includes its formats and their configuration. Each format has its own identity, so a new audio model does not invalidate the text of PDFs, images or documents. `identityFor({ name, head })` gives the format, and the model, that reads one stored file. It takes the extension from `name` and reads the first 4100 bytes (`FileHead.length`) with `head`, through the file storage that keeps the file. Thus it needs no path, and a storage that keeps its files in a database gives only those bytes, not a copy of the file.
- The caller composes the parser, with or without `AudioFormat`. [Context Compiler](https://github.com/ezzabuzaid/context-compiler/blob/main/README.md) composes it from the transcription that the user saved.

A parser with local Vision and local transcription:

```ts
import { availableParallelism } from 'node:os';

import {
  Fixed,
  HillClimbing,
  LeaderFirst,
  NoEviction,
  Parallel,
  Pool,
  PoolWorkers,
  computerStore,
} from '@zukhruf/pool';

import { AudioFormat } from '@eltjs/source-apple-macos/audio-format';
import { ImageFormat } from '@eltjs/source-apple-macos/image-format';
import { MacOSDocumentParser } from '@eltjs/source-apple-macos/macos-document-parser';
import { VisionWorker } from '@eltjs/source-apple-macos/vision';
import { visionKind } from '@eltjs/source-apple-macos/vision-kind';
import { LocalTranscriptionModel } from '@eltjs/transcription-local';
import { transcriptionKind } from '@eltjs/transcription-local/transcription-kind';
import { TranscriptionWorker } from '@eltjs/transcription-local/transcription-worker';

const configuration = {
  name: 'cohere-transcribe-arabic-07-2026',
  path: '/path/to/cohere-transcribe-arabic-07-2026-Q8_0.gguf',
  language: 'ar',
};
const store = computerStore(process.env);
await using _ocrWorkers = new PoolWorkers({
  kind: visionKind,
  store,
  clock: globalThis,
  size: new HillClimbing({
    memoryPerWorker: VisionWorker.memory,
    computer: {
      availableParallelism,
      availableMemory: () => process.availableMemory(),
    },
  }),
  startup: new LeaderFirst(),
  eviction: new NoEviction(),
  create: () =>
    new VisionWorker('/path/to/vision-worker', {
      env: process.env,
      clock: globalThis,
    }),
});
await using ocr = new Pool({ kind: visionKind, store, clock: globalThis });
const speech = transcriptionKind(configuration);
await using _engines = new PoolWorkers({
  kind: speech,
  store,
  clock: globalThis,
  size: new Fixed(1),
  startup: new Parallel(),
  eviction: new NoEviction(),
  create: () =>
    new TranscriptionWorker('/path/to/transcribe-local', configuration, {
      env: process.env,
    }),
});
await using engines = new Pool({ kind: speech, store, clock: globalThis });
const parser = new MacOSDocumentParser([
  new ImageFormat(ocr),
  new AudioFormat(
    new LocalTranscriptionModel(configuration, engines, globalThis),
  ),
]);
const text = await parser.parse('/path/to/voice-message.opus');
```

`@eltjs/transcription-local` is the local transcription model, which also works directly with `transcribe({ model, audio })` of the AI SDK. See its [README](../../../transcription-local/README.md).

## Worker pools

The host offers the native workers through `@zukhruf/pool`. For each kind of worker it builds a `PoolWorkers`, which offers the host's workers, and a `Pool`, which sends the reads. Every program on the Mac sends its reads to one store, `computerStore(process.env)`, and the owner that the election picks runs them on its workers. The host disposes both, which stops its workers.

- `visionKind` is the kind of a Vision read: an absolute path goes in, and `{ text }` comes out. Identical reads at the same time share one job. A cancel of a read is a leave: the job runs on for the other callers. A read that fails runs one more time.
- The owner gives each worker one read at a time, and replaces a worker that stopped.
- The startup decides when the workers start. `LeaderFirst` starts the first Vision worker alone, because Vision compiles its models one time for each helper binary and caches them, and the other workers read that cache. `Parallel`, `OrderedReady` and `OnDemand` are the other startups.
- The sizing decides how many workers run:
  - `Fixed(n)` runs n workers.
  - `Resources({ memoryPerWorker })` runs one worker for each CPU while each finds its memory free.
  - `HillClimbing` starts with two, and adds one while the last one added gave at least a tenth more jobs each second, as the thread pool of .NET does.
  - `Gradient` starts with two, and adds one while a job takes at most half again the best time, as `concurrency-limits` of Netflix does.
- The two sizings that learn measure only while jobs wait and each worker is ready, in windows of at least 20 jobs and 2 seconds. Each step measures the size until then, one more, and the size until then again, and compares one more with the mean of the two. Thus work that changes while it is measured, for example files that come grouped by kind, does not decide. The worker that a step tries stays alive between the measures. They learn one time for each owner, and never go past the capacity of the Mac.
- Vision lets about 16 processes of the Mac recognize text at once, and every program on the Mac shares that limit. A helper holds its place from its warm-up until it ends, also while it idles. Vision refuses the next one with `TextRecognition.CRImageReaderError` 1, or, when several start at the same moment, with `CRImageReaderErrorDomain` -8 under `com.apple.Vision` 11. Then the helper exits 75 (`EX_TEMPFAIL`) in its warm-up. `VisionWorker` rejects the warm-up with `WorkerUnavailableError` of `@zukhruf/pool`, so the owner keeps the job, waits a back-off and tries again on a new worker, until the 15 minutes of `visionKind` (pool ADR 0029). A ready helper keeps reading while Vision is full. But a helper that idled 5 minutes while Vision was full can lose its place, and then Vision refuses each of its reads the same way, also after other helpers end. So a read that gets the refusal ends the helper with exit 75 too. `VisionWorker` rejects that read with `WorkerUnavailableError`, and the owner waits a back-off and runs the read again on a new worker, under the same limit. A file that Vision cannot read still fails its job at once.
- `VisionWorker.memory` is the memory by which to size a Vision pool.
- A `VisionWorker` and a `TranscriptionWorker` start their helper with `env` as its whole environment.

## Coverage

`localAppleStoreCoverage` is the [coverage](../../../elt/README.md#coverage) of each Apple source except Calendar and Activity: each record that the stream can export from the local Apple store that the process can read, with no date filter. Local availability, permissions and what the source leaves out still limit the export. It does not promise the full cloud history. The metadata of an attachment can exist with no bytes that the source can get. Its `selection` is empty. A source with an import scope gives that scope as the selection.

## Limitations

- The parser runs only on macOS. It uses PDFKit, `textutil`, `osascript`, Vision and `/usr/bin/tar`.
- Images narrower or shorter than three pixels parse to null.
- A Vision read stops after 120 seconds. PDF text goes through `osascript`, with a 64 MiB output limit and a 120-second timeout. Text conversion has no output limit and no timeout.
