# Recipe: Cut documents into chunks, then embed each chunk

**Use case.** A user keeps proposals in a folder. A search must find the part of a proposal that matches, not only the proposal. Some proposals count more tokens than the embedding model takes. Each document must be cut into chunks that the model takes, and each chunk must get its own vector. When a document changes, only the chunk texts that changed may go to the model again.

**What you need.** The chain of the [README](../../README.md) example on SQLite: a source whose stream gives files, a `LocalFiles` and a `DocumentParser` for `DocumentText`, a `View` of the text that the parser read, `Chunking`, a `View` of the chunk texts by chunk id, and `Embedding`.

## The steps

1. Declare the computed dataset `document_text` with `DocumentText`, as the [recipe of elt-sqlite](../../../destinations/sqlite/docs/recipes/search-the-text-of-stored-files.md) does.
2. Declare the view `document_text_readable` with the text that the parser read. A computed dataset reads a table or a view, never another computed dataset ([ADR 0027 of elt](../../../elt/docs/adr/0027-a-dataset-reads-the-parts-of-a-computed-dataset-through-a-view.md)).
3. Declare the computed dataset `document_chunks` with `Chunking`. Give it the tokenizer of the embedding model, `maxTokens` and `overlapTokens`.
4. Declare the view `document_chunk_texts`, which gives each chunk the id `<ref>:<seq>`, the ref of its document and its order.
5. Declare the computed dataset `document_chunk_vectors` with `Embedding`, keyed by `id`.
6. Run the pipeline. Join `document_chunks_parts` to `document_chunk_vectors` on `id = ref || ':' || seq`.

## The program

The program uses small sizes, 40 and 20 tokens, so that a short proposal gives several chunks. The README example uses 800 and 400. The embedding model is a local stand-in with no network: the vector of a text counts each letter a to z, in 26 dimensions. `TextParser` reads a plain text file. Run from `packages/chunking` after `nx run chunking:build`, with `node cut-documents-into-chunks.ts`.

```ts title="cut-documents-into-chunks.ts"
import { mkdir, readFile, readdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import type {
  EmbeddingModelV4,
  EmbeddingModelV4CallOptions,
  EmbeddingModelV4Result,
} from '@ai-sdk/provider';
import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { open } from '@zukhruf/sqlite-open';
import { countTokens } from 'gpt-tokenizer/encoding/cl100k_base';

import { Chunking } from '@eltjs/chunking';
import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  DocumentParser,
  DocumentText,
  Gauge,
  LocalFiles,
  Pipeline,
  Source,
  Stream,
  type Upstream,
} from '@eltjs/elt';
import {
  ComputedDataset,
  SQLiteDestination,
  SQLiteSyncHistory,
  View,
  warehouse,
} from '@eltjs/elt-sqlite';
import { Embedding } from '@eltjs/embedding';

// The documents a user keeps in one folder. Each file is one record.
class DocumentsFolder extends Source {
  readonly identity = 'documents-folder';
  readonly documents = new Stream({
    name: 'documents',
    jsonSchema: {
      type: 'object',
      description: 'A file in the folder.',
      properties: { name: { type: 'string', description: 'File name.' } },
      required: ['name'],
    },
    primaryKey: ['name'],
    supportedSyncModes: ['full_refresh'],
    supportsFileTransfer: true,
  });
  protected readonly catalog = new Catalog([this.documents]);
  readonly #folder: string;

  constructor(folder: string) {
    super();
    this.#folder = folder;
  }

  override coverage() {
    return { description: 'Every file in the folder.', selection: {} };
  }

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  // This program only runs and never watches, so no watch reads this gauge.
  override changeSignals(streams: readonly Stream[]) {
    const gauge = new (class extends Gauge<number> {
      protected async read() {
        return 0;
      }
    })();
    return [{ gauge, streams, interval: 1000, timeout: 1000 }];
  }

  protected override async *extract(configuration: CopyConfiguration) {
    for (const name of await readdir(this.#folder))
      yield {
        stream: configuration.stream.name,
        data: { name },
        file: join(this.#folder, name),
      };
  }
}

// The text of a plain text file.
class TextParser extends DocumentParser {
  constructor() {
    super('text/plain');
  }

  override async parse(path: string) {
    return readFile(path, 'utf8');
  }
}

// A local embedding model with no network: the vector of a text counts each
// letter a to z. It keeps each text it embeds.
class LetterModel implements EmbeddingModelV4 {
  readonly specificationVersion = 'v4';
  readonly provider = 'recipe';
  readonly modelId = 'letters';
  readonly maxEmbeddingsPerCall = undefined;
  readonly supportsParallelCalls = true;
  readonly embedded: string[] = [];

  async doEmbed({
    values,
  }: EmbeddingModelV4CallOptions): Promise<EmbeddingModelV4Result> {
    this.embedded.push(...values);
    return {
      embeddings: values.map((text) =>
        Array.from(
          { length: 26 },
          (_, letter) =>
            [...text.toLowerCase()].filter(
              (character) => character.charCodeAt(0) - 97 === letter,
            ).length,
        ),
      ),
      warnings: [],
    };
  }
}

const proposal = (title: string) =>
  [
    `${title}: a cold store for the north farm`,
    'The farm loses a fifth of its fruit each summer, because the barn is too warm. A cold store keeps the fruit at four degrees until the trucks come. Each truck takes the fruit to the market in town.',
    'The store needs a slab of concrete, insulated panels and one compressor. The compressor runs on the solar roof in the day and on the grid at night.',
    'The work takes six weeks. The farm pays half, and the cooperative pays the other half from its fund for new buildings.',
  ].join('\n\n');

await using directory = await new TemporaryFiles().directory(
  'cut-documents-into-chunks-',
);
const folder = join(directory.path, 'Documents');
await mkdir(folder);
await writeFile(join(folder, 'proposal.txt'), proposal('Proposal'));
await writeFile(join(folder, 'note.txt'), 'Call the cooperative on Monday.');

const source = new DocumentsFolder(folder);
const files = new LocalFiles({ directory: join(directory.path, 'files') });
const destination = new SQLiteDestination({
  path: join(directory.path, 'documents.sqlite'),
});
// The host applies the warehouse declaration before the first pass.
{
  using database = open(destination.path);
  warehouse.apply(database, { rows: 'keep' });
}
const documents = destination.table('documents', (c) => [
  c.text('name').primaryKey(),
  c.text('documentRef').from(source.documents.file.store(files)),
]);
const model = new LetterModel();

const text = new ComputedDataset({
  into: destination,
  name: 'document_text',
  description: 'The text of each stored document.',
  from: [documents],
  compute: new DocumentText({
    parser: () => new TextParser(),
    files,
    column: 'documentRef',
  }),
});
const readable = new View({
  into: destination,
  name: 'document_text_readable',
  description: 'The text of each document that the parser read.',
  columns: { ref: 'The ref of the stored file.', content: 'Its text.' },
  sql: "SELECT ref, content FROM document_text WHERE status = 'computed'",
});
const chunks = new ComputedDataset({
  into: destination,
  name: 'document_chunks',
  description: 'The chunks of the text of each document.',
  from: [readable],
  compute: new Chunking({
    tokenizer: { name: 'cl100k_base', count: countTokens },
    maxTokens: 40,
    overlapTokens: 20,
    key: 'ref',
    fields: ['content'],
  }),
});
const chunkTexts = new View({
  into: destination,
  name: 'document_chunk_texts',
  description: 'The text of each chunk, by its id.',
  columns: {
    id: 'The id of the chunk: the ref of its document and its seq, as <ref>:<seq>.',
    text: 'The text of the chunk.',
  },
  sql: "SELECT ref || ':' || seq AS id, text FROM document_chunks_parts",
});
const vectors = new ComputedDataset({
  into: destination,
  name: 'document_chunk_vectors',
  description: 'The vector of each chunk text.',
  from: [chunkTexts],
  compute: new Embedding({
    model,
    dimensions: 26,
    clock: globalThis,
    key: 'id',
    fields: ['text'],
  }),
});

const pipeline = new Pipeline({
  clock: globalThis,
  history: new SQLiteSyncHistory(),
  connections: [
    new Connection({
      name: 'documents',
      source,
      destination,
      steps: [new Copy(source.documents, documents)],
    }),
  ],
  derived: [text, readable, chunks, chunkTexts, vectors],
  admission: new SemaphoreSlim(1),
});

const show = () => {
  using database = open(destination.path, { readOnly: true });
  console.table(
    database
      .prepare(
        `SELECT d.name, p.seq, p.tokens, p.start, p."end",
                v.status AS vector, p.text
         FROM documents d
         JOIN document_chunks_parts p ON p.ref = d.documentRef
         LEFT JOIN document_chunk_vectors v ON v.id = p.ref || ':' || p.seq
         ORDER BY d.name, p.seq`,
      )
      .all(),
  );
  console.log(
    database.prepare('SELECT DISTINCT rule FROM document_chunks').get(),
  );
};

await pipeline.run();
show();
console.log({ embedded: model.embedded.length });

// An edit near the start of the proposal: its title changes.
model.embedded.length = 0;
await writeFile(join(folder, 'proposal.txt'), proposal('Offer'));
await pipeline.run();
show();
console.log({ embedded: model.embedded });
```

Output:

```
┌─────────┬────────────────┬─────┬────────┬───────┬─────┬────────────┬─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│ (index) │ name           │ seq │ tokens │ start │ end │ vector     │ text                                                                                                                                                        │
├─────────┼────────────────┼─────┼────────┼───────┼─────┼────────────┼─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┤
│ 0       │ 'note.txt'     │ 0   │ 6      │ 0     │ 31  │ 'computed' │ 'Call the cooperative on Monday.'                                                                                                                           │
│ 1       │ 'proposal.txt' │ 0   │ 29     │ 0     │ 122 │ 'computed' │ 'Proposal: a cold store for the north farm\n\nThe farm loses a fifth of its fruit each summer, because the barn is too warm. '                              │
│ 2       │ 'proposal.txt' │ 1   │ 33     │ 43    │ 190 │ 'computed' │ 'The farm loses a fifth of its fruit each summer, because the barn is too warm. A cold store keeps the fruit at four degrees until the trucks come. '       │
│ 3       │ 'proposal.txt' │ 2   │ 25     │ 122   │ 241 │ 'computed' │ 'A cold store keeps the fruit at four degrees until the trucks come. Each truck takes the fruit to the market in town.\n\n'                                 │
│ 4       │ 'proposal.txt' │ 3   │ 32     │ 240   │ 390 │ 'computed' │ '\nThe store needs a slab of concrete, insulated panels and one compressor. The compressor runs on the solar roof in the day and on the grid at night.\n\n' │
│ 5       │ 'proposal.txt' │ 4   │ 25     │ 390   │ 508 │ 'computed' │ 'The work takes six weeks. The farm pays half, and the cooperative pays the other half from its fund for new buildings.'                                    │
└─────────┴────────────────┴─────┴────────┴───────┴─────┴────────────┴─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
[Object: null prototype] {
  rule: '@eltjs/chunking@0.12.0 cl100k_base 40/20'
}
{ embedded: 6 }
┌─────────┬────────────────┬─────┬────────┬───────┬─────┬────────────┬─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│ (index) │ name           │ seq │ tokens │ start │ end │ vector     │ text                                                                                                                                                        │
├─────────┼────────────────┼─────┼────────┼───────┼─────┼────────────┼─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┤
│ 0       │ 'note.txt'     │ 0   │ 6      │ 0     │ 31  │ 'computed' │ 'Call the cooperative on Monday.'                                                                                                                           │
│ 1       │ 'proposal.txt' │ 0   │ 29     │ 0     │ 119 │ 'computed' │ 'Offer: a cold store for the north farm\n\nThe farm loses a fifth of its fruit each summer, because the barn is too warm. '                                 │
│ 2       │ 'proposal.txt' │ 1   │ 33     │ 40    │ 187 │ 'computed' │ 'The farm loses a fifth of its fruit each summer, because the barn is too warm. A cold store keeps the fruit at four degrees until the trucks come. '       │
│ 3       │ 'proposal.txt' │ 2   │ 25     │ 119   │ 238 │ 'computed' │ 'A cold store keeps the fruit at four degrees until the trucks come. Each truck takes the fruit to the market in town.\n\n'                                 │
│ 4       │ 'proposal.txt' │ 3   │ 32     │ 237   │ 387 │ 'computed' │ '\nThe store needs a slab of concrete, insulated panels and one compressor. The compressor runs on the solar roof in the day and on the grid at night.\n\n' │
│ 5       │ 'proposal.txt' │ 4   │ 25     │ 387   │ 505 │ 'computed' │ 'The work takes six weeks. The farm pays half, and the cooperative pays the other half from its fund for new buildings.'                                    │
└─────────┴────────────────┴─────┴────────┴───────┴─────┴────────────┴─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
[Object: null prototype] {
  rule: '@eltjs/chunking@0.12.0 cl100k_base 40/20'
}
{
  embedded: [
    'Offer: a cold store for the north farm\n' +
      '\n' +
      'The farm loses a fifth of its fruit each summer, because the barn is too warm. '
  ]
}
```

## Why it works

`DocumentText` keeps the text of each stored file. `Chunking` reads it through the view, and gives one output row for each document in `document_chunks`, and one part for each chunk in `document_chunks_parts` ([ADR 0026 of elt](../../../elt/docs/adr/0026-a-rule-can-give-many-parts-for-one-input.md)).

The proposal counts more than 40 tokens. Its title and its first sentence fit in one chunk. The second paragraph counts more than 40 tokens, so the rule cuts it at its sentences, and the chunk with seq 1 starts with the last sentence of the chunk before it, which counts at most 20 tokens. The third and fourth paragraphs fit, so each is one chunk; the chunk with seq 3 starts with the last line break of the chunk before it, as its overlap. Each chunk keeps its white space, so the chunks tile the proposal: the chunk with seq 0 starts at 0, each chunk starts at or before the end of the chunk before it, and the chunk with seq 4 ends at the end of the proposal ([ADR 0007](../adr/0007-the-chunks-of-a-text-tile-it.md)). No chunk counts more than 40 tokens of `cl100k_base`, white space included. The note fits, so it is one chunk.

The view `document_chunk_texts` gives each chunk the id `<ref>:<seq>`, so `Embedding` keeps one vector for each chunk, as the passage ids of [`@eltjs/vectorizer`](../../../vectorizer/README.md) do ([ADR 0027 of elt](../../../elt/docs/adr/0027-a-dataset-reads-the-parts-of-a-computed-dataset-through-a-view.md)). The input of each vector is the text of its chunk, and a stored vector answers every id whose text and model it has ([ADR 0039 of elt](../../../elt/docs/adr/0039-a-stored-output-answers-every-key-of-its-input-hash-and-rule-identity.md)). After the edit of the title, only the first chunk has a new text. The other chunks of the proposal keep their text and their vector, and only their `start` and `end` move by 3, the difference between `Proposal` and `Offer`. The model gets one text in the second run. An edit that adds or removes a chunk gives each later chunk a new seq, and so a new id; its text is the same, so it takes the stored vector of that text, and the model gets no text for it.

## Things to know

- **The host applies the warehouse declaration before the first pass.** `warehouse.apply(database, { rows: 'keep' })` of elt-sqlite makes the fixed tables and views of the file: the commit numbering, the sync history and the catalog. The checkpoint store makes its own two tables at the first load. A load, the sync history and the refresh of a view or computed dataset only check them, and throw `SchemaDriftError` when one is missing or stale ([elt-sqlite](../../../destinations/sqlite/README.md#checkpoints)).
- **`start` and `end` count code points** of the text that `read()` gives. `substr(content, start + 1, end - start)` of SQLite gives the text of a chunk ([ADR 0006](../adr/0006-each-chunk-gives-its-offsets-and-its-count-of-tokens.md)).
- **A release of `@eltjs/chunking` or a change of a size cuts each text again.** The rule identity is `@eltjs/chunking@<version> <tokenizer> <maxTokens>/<overlapTokens>` ([ADR 0005](../adr/0005-the-rule-identity-of-a-chunk-is-the-package-version-the-tokenizer-and-the-two-sizes.md)). A chunk text that did not change takes the stored vector of that text, since the rule identity of `Embedding` is its model, not the chunking ([ADR 0039 of elt](../../../elt/docs/adr/0039-a-stored-output-answers-every-key-of-its-input-hash-and-rule-identity.md)).
