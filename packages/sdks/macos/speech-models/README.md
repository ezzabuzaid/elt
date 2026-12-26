# @eltjs/sdk-macos-speech-models

Lists the speech models installed on this Mac, whichever app or tool installed them. Each model gives the configuration of a [local transcription model](../../../transcription-local/README.md).

```ts
import { homedir } from 'node:os';
import { join } from 'node:path';

import { SpeechModels } from '@eltjs/sdk-macos-speech-models';

const { models, problems } = await new SpeechModels({
  hub: join(homedir(), '.cache/huggingface/hub'),
  home: homedir(),
  clock: globalThis,
  env: process.env,
}).list(AbortSignal.timeout(60_000));
// models: [{ id, title, source, configuration }, ...]
// problems: [{ kind: 'spotlight-off', discoverer: 'spotlight', volume }, ...]
```

## Where it looks

The SDK finds the models with [`@zukhruf/model-discovery`](https://www.npmjs.com/package/@zukhruf/model-discovery): a `ModelInventory` of three discoverers. You give it every input. It reads nothing from the environment itself.

- `hub`: the Hugging Face cache, usually `~/.cache/huggingface/hub`, where `hf`, Handy and other tools download. `HuggingFaceCache` reads it.
- `home`: the home folder. `AppFolders` reads the folders where apps keep their models under it, such as Hex's `Library/Application Support/hex`, any app's `Library/Application Support/<app>/models` and `~/Models`, without Spotlight. It reads no app bundle (`<App>.app`). `Spotlight` lists the model files it has indexed anywhere else in the home folder.
- `clock` and `env`: Spotlight waits on the clock and runs `df`, `mdutil` and `mdfind` from the `PATH` of `env`.

Spotlight does not index `~/.cache`, and a Mac can turn its indexing off. A file that an app folder and Spotlight both find is one model of that app.

## What counts as a speech model

- A GGUF counts when its architecture is one that the catalog of Handy (`@handy-computer/models`) lists for transcription.
- A whisper.cpp model counts (the `ggml` format, read from the file's first bytes).
- A model is one file, known by its device and inode. Two copies of one model are two models.
- The id of a model is the first name that the inventory gives it, its store and its id in that store: `Hugging Face:handy-computer/cohere-transcribe-03-2026-gguf:Q8_0`, `Hugging Face:ggerganov/whisper.cpp:small.en`, `Hex:ggml-large-v3-turbo`, `Spotlight:ggml-base.en`. The configuration's `name` is the id.
- The source of a model is the source of that first name: the store that keeps the model, such as `Hugging Face` or `Hex`, or `Spotlight` when only Spotlight found the file. Read it from `source`, not from the id: a source can have a colon in its name.
- The title is the name in the catalog, else the name in the GGUF, else the file name.
- Only Cohere Transcribe Arabic gets a language: Arabic. Told Arabic, it also writes English as spoken.
- The models are sorted by title.
- The SDK never downloads or changes a model.

## Problems

`list` returns each problem of the inventory beside the models, and drops none: each one may hide a speech model. Among them are a folder that macOS protects (`folder-protected`, with the remedy of Full Disk Access), a folder or file that refuses its read, Spotlight indexing that is off for the home folder's volume (`spotlight-off`), and a GGUF whose header does not parse, such as a download still in progress (`gguf-unparsed`). The types are `Problem` of `@zukhruf/model-discovery`.

`list` rejects with the signal's reason when the signal aborts. Off macOS `mdutil` is not on the `PATH`, and `list` rejects with the `StartError` of `@zukhruf/process`.

## Development

```sh
npx nx run sdk-macos-speech-models:test
```

The tests of the Hugging Face cache, the app folders and Spotlight run on any platform: stand-ins for `df`, `mdutil` and `mdfind` go first on the `PATH` of `env`. The transcription tests run on macOS with an installed model.
