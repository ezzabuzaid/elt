import { basename, extname } from 'node:path';

import { ALL_MODELS } from '@handy-computer/models';
import type { Model, ModelFile } from '@zukhruf/model-discovery';

import type { LocalTranscriptionConfiguration } from '@eltjs/transcription-local';

// Handy's catalog lists every model transcribe.cpp publishes, and each
// model's family is the architecture its GGUF names, so the catalog's
// transcription models carry every architecture that transcribes.
const transcribing = new Set(
  ALL_MODELS.filter(({ role }) => role === 'asr').map(({ family }) => family),
);

// A GGUF whose architecture transcribes, or a whisper.cpp model.
function transcribes(file: ModelFile): boolean {
  return (
    file.role === 'model' &&
    (file.format === 'ggml' ||
      (file.format === 'gguf' && transcribing.has(file.architecture)))
  );
}

// A speech model on this Mac. Its id is the first name that the inventory
// gives the model, the store and the model's id in it, such as
// "Hugging Face:handy-computer/cohere-transcribe-03-2026-gguf:Q8_0", so a
// store moved to another Mac that keeps the model in the same store finds it
// there.
export class SpeechModel {
  readonly id: string;
  readonly title: string;
  // The source of that first name: the store that keeps the model, such as
  // "Hugging Face" or "Hex", or "Spotlight" when only its index has the file.
  readonly source: string;
  readonly configuration: LocalTranscriptionConfiguration;

  private constructor(
    id: string,
    path: string,
    title: string,
    source: string,
    language?: string,
  ) {
    this.id = id;
    this.title = title;
    this.source = source;
    this.configuration = {
      name: id,
      path,
      ...(language === undefined ? {} : { language }),
    };
  }

  // The speech model of an inventory model whose model file transcribes. Any
  // other model is not a speech model.
  static of(model: Model): SpeechModel | undefined {
    const file = model.files.find(transcribes);
    if (file === undefined) return undefined;
    const [{ source, id: name }] = model.names;
    const id = `${source}:${name}`;
    const match = findInCatalog(file);
    if (match === undefined)
      return new SpeechModel(id, file.path, title(file), source);
    const { entry, quant } = match;
    return new SpeechModel(
      id,
      file.path,
      quant === entry.quant ? entry.name : `${entry.name} ${quant}`,
      source,
      // Told the speech is Arabic, this model still writes English words
      // and sentences as spoken, so one language covers mixed Arabic and
      // English voice notes. Told English, it repeated a made-up
      // sentence on a mixed note.
      entry.id === 'cohere-transcribe-arabic-07-2026' ? 'ar' : undefined,
    );
  }
}

// The first catalog entry and quantization whose file name is the file's.
function findInCatalog(file: ModelFile) {
  for (const entry of ALL_MODELS)
    for (const [quant, catalogued] of Object.entries(entry.files))
      if (basename(catalogued.filename) === basename(file.path))
        return { entry, quant };
  return undefined;
}

// The name in the GGUF, else the file name.
function title(file: ModelFile): string {
  const stem = basename(file.path, extname(file.path));
  return file.format === 'gguf' ? (file.name ?? stem) : stem;
}
