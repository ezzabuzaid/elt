import {
  AppFolders,
  HuggingFaceCache,
  ModelInventory,
  type Problem,
  Spotlight,
} from '@zukhruf/model-discovery';

import { SpeechModel } from './speech-model.ts';

type SpotlightInput = ConstructorParameters<typeof Spotlight>[0];

// Hugging Face's cache holds what hf, Handy and other tools download. An app
// such as Hex keeps its models in a folder of its own under the home folder,
// and a person in ~/Models. Spotlight finds models anywhere else in the home
// folder, but it does not index ~/.cache, and a Mac can turn its indexing off.
// Spotlight waits on the clock and runs df, mdutil and mdfind from the PATH of
// env.
export interface SpeechModelsOptions {
  readonly hub: string;
  readonly home: string;
  readonly clock: SpotlightInput['clock'];
  readonly env: SpotlightInput['env'];
}

// The speech models found, and each problem that may hide one, such as a
// folder macOS protects or Spotlight indexing that is off.
export interface SpeechModelInventory {
  readonly models: readonly SpeechModel[];
  readonly problems: readonly Problem[];
}

// Lists the speech models installed on this Mac, whichever app or tool put
// them there. It reads them in place and never modifies or downloads one.
export class SpeechModels {
  readonly #options: SpeechModelsOptions;

  constructor(options: SpeechModelsOptions) {
    this.#options = options;
  }

  // One model per file, sorted by title.
  async list(signal: AbortSignal): Promise<SpeechModelInventory> {
    const { hub, home, clock, env } = this.#options;
    const { models, problems } = await new ModelInventory([
      new HuggingFaceCache({ cacheDir: hub }),
      // elt never read inside app bundles, so it reads no applications folder.
      new AppFolders({ home, applications: [] }),
      new Spotlight({ home, clock, env }),
    ]).list(signal);
    return {
      models: models
        .flatMap((model) => SpeechModel.of(model) ?? [])
        .sort(
          (left, right) =>
            left.title.localeCompare(right.title) ||
            left.id.localeCompare(right.id),
        ),
      problems,
    };
  }
}
