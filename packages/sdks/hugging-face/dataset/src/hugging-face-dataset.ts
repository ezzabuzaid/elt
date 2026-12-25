import { readFile } from 'node:fs/promises';
import { join } from 'node:path';

import { FileStamp } from '@zukhruf/fs';
import { z } from 'zod';

import { DatasetDisk } from './dataset-disk.ts';
import { DatasetListing } from './dataset-listing.ts';
import type { DatasetOrigin } from './dataset-origin.ts';
import type { DatasetReference } from './dataset-reference.ts';
import {
  DatasetRevision,
  README,
  STANDALONE_YAML,
} from './dataset-revision.ts';

const cards = [README, STANDALONE_YAML];

// `_tree_cache.py` of huggingface_hub. `hf` downloads a listing of another
// format again, and so does it with one that is no JSON.
const tree = z.object({
  format_version: z.literal(1),
  files: z.record(z.string(), z.unknown()),
});

export interface DatasetReadOptions {
  // Stops the pass with its reason.
  readonly signal?: AbortSignal;
}

// A dataset that `hf download` put on this disk. A subclass knows one of the two
// layouts that `hf` writes.
export abstract class HuggingFaceDataset {
  protected abstract readonly reference: DatasetReference;
  // For the errors of a pass that has no listing yet, which has its own.
  protected abstract readonly origin: DatasetOrigin;
  protected abstract find(disk: DatasetDisk): Promise<DatasetListing>;

  // The files of the dataset as the disk has it now. It opens no data file.
  // Rejects with a DatasetUnavailableError.
  async list({ signal }: DatasetReadOptions = {}): Promise<DatasetListing> {
    return this.find(new DatasetDisk(this.origin, signal));
  }

  // The files, the card and the configs. Rejects also with an
  // IncompleteDatasetError for a card that is not downloaded yet, since a dataset
  // with no card has other configs, and for one that a writer changes or deletes
  // during the read, since the paths and the texts are then of two moments.
  // Rejects with a RefusedDatasetError for a card that breaks a rule of its format.
  async read({ signal }: DatasetReadOptions = {}): Promise<DatasetRevision> {
    const listing = await this.list({ signal });
    const disk = new DatasetDisk(listing.origin, signal);
    const files = listing.locate(
      cards.filter((path) => listing.paths.includes(path)),
    );
    const before = await this.#cardStates(disk, listing);
    const texts = new Map(
      await Promise.all(
        files.map(
          async ({ path, location }) =>
            [
              path,
              await disk.askIfThere(() => readFile(location, 'utf8')),
            ] as const,
        ),
      ),
    );
    const now = await this.list({ signal });
    const after = await this.#cardStates(
      new DatasetDisk(now.origin, signal),
      now,
    );
    const changed = cards.filter(
      (path) =>
        (listing.paths.includes(path) || now.paths.includes(path)) &&
        (texts.get(path) === undefined || before.get(path) !== after.get(path)),
    );
    if (changed.length > 0) throw now.origin.incomplete(changed);
    return new DatasetRevision({
      dataset: this.reference,
      listing,
      readme: texts.get(README),
      standaloneYaml: texts.get(STANDALONE_YAML),
    });
  }

  // The commit and the stamp of each card that the listing has.
  async #cardStates(
    disk: DatasetDisk,
    { root, commit, paths }: DatasetListing,
  ): Promise<ReadonlyMap<string, string>> {
    return new Map(
      await Promise.all(
        cards
          .filter((path) => paths.includes(path))
          .map(async (path) => {
            const stamp = await disk.ask(() =>
              FileStamp.read(join(root, path)),
            );
            return [path, JSON.stringify([commit, String(stamp)])] as const;
          }),
      ),
    );
  }

  // The files of a commit are those of the listing that `hf` writes, and not those
  // of the folder: a folder lacks the files that are not downloaded yet, and can
  // have files of an older commit.
  protected async listCommit(
    disk: DatasetDisk,
    {
      root,
      commit,
      trees,
    }: {
      readonly root: string;
      readonly commit: string;
      readonly trees: string;
    },
    isOfCommit: (path: string) => boolean,
  ): Promise<DatasetListing> {
    const manifest = join(trees, `${commit}.json`);
    const text = await disk.askIfThere(() => readFile(manifest, 'utf8'));
    if (text === undefined)
      throw disk.origin.unavailable(
        `nothing says which files the commit ${commit} has: there is no listing ${JSON.stringify(manifest)}. \`hf\` writes it when it downloads the whole dataset, and not for one file by its name`,
      );
    const listed = this.#parse(text);
    if (listed === undefined)
      throw disk.origin.unavailable(
        `the listing ${JSON.stringify(manifest)} is broken, or a newer \`hf\` wrote it in a format that this package does not know`,
      );
    const paths = Object.keys(listed.files).sort();
    const there = await Promise.all(
      paths.map(
        async (path) =>
          isOfCommit(path) && (await disk.isFile(join(root, path))),
      ),
    );
    return new DatasetListing(
      {
        root,
        commit,
        paths,
        missing: paths.filter((_, place) => !there[place]),
      },
      disk.origin,
    );
  }

  #parse(text: string): z.infer<typeof tree> | undefined {
    try {
      return tree.safeParse(JSON.parse(text)).data;
    } catch (error) {
      if (error instanceof SyntaxError) return undefined;
      throw error;
    }
  }
}
