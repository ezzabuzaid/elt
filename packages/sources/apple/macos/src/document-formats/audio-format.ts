import { readFile } from 'node:fs/promises';

import { type TranscriptionModel, transcribe } from 'ai';
import { fileTypeFromBuffer } from 'file-type';
import { TrackType, parseBuffer } from 'music-metadata';

import { DocumentFormat } from './document-format.ts';
import type { FileHead } from './file-head.ts';

// The movie containers among the extensions. Their speech is in an audio
// track, which a movie may lack: WhatsApp sends a GIF as an MP4 with only a
// video track.
const movies = ['mp4', 'mov', 'm4v'];

// The model owns inference and its credentials or local runtime. This format
// only recognizes audio and turns the model's result into searchable text.
export class AudioFormat extends DocumentFormat {
  readonly identity: string;
  readonly #model: Exclude<TranscriptionModel, string>;
  // What macOS's own decoder reads, which LocalTranscriptionModel uses. It
  // cannot open WebM, and other audio, such as MIDI, holds no speech.
  protected override readonly extensions = [
    'wav',
    'mp3',
    'm4a',
    'aac',
    'ogg',
    'opus',
    'flac',
    'aiff',
    'aif',
    'caf',
    'amr',
    ...movies,
  ];

  constructor(model: Exclude<TranscriptionModel, string>) {
    super();
    this.#model = model;
    this.identity = JSON.stringify(['audio', model.provider, model.modelId]);
  }

  protected override async hasSignature(head: FileHead): Promise<boolean> {
    const type = await fileTypeFromBuffer(head.bytes);
    return type !== undefined && this.extensions.includes(type.ext);
  }

  override async text(
    path: string,
    signal?: AbortSignal,
  ): Promise<string | null> {
    const audio = await readFile(path, { signal });
    const type = await fileTypeFromBuffer(audio);
    if (
      type !== undefined &&
      movies.includes(type.ext) &&
      !(await AudioFormat.#hasSoundTrack(audio, type.mime))
    ) {
      return null;
    }
    const result = await transcribe({
      model: this.#model,
      audio,
      abortSignal: signal,
      // A computed dataset already reads a failed file again at its next
      // refresh.
      maxRetries: 0,
    });
    return result.text.trim() || null;
  }

  // The movie's own list of tracks, from its ISO/QuickTime boxes, names each
  // by its handler: 'soun' for audio, 'vide' for video. macOS's decoder fails
  // a movie with no audio track with the same error, 'dta?', as any data it
  // cannot read, so the tracks tell them apart. A stored file may have no
  // extension, or a wrong one, so the parser gets the detected type. A movie
  // without any track that the parser can read fails the file.
  static async #hasSoundTrack(
    movie: Uint8Array,
    mimeType: string,
  ): Promise<boolean> {
    const { format, quality } = await parseBuffer(movie, { mimeType });
    if (format.trackInfo.length === 0) {
      throw new Error(
        `The movie has no track that music-metadata can read: ${quality.warnings.map(({ message }) => message).join('; ')}`,
      );
    }
    return format.trackInfo.some(({ type }) => type === TrackType.audio);
  }
}
