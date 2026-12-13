import { execFile } from 'node:child_process';
import { readFile, symlink } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { promisify } from 'node:util';

import { TemporaryFiles } from '@zukhruf/fs';
import { type TranscriptionModel, transcribe } from 'ai';
import { fileTypeFromBuffer } from 'file-type';

import { DocumentFormat } from './document-format.ts';
import type { FileHead } from './file-head.ts';

const execute = promisify(execFile);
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
      !(await AudioFormat.#hasSoundTrack(path, type.ext, signal))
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

  // AVFoundation's own list of the movie's tracks names each by its media
  // type, the ISO/QuickTime handler code: 'soun' for audio, 'vide' for video.
  // macOS's decoder fails a movie with no audio track with the same error,
  // 'dta?', as any data it cannot read, so the tracks tell them apart. A
  // movie that AVFoundation cannot load fails the file. AVFoundation knows a
  // movie by its extension, so it reads a link named after the file's type:
  // a stored file may have no extension, or a wrong one.
  static async #hasSoundTrack(
    path: string,
    extension: string,
    signal?: AbortSignal,
  ): Promise<boolean> {
    await using temporary = await new TemporaryFiles().directory('movie-');
    const movie = join(temporary.path, `movie.${extension}`);
    await symlink(resolve(path), movie);
    const { stdout } = await execute('/usr/bin/avmediainfo', [movie], {
      signal,
    });
    return /^Track \d+: .* 'soun'$/m.test(stdout);
  }
}
