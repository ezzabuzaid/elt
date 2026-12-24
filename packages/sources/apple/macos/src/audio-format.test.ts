import assert from 'node:assert/strict';
import { readFile, writeFile } from 'node:fs/promises';
import { basename, join } from 'node:path';
import { test } from 'node:test';

import { TemporaryFiles } from '@zukhruf/fs';
import { Command, ExitError } from '@zukhruf/process';
import { MockTranscriptionModelV4 } from 'ai/test';

import type { DocumentFile } from '@eltjs/elt';

import { AudioFormat } from './document-formats/audio-format.ts';
import { MacOSDocumentParser } from './macos-document-parser.ts';

// A file on disk as a storage gives it to identityFor.
const stored = (path: string): DocumentFile => ({
  name: basename(path),
  head: async (length) => (await readFile(path)).subarray(0, length),
});

// A remote provider cannot deterministically return silence, errors and exact
// text offline. AI SDK's own stand-in replaces that boundary; transcribe and
// file dispatch run for real.
// Runs a program to its end and gives what it printed.
async function execute(file: string, args: readonly string[]): Promise<string> {
  const run = await new Command(file, args, {
    env: process.env,
    clock: globalThis,
  }).run();
  if (run.exitCode !== 0) throw new ExitError(file, run);
  return run.stdout;
}

test('an injected model transcribes audio, leaves native text parsing intact and receives cancellation', async () => {
  await using directory = await new TemporaryFiles().directory('audio-format-');
  const audio = join(directory.path, 'message.opus');
  const text = join(directory.path, 'note.txt');
  const unknown = join(directory.path, 'unknown');
  const bytes = Buffer.from([0, 1, 2, 3]);
  await writeFile(audio, bytes);
  await writeFile(text, 'An unchanged document');
  await writeFile(unknown, bytes);
  const abort = new AbortController();
  let calls = 0;
  const model = new MockTranscriptionModelV4({
    doGenerate: async (options) => {
      calls++;
      assert.deepEqual(Buffer.from(options.audio), bytes);
      assert.ok(options.abortSignal);
      assert.equal(options.abortSignal.aborted, false);
      return {
        text: '  Meet tomorrow  ',
        segments: [],
        language: undefined,
        durationInSeconds: undefined,
        warnings: [],
        response: { timestamp: new Date(0), modelId: 'test' },
      };
    },
  });
  const parser = new MacOSDocumentParser([new AudioFormat(model)]);
  assert.equal(await parser.parse(audio, abort.signal), 'Meet tomorrow');
  assert.equal(await parser.parse(text), 'An unchanged document');
  assert.equal(await parser.parse(unknown), null);
  assert.equal(
    await parser.identityFor(stored(text)),
    await new MacOSDocumentParser().identityFor(stored(text)),
  );
  assert.equal(await new MacOSDocumentParser().parse(audio), null);
  abort.abort();
  await assert.rejects(parser.parse(audio, abort.signal), {
    name: 'AbortError',
  });
  assert.equal(calls, 1);
});

test('empty transcripts become null and provider failures propagate without automatic retries', async () => {
  await using directory = await new TemporaryFiles().directory('audio-format-');
  const audio = join(directory.path, 'audio.wav');
  await writeFile(audio, Buffer.from([0, 1]));
  const model = new MockTranscriptionModelV4({
    doGenerate: async () => ({
      text: '   ',
      segments: [],
      language: undefined,
      durationInSeconds: undefined,
      warnings: [],
      response: { timestamp: new Date(0), modelId: 'test' },
    }),
  });
  const parser = new MacOSDocumentParser([new AudioFormat(model)]);
  assert.equal(await parser.parse(audio), null);
  let calls = 0;
  model.doGenerate = async () => {
    calls++;
    throw new Error('Model unavailable');
  };
  await assert.rejects(parser.parse(audio), /Model unavailable/);
  assert.equal(calls, 1);
});

test('audio macOS cannot decode or that holds no speech never reaches the model, and Core Audio and AMR files without an extension do', async () => {
  await using directory = await new TemporaryFiles().directory('audio-format-');
  const webm = join(directory.path, 'clip.webm');
  const midi = join(directory.path, 'tune');
  const spoken = join(directory.path, 'spoken.aiff');
  const caf = join(directory.path, 'Audio Message');
  // An AMR voice memo, as old phones and MMS send them, starts with "#!AMR".
  const amr = join(directory.path, 'Voice Memo');
  await writeFile(amr, Buffer.from('#!AMR\n<\u0000'));
  await writeFile(webm, Buffer.from([0x1a, 0x45, 0xdf, 0xa3, 0, 0, 0, 0]));
  await writeFile(
    midi,
    Buffer.from([
      ...Buffer.from('MThd'),
      ...[0, 0, 0, 6, 0, 0, 0, 1, 0, 96],
      ...Buffer.from('MTrk'),
      ...[0, 0, 0, 4, 0, 0xff, 0x2f, 0],
    ]),
  );
  await execute('/usr/bin/say', ['-o', spoken, 'hello']);
  await execute('/usr/bin/afconvert', [
    '-f',
    'caff',
    '-d',
    'LEI16',
    spoken,
    caf,
  ]);
  let calls = 0;
  const model = new MockTranscriptionModelV4({
    doGenerate: async () => {
      calls++;
      return {
        text: 'hello',
        segments: [],
        language: undefined,
        durationInSeconds: undefined,
        warnings: [],
        response: { timestamp: new Date(0), modelId: 'test' },
      };
    },
  });
  const parser = new MacOSDocumentParser([new AudioFormat(model)]);

  assert.equal(await parser.parse(webm), null);
  assert.equal(await parser.parse(midi), null);
  assert.equal(calls, 0);
  assert.equal(await parser.parse(caf), 'hello');
  assert.equal(await parser.parse(amr), 'hello');
  assert.equal(calls, 2);
});

// An ISO base media box: its size, its type and its content.
const box = (type: string, ...content: Buffer[]): Buffer => {
  const body = Buffer.concat(content);
  const head = Buffer.alloc(8);
  head.writeUInt32BE(8 + body.length);
  head.write(type, 4, 'latin1');
  return Buffer.concat([head, body]);
};
// A full box: a box whose content starts with a version and flags.
const fullBox = (type: string, ...content: Buffer[]): Buffer =>
  box(type, Buffer.alloc(4), ...content);
const word = (value: number): Buffer => {
  const bytes = Buffer.alloc(4);
  bytes.writeUInt32BE(value);
  return bytes;
};
const unity = Buffer.concat(
  [0x10000, 0, 0, 0, 0x10000, 0, 0, 0, 0x40000000].map(word),
);

// A movie with one video track and no audio track, as WhatsApp sends a GIF.
// macOS ships no tool that writes a video track, and a recorded clip would
// hold personal media, so the test writes the boxes of ISO/IEC 14496-12: one
// Photo-JPEG track without samples.
const silentMovie = (brand: string): Buffer =>
  Buffer.concat([
    box('ftyp', Buffer.from(brand), word(0), Buffer.from(brand)),
    box(
      'moov',
      fullBox(
        'mvhd',
        Buffer.alloc(8),
        word(600),
        word(0),
        word(0x10000),
        Buffer.from([1, 0]),
        Buffer.alloc(10),
        unity,
        Buffer.alloc(24),
        word(2),
      ),
      box(
        'trak',
        fullBox(
          'tkhd',
          Buffer.alloc(8),
          word(1),
          Buffer.alloc(4),
          word(0),
          Buffer.alloc(16),
          unity,
          word(16 << 16),
          word(16 << 16),
        ),
        box(
          'mdia',
          fullBox(
            'mdhd',
            Buffer.alloc(8),
            word(600),
            word(0),
            Buffer.from([0x55, 0xc4, 0, 0]),
          ),
          fullBox(
            'hdlr',
            Buffer.alloc(4),
            Buffer.from('vide'),
            Buffer.alloc(13),
          ),
          box(
            'minf',
            fullBox('vmhd', Buffer.alloc(8)),
            box('dinf', fullBox('dref', word(1), box('url ', word(1)))),
            box(
              'stbl',
              fullBox(
                'stsd',
                word(1),
                box(
                  'jpeg',
                  Buffer.from([0, 0, 0, 0, 0, 0, 0, 1]),
                  Buffer.alloc(16),
                  Buffer.from([0, 16, 0, 16]),
                  word(0x480000),
                  word(0x480000),
                  word(0),
                  Buffer.from([0, 1]),
                  Buffer.alloc(32),
                  Buffer.from([0, 24, 0xff, 0xff]),
                ),
              ),
              fullBox('stts', word(0)),
              fullBox('stsc', word(0)),
              fullBox('stsz', word(0), word(0)),
              fullBox('stco', word(0)),
            ),
          ),
        ),
      ),
    ),
  ]);

test('a movie with an audio track is transcribed, also without an extension, a movie with none is null without the model, and a movie without a readable track fails', async () => {
  await using directory = await new TemporaryFiles().directory('audio-format-');
  const spoken = join(directory.path, 'spoken.aiff');
  const video = join(directory.path, 'clip.mp4');
  const recording = join(directory.path, 'Recording');
  const gif = join(directory.path, 'GIF.mp4');
  const movie = join(directory.path, 'Movie');
  const clip = join(directory.path, 'clip.m4v');
  const broken = join(directory.path, 'broken.mov');
  await execute('/usr/bin/say', ['-o', spoken, 'hello']);
  await execute('/usr/bin/afconvert', [
    ...['-f', 'mp4f', '-d', 'aac'],
    ...[spoken, video],
  ]);
  await writeFile(recording, await readFile(video));
  await writeFile(gif, silentMovie('isom'));
  await writeFile(movie, silentMovie('qt  '));
  await writeFile(clip, silentMovie('M4V '));
  await writeFile(
    broken,
    Buffer.concat([
      box('ftyp', Buffer.from('qt  '), word(0), Buffer.from('qt  ')),
      Buffer.from('garbage'),
    ]),
  );
  const transcribed: Buffer[] = [];
  const model = new MockTranscriptionModelV4({
    doGenerate: async (options) => {
      transcribed.push(Buffer.from(options.audio));
      return {
        text: 'hello',
        segments: [],
        language: undefined,
        durationInSeconds: undefined,
        warnings: [],
        response: { timestamp: new Date(0), modelId: 'test' },
      };
    },
  });
  const parser = new MacOSDocumentParser([new AudioFormat(model)]);

  assert.equal(await parser.parse(video), 'hello');
  assert.equal(await parser.parse(recording), 'hello');
  assert.deepEqual(transcribed, [
    await readFile(video),
    await readFile(recording),
  ]);
  assert.equal(await parser.parse(gif), null);
  assert.equal(await parser.parse(movie), null);
  assert.equal(await parser.parse(clip), null);
  await assert.rejects(parser.parse(broken), /no track/);
  assert.equal(transcribed.length, 2);
  assert.equal(
    await parser.identityFor(stored(movie)),
    new AudioFormat(model).identity,
  );
});
