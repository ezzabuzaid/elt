import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { chmod, mkdir, readFile, symlink, writeFile } from 'node:fs/promises';
import { homedir } from 'node:os';
import { basename, delimiter, dirname, join } from 'node:path';
import { type TestContext, test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { type CustomPromisifyLegacy, promisify } from 'node:util';

import { TemporaryFiles } from '@zukhruf/fs';
import { Fixed, NoEviction, Parallel, Pool, PoolWorkers } from '@zukhruf/pool';

import { LocalTranscriptionModel } from '@eltjs/transcription-local';
import { transcriptionKind } from '@eltjs/transcription-local/transcription-kind';
import { TranscriptionWorker } from '@eltjs/transcription-local/transcription-worker';

import type { SpeechModel } from './speech-model.ts';
import { SpeechModels } from './speech-models.ts';

// A GGUF header, as GGUF version 3 lays it out: the magic, the version, the
// tensor count, the key count, then each key with its string value (type 8).
function ggufHeader(metadata: Record<string, string>): Buffer {
  const u32 = (value: number) => {
    const bytes = Buffer.alloc(4);
    bytes.writeUInt32LE(value);
    return bytes;
  };
  const u64 = (value: number) => {
    const bytes = Buffer.alloc(8);
    bytes.writeBigUInt64LE(BigInt(value));
    return bytes;
  };
  const text = (value: string) =>
    Buffer.concat([u64(Buffer.byteLength(value)), Buffer.from(value)]);
  const entries = Object.entries(metadata);
  return Buffer.concat([
    Buffer.from('GGUF'),
    u32(3),
    u64(0),
    u64(entries.length),
    ...entries.flatMap(([key, value]) => [text(key), u32(8), text(value)]),
  ]);
}

// A whisper.cpp model starts with "lmgg". Outside a store that names its
// files, a .bin file counts only from 1 MiB, so this one is that large.
const whisperCpp = Buffer.concat([
  Buffer.from('lmgg\u0000\u0001'),
  Buffer.alloc(1024 * 1024),
]);

async function write(path: string, bytes: Buffer): Promise<void> {
  await mkdir(dirname(path), { recursive: true });
  await writeFile(path, bytes);
}

const volume = '/System/Volumes/Data';

// Stand-ins for df, mdutil and mdfind, first on the PATH of the env that
// SpeechModels gives Spotlight: a temporary home folder is on no volume that
// Spotlight indexes, and Linux has none of the three programs. `df -P <home>`
// names the volume, `mdutil -s <volume>` says whether Spotlight indexes it,
// and `mdfind -onlyin <home> <query>` prints `paths`. Any other call exits
// with 64.
async function spotlight(
  folder: string,
  input: {
    readonly home: string;
    readonly indexing: 'enabled' | 'disabled';
    readonly paths: readonly string[];
  },
): Promise<Record<string, string | undefined>> {
  const bin = join(folder, 'bin');
  await mkdir(bin);
  const scripts = {
    df: `const args = process.argv.slice(2);
if (args.length === 2 && args[0] === '-P' && args[1] === ${JSON.stringify(input.home)})
  process.stdout.write(${JSON.stringify(`Filesystem 512-blocks Used Available Capacity Mounted on\n/dev/disk3s5 1942700360 1 1 1% ${volume}\n`)});
else process.exitCode = 64;
`,
    mdutil: `const args = process.argv.slice(2);
if (args.length === 2 && args[0] === '-s' && args[1] === ${JSON.stringify(volume)})
  process.stdout.write(${JSON.stringify(`${volume}:\n\tIndexing ${input.indexing}.\n`)});
else process.exitCode = 64;
`,
    mdfind: `const args = process.argv.slice(2);
if (args.length === 3 && args[0] === '-onlyin' && args[1] === ${JSON.stringify(input.home)})
  process.stdout.write(${JSON.stringify(input.paths.map((path) => `${path}\n`).join(''))});
else process.exitCode = 64;
`,
  };
  for (const [name, script] of Object.entries(scripts)) {
    const path = join(bin, name);
    await writeFile(path, `#!${process.execPath}\n${script}`);
    await chmod(path, 0o755);
  }
  return { PATH: `${bin}${delimiter}${process.env['PATH'] ?? ''}` };
}

test('the Hugging Face cache gives each speech model once, named by the catalog, the GGUF or the file, and a GGUF that does not parse as a problem', async (t) => {
  // Arrange
  await using directory = await new TemporaryFiles().directory(
    'speech-models-',
  );
  const hub = join(directory.path, 'hub');
  const home = join(directory.path, 'home');
  await mkdir(home);
  const env = await spotlight(directory.path, {
    home,
    indexing: 'enabled',
    paths: [],
  });
  // hf-hub keeps each revision of a repo in snapshots/<commit>, and
  // refs/main names the commit that the repo's main branch is at.
  const main = 'a1b2c3d4e5f60718293a4b5c6d7e8f9012345678';
  const older = 'b2c3d4e5f60718293a4b5c6d7e8f901234567890';
  const revision = async (repo: string, commit: string) => {
    const folder = join(hub, `models--${repo}`);
    if (commit === main)
      await write(join(folder, 'refs/main'), Buffer.from(main));
    return join(folder, 'snapshots', commit);
  };
  const arabic = 'handy-computer--cohere-transcribe-arabic-07-2026-gguf';
  const cohere = join(
    await revision(arabic, main),
    'cohere-transcribe-arabic-07-2026-Q8_0.gguf',
  );
  await write(cohere, ggufHeader({ 'general.architecture': 'cohere_asr' }));
  // hf-hub links each snapshot's file to a blob; another revision of the
  // same file is the same model.
  const linked = join(
    await revision(arabic, older),
    'cohere-transcribe-arabic-07-2026-Q8_0.gguf',
  );
  await mkdir(dirname(linked), { recursive: true });
  await symlink(cohere, linked);
  // Another quant of the same model is told Arabic too; another catalog model
  // of the same architecture is told no language.
  const quant = join(
    await revision(arabic, main),
    'cohere-transcribe-arabic-07-2026-Q4_K_M.gguf',
  );
  await write(quant, ggufHeader({ 'general.architecture': 'cohere_asr' }));
  const multilingual = join(
    await revision('handy-computer--cohere-transcribe-03-2026-gguf', main),
    'cohere-transcribe-03-2026-Q8_0.gguf',
  );
  await write(
    multilingual,
    ggufHeader({ 'general.architecture': 'cohere_asr' }),
  );
  const parakeet = join(
    await revision('someone--parakeet-arabic-gguf', main),
    'nested/parakeet-arabic.gguf',
  );
  await write(
    parakeet,
    ggufHeader({
      'general.architecture': 'parakeet',
      'general.name': 'Parakeet Arabic',
    }),
  );
  const whisper = join(
    await revision('ggerganov--whisper.cpp', main),
    'ggml-small.en.bin',
  );
  await write(whisper, Buffer.from('lmgg\u0000\u0001'));
  await write(
    join(
      await revision('LiquidAI--LFM2.5-1.2B-Instruct-GGUF', main),
      'lfm.gguf',
    ),
    ggufHeader({ 'general.architecture': 'lfm2' }),
  );
  await write(
    join(await revision('someone--weights', main), 'pytorch_model.bin'),
    Buffer.from('PK\u0003\u0004'),
  );
  // A download still in progress.
  const partial = join(
    await revision('someone--partial-gguf', main),
    'partial.gguf',
  );
  await write(partial, Buffer.from('GGUF'));
  const models = new SpeechModels({ hub, home, clock: globalThis, env });

  // Act
  const listed = await models.list(t.signal);

  // Assert
  const id = (name: string) => `Hugging Face:${name}`;
  assert.deepEqual(
    listed.models.map(({ id, title, configuration }) => ({
      id,
      title,
      configuration,
    })),
    [
      {
        id: id('handy-computer/cohere-transcribe-03-2026-gguf:Q8_0'),
        title: 'Cohere Transcribe',
        configuration: {
          name: id('handy-computer/cohere-transcribe-03-2026-gguf:Q8_0'),
          path: multilingual,
        },
      },
      {
        id: id('handy-computer/cohere-transcribe-arabic-07-2026-gguf:Q8_0'),
        title: 'Cohere Transcribe Arabic',
        configuration: {
          name: id('handy-computer/cohere-transcribe-arabic-07-2026-gguf:Q8_0'),
          path: cohere,
          language: 'ar',
        },
      },
      {
        id: id('handy-computer/cohere-transcribe-arabic-07-2026-gguf:Q4_K_M'),
        title: 'Cohere Transcribe Arabic Q4_K_M',
        configuration: {
          name: id(
            'handy-computer/cohere-transcribe-arabic-07-2026-gguf:Q4_K_M',
          ),
          path: quant,
          language: 'ar',
        },
      },
      {
        id: id('ggerganov/whisper.cpp:small.en'),
        title: 'ggml-small.en',
        configuration: {
          name: id('ggerganov/whisper.cpp:small.en'),
          path: whisper,
        },
      },
      {
        id: id('someone/parakeet-arabic-gguf:PARAKEET-ARABIC'),
        title: 'Parakeet Arabic',
        configuration: {
          name: id('someone/parakeet-arabic-gguf:PARAKEET-ARABIC'),
          path: parakeet,
        },
      },
    ],
  );
  assert.deepEqual(
    listed.problems.map((problem) =>
      problem.kind === 'gguf-unparsed'
        ? { kind: problem.kind, path: problem.path }
        : problem,
    ),
    [{ kind: 'gguf-unparsed', path: partial }],
  );
});

test('app folders give the speech models that an app keeps in its own folder or a person keeps in ~/Models, which Spotlight may not index', async (t) => {
  // Arrange
  await using directory = await new TemporaryFiles().directory(
    'speech-models-',
  );
  const hub = join(directory.path, 'hub');
  const home = join(directory.path, 'home');
  await mkdir(hub);
  await mkdir(home);
  const env = await spotlight(directory.path, {
    home,
    indexing: 'enabled',
    paths: [],
  });
  const hex = join(
    home,
    'Library/Application Support/hex/models/ggml-large-v3-turbo.bin',
  );
  const app = join(
    home,
    'Library/Application Support/MacWhisper/models/ggml-medium.bin',
  );
  const kept = join(home, 'Models/voice/ggml-base.bin');
  const loose = join(home, 'Models/ggml-tiny.bin');
  for (const path of [hex, app, kept, loose]) await write(path, whisperCpp);
  await write(
    join(home, 'Library/Application Support/hex/models/weights/weight.bin'),
    Buffer.from('not a model'),
  );

  // Act
  const listed = await new SpeechModels({
    hub,
    home,
    clock: globalThis,
    env,
  }).list(t.signal);

  // Assert
  assert.deepEqual(
    listed.models.map(({ id, configuration }) => ({
      id,
      path: configuration.path,
    })),
    [
      { id: 'voice:ggml-base', path: kept },
      { id: 'Hex:ggml-large-v3-turbo', path: hex },
      { id: 'MacWhisper:ggml-medium', path: app },
      { id: 'Models:ggml-tiny', path: loose },
    ],
  );
  assert.deepEqual(listed.problems, []);
});

test('Spotlight gives the speech models it indexes anywhere else in the home folder, and a file that an app folder holds too is one model of that app', async (t) => {
  // Arrange
  await using directory = await new TemporaryFiles().directory(
    'speech-models-',
  );
  const hub = join(directory.path, 'hub');
  const home = join(directory.path, 'home');
  await mkdir(hub);
  const downloaded = join(home, 'Downloads/ggml-base.en.bin');
  const hex = join(
    home,
    'Library/Application Support/hex/models/ggml-large-v3-turbo.bin',
  );
  const notes = join(home, 'Documents/notes.bin');
  for (const path of [downloaded, hex]) await write(path, whisperCpp);
  await write(notes, Buffer.alloc(2 * 1024 * 1024));
  const env = await spotlight(directory.path, {
    home,
    indexing: 'enabled',
    paths: [downloaded, hex, notes],
  });

  // Act
  const listed = await new SpeechModels({
    hub,
    home,
    clock: globalThis,
    env,
  }).list(t.signal);

  // Assert
  assert.deepEqual(
    listed.models.map(({ id, configuration }) => ({
      id,
      path: configuration.path,
    })),
    [
      { id: 'Spotlight:ggml-base.en', path: downloaded },
      { id: 'Hex:ggml-large-v3-turbo', path: hex },
    ],
  );
  assert.deepEqual(listed.problems, []);
});

test('when Spotlight does not index the home folder, the list says so beside the models the other sources found', async (t) => {
  // Arrange
  await using directory = await new TemporaryFiles().directory(
    'speech-models-',
  );
  const hub = join(directory.path, 'hub');
  const home = join(directory.path, 'home');
  await mkdir(hub);
  const hex = join(
    home,
    'Library/Application Support/hex/models/ggml-large-v3-turbo.bin',
  );
  await write(hex, whisperCpp);
  const env = await spotlight(directory.path, {
    home,
    indexing: 'disabled',
    paths: [],
  });

  // Act
  const listed = await new SpeechModels({
    hub,
    home,
    clock: globalThis,
    env,
  }).list(t.signal);

  // Assert
  assert.deepEqual(
    listed.models.map(({ id }) => id),
    ['Hex:ggml-large-v3-turbo'],
  );
  assert.deepEqual(listed.problems, [
    { kind: 'spotlight-off', discoverer: 'spotlight', volume },
  ]);
});

// Speech models are large downloads, so these run where one is installed.
// macOS's own voices stand in for a voice note.
async function installed(
  t: TestContext,
  wanted: (model: SpeechModel) => boolean,
  missing: string,
): Promise<SpeechModel | undefined> {
  if (process.platform !== 'darwin') {
    t.skip('macOS voices require macOS');
    return undefined;
  }
  const { models } = await new SpeechModels({
    hub: join(homedir(), '.cache/huggingface/hub'),
    home: homedir(),
    clock: globalThis,
    env: process.env,
  }).list(t.signal);
  const model = models.find(wanted);
  if (model === undefined) t.skip(missing);
  return model;
}

async function transcribe(
  model: SpeechModel,
  voice: string,
  text: string,
): Promise<string> {
  await using directory = await new TemporaryFiles().directory('speech-say-');
  const path = join(directory.path, 'note.aiff');
  const command: CustomPromisifyLegacy<typeof execFile.__promisify__> =
    execFile;
  await promisify(command)('say', ['-v', voice, '-o', path, text]);
  const kind = transcriptionKind(model.configuration);
  const store = join(directory.path, 'store.sqlite');
  await using _workers = new PoolWorkers({
    kind,
    store,
    clock: globalThis,
    size: new Fixed(1),
    startup: new Parallel(),
    eviction: new NoEviction(),
    create: () =>
      new TranscriptionWorker(
        fileURLToPath(
          import.meta.resolve('@eltjs/transcription-local/transcribe-local'),
        ),
        model.configuration,
        { env: process.env },
      ),
  });
  await using engines = new Pool({ kind, store, clock: globalThis });
  const local = new LocalTranscriptionModel(
    model.configuration,
    engines,
    globalThis,
  );
  const result = await local.doGenerate({
    audio: await readFile(path),
    mediaType: 'audio/aiff',
  });
  return result.text;
}

const cohereArabic = ({ configuration }: SpeechModel) =>
  basename(configuration.path) === 'cohere-transcribe-arabic-07-2026-Q8_0.gguf';

test('Cohere Transcribe Arabic writes Arabic speech in Arabic script and keeps English speech in English', async (t) => {
  const model = await installed(
    t,
    cohereArabic,
    'Cohere Transcribe Arabic is not installed',
  );
  if (model === undefined) return;

  const arabic = await transcribe(
    model,
    'Majed',
    'مرحبا، هذه رسالة صوتية قصيرة من صديقك.',
  );
  const english = await transcribe(
    model,
    'Samantha',
    'Please bring the blue umbrella when you come to the library tomorrow morning.',
  );

  assert.match(arabic, /رسالة صوتية/);
  assert.doesNotMatch(arabic, /[A-Z]/i);
  assert.match(english, /blue umbrella/i);
  assert.match(english, /library/i);
  assert.doesNotMatch(english, /\p{Script=Arabic}/u);
});

test('Cohere Transcribe Arabic transcribes a voice note of over two minutes word for word, with nothing lost where it is cut', async (t) => {
  const places = ['London', 'Paris', 'Tokyo', 'Berlin', 'Madrid', 'Rome'];
  const things = ['a warm coat', 'fresh bread', 'a paper map', 'green tea'];
  const people = ['a teacher', 'a fisherman', 'a painter', 'a doctor'];
  const said = [
    ...places,
    ...['Cairo', 'Dubai', 'Sydney', 'Toronto', 'Chicago', 'Boston'],
    ...['Seattle', 'Denver', 'Dallas', 'Miami', 'Vienna', 'Prague'],
    ...['Dublin', 'Lisbon', 'Athens', 'Istanbul', 'Moscow', 'Beijing'],
    ...['Seoul', 'Bangkok', 'Singapore', 'Mumbai', 'Delhi', 'Nairobi'],
  ]
    .map((place, index) => {
      const thing = things[index % 4];
      const person = people[(index * 3) % 4];
      if (thing === undefined || person === undefined)
        throw new RangeError('a list has fewer than four entries');
      return `Next we reached ${place}, where we bought ${thing} and talked with ${person} about the weather.`;
    })
    .join(' ');

  const model = await installed(
    t,
    cohereArabic,
    'Cohere Transcribe Arabic is not installed',
  );
  if (model === undefined) return;

  const heard = await transcribe(model, 'Samantha', said);

  // Articles are left out: the model sometimes writes "the" for "a".
  const words = (text: string) =>
    (text.toLowerCase().match(/[a-z]+/g) ?? []).filter(
      (word) => word !== 'a' && word !== 'the',
    );
  const transcript = words(heard);
  const missing = [];
  let at = 0;
  for (const word of words(said)) {
    const found = transcript.slice(at, at + 3).indexOf(word);
    if (found === -1) missing.push(word);
    else at += found + 1;
  }
  assert.deepEqual(missing, []);
});

test('a model told no language, such as Whisper, recognizes English speech itself', async (t) => {
  const model = await installed(
    t,
    ({ configuration }) => configuration.language === undefined,
    'no speech model that is told no language is installed',
  );
  if (model === undefined) return;

  const english = await transcribe(
    model,
    'Samantha',
    'Please bring the blue umbrella when you come to the library tomorrow morning.',
  );

  assert.match(english, /blue umbrella/i);
});
