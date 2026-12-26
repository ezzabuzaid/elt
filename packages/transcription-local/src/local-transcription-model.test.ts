import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

import { TemporaryFiles } from '@zukhruf/fs';
import {
  DisposedError,
  Fixed,
  JobFailedError,
  NoEviction,
  OnDemand,
  Parallel,
  Pool,
  PoolWorkers,
} from '@zukhruf/pool';
import { Command, ExitError } from '@zukhruf/process';
import { ZodError } from 'zod';

import { LocalTranscriptionModel } from './local-transcription-model.ts';
import { transcriptionKind } from './transcription-kind.ts';
import { TranscriptionWorker } from './transcription-worker.ts';

const helper = fileURLToPath(
  import.meta.resolve('@eltjs/transcription-local/transcribe-local'),
);

test('real decoding and native model failures reject, and disposing the engines rejects further work', async () => {
  await using directory = await new TemporaryFiles().directory('local-model-');
  const path = join(directory.path, 'silence.aiff');
  const say = await new Command('/usr/bin/say', ['-o', path, '[[slnc 100]]'], {
    env: process.env,
    clock: globalThis,
  }).run();
  if (say.exitCode !== 0) throw new ExitError('say', say);
  const configuration = {
    name: 'cohere-transcribe-arabic-07-2026',
    path: join(directory.path, 'missing.gguf'),
    language: 'ar',
  };
  const kind = transcriptionKind(configuration);
  const store = join(directory.path, 'store.sqlite');
  await using _workers = new PoolWorkers({
    kind,
    store,
    clock: globalThis,
    size: new Fixed(1),
    startup: new Parallel(),
    eviction: new NoEviction(),
    create: () =>
      new TranscriptionWorker(helper, configuration, { env: process.env }),
  });
  await using engines = new Pool({ kind, store, clock: globalThis });
  const model = new LocalTranscriptionModel(configuration, engines, globalThis);
  const audio = await readFile(path);
  await assert.rejects(
    model.doGenerate({ audio, mediaType: 'audio/aiff' }),
    /Local transcription ended/,
  );
  // A failed worker can be recreated for the next request.
  await assert.rejects(
    model.doGenerate({
      audio: audio.toString('base64'),
      mediaType: 'audio/aiff',
    }),
    /Local transcription ended/,
  );
  await assert.rejects(
    model.doGenerate({
      audio: Buffer.from('bad audio'),
      mediaType: 'audio/ogg',
    }),
    /afconvert/,
  );
  await engines[Symbol.asyncDispose]();
  await assert.rejects(
    model.doGenerate({ audio, mediaType: 'audio/aiff' }),
    DisposedError,
  );
});

// The engine is a stand-in, so the test knows the reason word for word. The
// call converts the audio before it sends the job, so the test needs the
// afconvert of a Mac.
test('a failed transcription says why in its message, and names the job only in its cause', async () => {
  await using directory = await new TemporaryFiles().directory('local-model-');
  const path = join(directory.path, 'silence.aiff');
  const say = await new Command('/usr/bin/say', ['-o', path, '[[slnc 100]]'], {
    env: process.env,
    clock: globalThis,
  }).run();
  if (say.exitCode !== 0) throw new ExitError('say', say);
  const configuration = {
    name: 'cohere-transcribe-arabic-07-2026',
    path: '/nonexistent.gguf',
    language: 'ar',
  };
  const kind = transcriptionKind(configuration);
  const store = join(directory.path, 'store.sqlite');
  await using _workers = new PoolWorkers({
    kind,
    store,
    clock: globalThis,
    size: new Fixed(1),
    startup: new Parallel(),
    eviction: new NoEviction(),
    create: () => {
      const exited = Promise.withResolvers<{ exitCode: number }>();
      return {
        run: () => Promise.reject(new Error('Cannot decode the speech')),
        exited: () => exited.promise,
        kill: () => exited.resolve({ exitCode: 0 }),
        close: async () => exited.resolve({ exitCode: 0 }),
      };
    },
  });
  await using engines = new Pool({ kind, store, clock: globalThis });
  const model = new LocalTranscriptionModel(configuration, engines, globalThis);

  const transcription = model.doGenerate({
    audio: await readFile(path),
    mediaType: 'audio/aiff',
  });

  await assert.rejects(transcription, (error) => {
    assert.ok(Error.isError(error));
    assert.equal(error.message, 'Cannot decode the speech');
    assert.ok(error.cause instanceof JobFailedError);
    return true;
  });
});

test('a cancelled call never borrows an engine and invalid configuration is refused', async () => {
  await using directory = await new TemporaryFiles().directory('local-model-');
  const configuration = {
    name: 'cohere-transcribe-arabic-07-2026',
    path: '/nonexistent.gguf',
    language: 'ar',
  };
  const kind = transcriptionKind(configuration);
  const store = join(directory.path, 'store.sqlite');
  let engines = 0;
  await using _workers = new PoolWorkers({
    kind,
    store,
    clock: globalThis,
    size: new Fixed(1),
    startup: new OnDemand(),
    eviction: new NoEviction(),
    create: () => {
      engines++;
      return new TranscriptionWorker(helper, configuration, {
        env: process.env,
      });
    },
  });
  await using pool = new Pool({ kind, store, clock: globalThis });
  const model = new LocalTranscriptionModel(configuration, pool, globalThis);
  await assert.rejects(
    model.doGenerate({
      audio: new Uint8Array(),
      mediaType: 'audio/wav',
      abortSignal: AbortSignal.abort(),
    }),
    { name: 'AbortError' },
  );
  assert.equal(engines, 0);
  const refuses = (field: string) => (error: unknown) =>
    error instanceof ZodError &&
    error.issues.length === 1 &&
    error.issues[0]?.path.join('.') === field;
  assert.throws(
    () =>
      LocalTranscriptionModel.parse({
        name: 'cohere-transcribe-arabic-07-2026',
        path: '/models/cohere.gguf',
        language: '',
      }),
    refuses('language'),
  );
  assert.throws(
    () =>
      LocalTranscriptionModel.parse({
        name: 'cohere-transcribe-arabic-07-2026',
        path: '',
        language: 'ar',
      }),
    refuses('path'),
  );
});

test('a model is named by its name and language, not by where its file is, so a store moved to another Mac keeps its transcripts', async () => {
  await using directory = await new TemporaryFiles().directory('local-model-');
  // Naming a model sends no job, so no host offers workers.
  await using engines = new Pool({
    kind: transcriptionKind({
      name: 'cohere-transcribe-arabic-07-2026',
      path: '/Users/ada/.cache/huggingface/hub/cohere.gguf',
      language: 'ar',
    }),
    store: join(directory.path, 'store.sqlite'),
    clock: globalThis,
  });
  const at = (
    path: string,
    name = 'cohere-transcribe-arabic-07-2026',
    language = 'ar',
  ) =>
    new LocalTranscriptionModel({ name, path, language }, engines, globalThis);
  const here = at('/Users/ada/.cache/huggingface/hub/cohere.gguf');
  const moved = at('/Users/grace/.cache/huggingface/hub/cohere.gguf');
  const other = at('/Users/ada/.cache/huggingface/hub/cohere.gguf', 'other');
  const english = at(
    '/Users/ada/.cache/huggingface/hub/cohere.gguf',
    'cohere-transcribe-arabic-07-2026',
    'en',
  );

  // A model that detects the language itself is told none.
  const unspecified = new LocalTranscriptionModel(
    {
      name: 'cohere-transcribe-arabic-07-2026',
      path: '/Users/ada/.cache/huggingface/hub/cohere.gguf',
    },
    engines,
    globalThis,
  );

  assert.equal(moved.modelId, here.modelId);
  assert.notEqual(other.modelId, here.modelId);
  assert.notEqual(english.modelId, here.modelId);
  assert.notEqual(unspecified.modelId, here.modelId);
});
