import assert from 'node:assert/strict';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

import { ExitError, StartError } from '@zukhruf/process';

import { TranscriptionWorker } from './transcription-worker.ts';

const helper = fileURLToPath(
  import.meta.resolve('@eltjs/transcription-local/transcribe-local'),
);

test('the check of an engine passes for the engine of this package, and fails for an engine that cannot start or that fails its run', async () => {
  await TranscriptionWorker.check(helper, { env: process.env });

  await assert.rejects(
    TranscriptionWorker.check('/nonexistent/transcribe-local', {
      env: process.env,
    }),
    StartError,
  );
  await assert.rejects(
    TranscriptionWorker.check('/usr/bin/false', { env: process.env }),
    ExitError,
  );
});
