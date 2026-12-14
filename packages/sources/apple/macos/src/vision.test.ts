import assert from 'node:assert/strict';
import { chmod, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { Fixed, NoEviction, Parallel, Pool, PoolWorkers } from '@zukhruf/pool';

import { ImageFormat } from './document-formats/image-format.ts';
import { visionKind } from './vision-kind.ts';
import { VisionWorker } from './vision.ts';

// The stand-in speaks the helper's protocol in place of the helper. A real
// helper loses its place only after 5 minutes of idling while other helpers
// hold every place, which fails the Vision jobs of every other program of the
// Mac for as long as the test runs (#8226).
test('a read whose helper lost its Vision place waits and runs again on a new helper, which reads the text', async () => {
  await using directory = await new TemporaryFiles().directory(
    'vision-lost-place-',
  );
  // Its first two starts warm up and exit 75 on their first read with
  // Vision's refusal on stderr, as the helper does, more than the one retry of
  // visionKind, which a failed read would use up; its third start reads the
  // text.
  const stub = join(directory.path, 'vision-worker');
  const starts = join(directory.path, 'starts');
  await writeFile(
    stub,
    `#!/bin/sh
echo start >> ${JSON.stringify(starts)}
echo '{"ready":true}'
if [ "$(wc -l < ${JSON.stringify(starts)})" -le 2 ]; then
  read -r request
  echo 'Cannot read image: Vision failed: TextRecognition.CRImageReaderError 1' >&2
  exit 75
fi
while read -r request; do echo '{"text":"Meet tomorrow"}'; done
`,
  );
  await chmod(stub, 0o755);
  const store = join(directory.path, 'store.sqlite');
  await using _workers = new PoolWorkers({
    kind: visionKind,
    store,
    clock: globalThis,
    size: new Fixed(1),
    startup: new Parallel(),
    eviction: new NoEviction(),
    create: () =>
      new VisionWorker(stub, { env: process.env, clock: globalThis }),
  });
  await using pool = new Pool({ kind: visionKind, store, clock: globalThis });
  assert.equal(
    await new ImageFormat(pool).text(join(directory.path, 'note.png')),
    'Meet tomorrow',
  );
  assert.equal((await readFile(starts, 'utf8')).split('\n').length - 1, 3);
});
