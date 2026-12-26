import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';

import { TemporaryFiles } from '@zukhruf/fs';
import {
  Fixed,
  JobFailedError,
  NoEviction,
  Parallel,
  Pool,
  PoolWorkers,
} from '@zukhruf/pool';

import { visionKind } from '../vision-kind.ts';
import { ImageFormat } from './image-format.ts';

// The worker is a stand-in that fails as VisionWorker does for an image that
// Vision cannot read, so this test needs no Mac. The tests of the real worker
// are in ../image-format.test.ts.
test('a failed read says why in its message, and names the job only in its cause', async () => {
  await using directory = await new TemporaryFiles().directory(
    'vision-failure-',
  );
  const store = join(directory.path, 'store.sqlite');
  await using _workers = new PoolWorkers({
    kind: visionKind,
    store,
    clock: globalThis,
    size: new Fixed(1),
    startup: new Parallel(),
    eviction: new NoEviction(),
    create: () => {
      const exited = Promise.withResolvers<{ exitCode: number }>();
      return {
        run: () =>
          Promise.reject(new Error('Cannot read image: Vision failed')),
        exited: () => exited.promise,
        kill: () => exited.resolve({ exitCode: 0 }),
        close: async () => exited.resolve({ exitCode: 0 }),
      };
    },
  });
  await using ocr = new Pool({ kind: visionKind, store, clock: globalThis });

  const read = new ImageFormat(ocr).text(join(directory.path, 'corrupt.png'));

  await assert.rejects(read, (error) => {
    assert.ok(Error.isError(error));
    assert.equal(error.message, 'Cannot read image: Vision failed');
    assert.ok(error.cause instanceof JobFailedError);
    return true;
  });
});
