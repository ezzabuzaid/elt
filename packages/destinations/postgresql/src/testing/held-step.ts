import { Latch } from '@zukhruf/async';

// A step of a test source's read that waits until the test releases it, and a
// promise that settles once the read reached it.
export function heldStep() {
  const reached = new Latch();
  const released = new Latch();
  return {
    reached: reached.wait(),
    release: () => released.open(),
    step: async () => {
      reached.open();
      await released.wait();
    },
  };
}
