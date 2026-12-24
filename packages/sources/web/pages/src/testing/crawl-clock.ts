import { type TimerId, createClock } from '@sinonjs/fake-timers';

// The clock of the runs, which the test moves: the waits of an origin take no
// real time, and the clock moves by the length of each wait, also on a busy
// machine. A real timer waits whole milliseconds and at least one, so a wait
// here lasts its length rounded up; a fake timer shorter than a millisecond
// would end at once, and the crawl would wait for the rest again and again.
export function clock(now: number) {
  const fake = createClock(now);
  const timers = new Map<object, TimerId>();
  return {
    fake,
    Date: fake.Date,
    // fake.performance is any; its now() reads this same time.
    performance: {
      now: () => {
        const [seconds = 0, nanoseconds = 0] = fake.hrtime();
        return seconds * 1000 + nanoseconds / 1e6;
      },
    },
    setTimeout: (callback: () => void, ms: number) => {
      const timer = {};
      timers.set(
        timer,
        fake.setTimeout(() => {
          timers.delete(timer);
          callback();
        }, Math.ceil(ms)),
      );
      return timer;
    },
    clearTimeout: (timer: unknown) => {
      if (!(timer instanceof Object)) return;
      fake.clearTimeout(timers.get(timer));
      timers.delete(timer);
    },
  };
}
