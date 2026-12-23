# Each pass lists the whole folder, and an event only starts a pass

Amended on 2026-12-23 (#7168): each folder has a change signal of its own, and a folder that did not answer yet is not asked again. One folder that hangs, such as a network folder, thus holds one of the 4 threads of Node, and the others keep their signals.

Status: Accepted 2026-12-22 (backlog #7168).

Decision-makers: the elt session of #7168, from measurements. Ezz chose macOS and Linux.

Backlog #7168 proposed to keep the last FSEvents event ID as the checkpoint and to read the events since it. A source that trusts events is edge-triggered: one lost event is one change that never loads. A source that reads the present state is level-triggered, as a thermostat that reads the temperature again and again.

## Decision

A pass lists every file and its stat, and `diffSnapshot` finds what changed. The change signal is a number that moves with each change event and with a timer. On macOS the events come from `fs.watch` with `recursive`, and the timer moves every hour. On Linux only the timer moves, every minute. macOS starts to watch some time after `fs.watch` returns and does not say when, so the first check after a watcher opens counts as a change: the pass that follows finds what changed in between. A folder that is missing reads as unavailable and does not fail the signal, so its return is a change.

## Considered Options

- **The FSEvents journal, through `getEventsSince` of `@parcel/watcher` 2.6.0.** It loses changes with no error, and it exists only on macOS. On Linux the same call walks the whole tree.
- **`fs.watch` with `recursive` on Linux.** A folder that becomes unreadable throws an error that no listener catches, which stops the process.
- **A timer alone on macOS.** A change would wait for the timer, or idle folders would be listed every minute.

## Consequences

- The change that the first check counts costs one listing at the start of each watch. The loss that it covers was seen in one test run on a Mac under load, and in the probe of 40 watches, not with one source at rest.
- A process has one FSEvents stream for all its watches, and Node starts it again from now when a watch opens or closes (`uv__fsevents_reschedule` in libuv). A change in that moment can be lost for each watch of the process. The timer finds it.
- The cost of a pass grows with the number of files, not with the number of changes.
- A change in one folder lists all the folders of the source.
- A journal can come later as a way to list less. It can never be the only evidence of a change.

## Confirmation

Measured on 2026-12-22 (Linux 6.18, ext4, Node 26.15.0; macOS 27.2.1, APFS, Node 26.12.1; warm cache):

| Probe                                                                                                | Result                                                                             |
| ---------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------- |
| List and stat, Linux                                                                                 | 2,037,066 files in 5.9 s                                                           |
| List and stat, macOS                                                                                 | 282,638 files in 4.9 s                                                             |
| A pass with no change through elt, Linux                                                             | 300,000 files in 5.4 s and 11.0 s                                                  |
| macOS journal, from an old event ID                                                                  | 64 events for more than 4,000 files, no error                                      |
| macOS journal, from an event ID of the future                                                        | 0 events, no error                                                                 |
| `fs.watch` on Linux, a folder becomes unreadable                                                     | uncaught `EACCES`                                                                  |
| macOS, an edit at once after `fs.watch` returns, 40 watches that open together in one process        | no event in 33 of 40 tries, and in 40 of 40 on a busy Mac; none missed after 20 ms |
| The same edit, one source with 1 folder and with 5 folders, or while a second source opens its watch | an event in each of 75 tries                                                       |
| An event dropped on purpose, then the timer                                                          | the file loaded at the next tick                                                   |
