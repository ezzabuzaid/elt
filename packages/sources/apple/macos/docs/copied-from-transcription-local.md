# Code copied from transcription-local

A job that a worker of `@zukhruf/pool` fails rejects with a `JobFailedError`. Its message says only which job failed, and its `cause` has the worker's reason (ADR 0019 of the pool). elt stores the message of a parse failure as the reason and folds equal messages, so a caller of a parser or of a model must get the worker's reason as the message. `@eltjs/transcription-local` translates the error in `packages/transcription-local/src/local-transcription-model.ts` (`#transcribe`). This package keeps its own copy of that knowledge in `src/document-formats/image-format.ts` (`text`), and does not share it yet.

The reason is the Rule of Three. It counts places, not packages. Code that a second place needs is copied, and it is extracted only when a third place needs it. The count says when, never the shape. When a third place sends a job to a pool and must give its caller the worker's reason, the shared part gets one home (backlog #11237). Until then, a fix in one copy is made in the other copy too, and the commit names both files. This note is the input for that step.

## Copied without a change

- The catch reads the class, never the text: `error instanceof JobFailedError`. Every other error passes unchanged, such as a cancelled job or a disposed pool.
- The new error is a plain `Error` whose message is `error.cause.message`, and whose `cause` is the `JobFailedError`. So the reason is the message, and the job's identifier stays in the chain.

## Copied with changes

- The call. transcription-local sends `{ path }` of a WAV file to the pool of speech engines and returns the transcript. This package sends `{ path: resolve(path) }` of an image to the pool of Vision workers and returns its text.
  Why: each pool has its own kind of job.
- The place. transcription-local has a private method for the call, because `doGenerate` does more than the call. This package has the catch in `text`, which does nothing else.
