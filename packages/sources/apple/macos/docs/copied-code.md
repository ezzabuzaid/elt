# Code copied between packages

Code that another package also has, as the Rule of Three asks. Make each fix in both places, and name both files in the commit.

## The reason of a failed job as the message

`ImageFormat.text` of `src/document-formats/image-format.ts` keeps the same knowledge as `LocalTranscriptionModel.doGenerate` of `packages/transcription-local/src/local-transcription-model.ts`: the message of the `JobFailedError` of `@zukhruf/pool` names only the job, and its `cause` has the reason. Each throws an error whose message is the reason and whose `cause` is the `JobFailedError`, and passes every other error unchanged. The two were written together (backlog #11183), and nothing differs. A third place extracts it (backlog #11233).

## The worker over a `Coprocess`

`VisionWorker` of `src/vision.ts` keeps the same members over a `Coprocess` of `@zukhruf/process` as `TranscriptionWorker` of `packages/transcription-local/src/transcription-worker.ts`: the `Future` of the started helper (`#helper` here, `#engine` there), `exited()`, `kill()` and `close()`. The first row of `packages/transcription-local/docs/copied-code.md` says what each member does and what differs. A third worker over a `Coprocess` extracts them (backlog #6457).
