// REGEX_COMMIT_HASH of huggingface_hub (file_download.py): any other revision is
// the name of a ref.
const commit = /^[0-9a-f]{40}$/;

export function isCommit(text: string): boolean {
  return commit.test(text);
}
