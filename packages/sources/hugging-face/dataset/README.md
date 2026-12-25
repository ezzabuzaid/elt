# @eltjs/source-hugging-face-dataset

This elt source loads a Hugging Face dataset that `hf download` put on this disk, or a folder in the same layout. Each config of the dataset is a stream. It uses no network.

```ts
import { CachedDataset } from '@eltjs/sdk-hugging-face-dataset';
import { HuggingFaceDatasetSource } from '@eltjs/source-hugging-face-dataset/hugging-face-dataset-source';

const mbpp = new HuggingFaceDatasetSource({
  name: 'mbpp',
  dataset: new CachedDataset({
    cache: '/Users/me/.cache/huggingface/hub',
    repository: 'google-research-datasets/mbpp',
    revision: 'main',
  }),
});
```

The key of a row is its `split`, its `file` and its `row` in that file. A run reads the listing of the commit, opens only the files that changed, and deletes the rows of the files that the commit does not have any more. When a file of the commit is not on the disk yet, the run fails and deletes nothing.

Every file of a config has to be a Parquet file. The names of a `ClassLabel` are in the description of its column, and the column has the numbers.

The package is private and not finished.

The words have one meaning each. See the glossary in [CONTEXT.md](./CONTEXT.md).
