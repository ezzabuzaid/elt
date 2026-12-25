# source-hugging-face-dataset

A host wants the tables of a Hugging Face dataset in its database. This source gives them as streams. This glossary is not finished, as the package is not. The words of the disk, such as revision, listing, config and split, are those of [sdk-hugging-face-dataset](../../../sdks/hugging-face/dataset/CONTEXT.md).

## Language

**Config table**:
The files of one config, each with its split, as one stream (`src/config-table.ts`).

**Feature**:
What the library `datasets` says of a column in the footer of a file, under the key `huggingface`. It only describes: the type of a column comes from the file. The SDK reads it (`parseDatasetFeatures`).

**Comment**:
A sentence that a feature gives for the description of a column, such as `0 is neg, 1 is pos.` (`src/feature-comment.ts`).

**Undeclared**:
Said of a data file that no config names. `extraction_coverage` lists them.
