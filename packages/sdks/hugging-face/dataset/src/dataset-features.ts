import { z } from 'zod';

// What `datasets` says of a column, or of a part of one.
export type DatasetFeature =
  // The values are numbers from 0, and each one is the place of its name.
  | {
      readonly kind: 'class-label';
      readonly names: readonly [string, ...string[]];
    }
  | { readonly kind: 'image' }
  // The rate is the one that `datasets` decodes to, and the bytes can have another
  // one. undefined when it keeps that of the bytes.
  | { readonly kind: 'audio'; readonly samplingRate: number | undefined }
  | { readonly kind: 'list'; readonly item: DatasetFeature }
  | {
      readonly kind: 'struct';
      readonly fields: ReadonlyMap<string, DatasetFeature>;
    }
  // Any other feature by its name in `datasets`, such as Value, and one of the
  // above in a form that is not known.
  | { readonly kind: 'other'; readonly type: string };

// An entry of the key-value metadata of a Parquet footer.
export interface FooterEntry {
  readonly key: string;
  readonly value: string | null;
}

// What `datasets` says of the columns of one Parquet file. It only describes: the
// types of the columns are those of the file.
export type FooterFeatures =
  | {
      readonly kind: 'described';
      readonly columns: ReadonlyMap<string, DatasetFeature>;
    }
  // The footer has no text of `datasets`: another program wrote the file.
  | { readonly kind: 'absent' }
  | { readonly kind: 'unreadable'; readonly reason: string };

const list = (item: DatasetFeature) => ({ kind: 'list' as const, item });

const feature: z.ZodType<DatasetFeature> = z.lazy(() =>
  z.union([known, other, oldList, struct]),
);

const known = z.discriminatedUnion('_type', [
  z
    .object({
      _type: z.literal('ClassLabel'),
      names: z.tuple([z.string()], z.string()),
    })
    .transform(({ names }) => ({ kind: 'class-label' as const, names })),
  z
    .object({ _type: z.literal('Image') })
    .transform(() => ({ kind: 'image' as const })),
  z
    .object({
      _type: z.literal('Audio'),
      sampling_rate: z.number().nullish(),
    })
    .transform(({ sampling_rate }) => ({
      kind: 'audio' as const,
      samplingRate: sampling_rate ?? undefined,
    })),
  z
    .object({ _type: z.literal(['List', 'LargeList']), feature })
    .transform((written) => list(written.feature)),
  // Of an older `datasets`. A file has the struct of lists that it wrote for a
  // sequence of a struct, and not a list of structs.
  z
    .object({ _type: z.literal('Sequence'), feature })
    .transform(({ feature: item }) =>
      item.kind === 'struct'
        ? {
            kind: 'struct' as const,
            fields: new Map(
              Array.from(item.fields, ([name, field]) => [name, list(field)]),
            ),
          }
        : list(item),
    ),
]);

const other = z
  .object({ _type: z.string() })
  .transform(({ _type }) => ({ kind: 'other' as const, type: _type }));

// `[feature]`, which an older `datasets` wrote for a list.
const oldList = z.tuple([feature]).transform(([item]) => list(item));

const fields = z
  .record(z.string(), feature)
  .transform((written) => new Map(Object.entries(written)));

// After `other`: a struct can have a field with the name `_type`, whose value is
// then a feature and no text.
const struct = fields.transform((written) => ({
  kind: 'struct' as const,
  fields: written,
}));

const json = z.string().transform((text, context): unknown => {
  try {
    return JSON.parse(text);
  } catch (error) {
    if (!(error instanceof SyntaxError)) throw error;
    context.addIssue({ code: 'custom', message: error.message });
    return z.NEVER;
  }
});

// `ArrowWriter._build_metadata` of `datasets` (arrow_writer.py).
const footer = json.pipe(z.object({ info: z.object({ features: fields }) }));

export function parseDatasetFeatures(
  metadata: readonly FooterEntry[],
): FooterFeatures {
  const text = metadata.find(({ key }) => key === 'huggingface')?.value;
  if (text === undefined || text === null) return { kind: 'absent' };
  const { data, error } = footer.safeParse(text);
  return error === undefined
    ? { kind: 'described', columns: data.info.features }
    : { kind: 'unreadable', reason: z.prettifyError(error) };
}
