// Which dataset an error is about, as the caller asked for it.
export type DatasetReference =
  | {
      readonly kind: 'cached';
      // `<owner>/<name>`.
      readonly repository: string;
      readonly revision: string;
    }
  | { readonly kind: 'folder'; readonly root: string };
