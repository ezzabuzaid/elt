import { matchesGlob } from 'node:path';

import type { PartReader } from './container-format.ts';
import { PackageFormat } from './package-format.ts';
import { WorksheetFormat } from './worksheet-format.ts';

// An Excel workbook: its shared strings, the values of its sheets and its
// pictures, which an ImageFormat reads. The styles, the theme, the calculation
// chain, the document properties and the relationships are left out.
export class WorkbookFormat extends PackageFormat {
  readonly identity = 'workbook-v1';
  protected override readonly extensions = ['xlsx'];
  protected override readonly content = ['xl/sharedStrings.xml', 'xl/media/**'];
  readonly #worksheet = new WorksheetFormat();

  override reader(inside: string): PartReader {
    return matchesGlob(inside, 'xl/worksheets/sheet*.xml')
      ? this.#worksheet
      : super.reader(inside);
  }
}
