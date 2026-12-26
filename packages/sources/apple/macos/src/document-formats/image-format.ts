import { resolve } from 'node:path';

import { JobFailedError, type Pool } from '@zukhruf/pool';

import type { VisionRead, VisionText } from '../vision-kind.ts';
import { DocumentFormat } from './document-format.ts';
import type { FileHead } from './file-head.ts';

const heifBrands = ['heic', 'heix', 'hevc', 'mif1', 'msf1', 'avif'];

// The sizes that open a bitmap's info header, BITMAPCOREHEADER to
// BITMAPV5HEADER.
const bitmapHeaderSizes = [12, 40, 52, 56, 64, 108, 124];

export class ImageFormat extends DocumentFormat {
  readonly identity = 'image-v1';
  protected override readonly extensions = [
    'jpg',
    'jpeg',
    'png',
    'gif',
    'heic',
    'heif',
    'tif',
    'tiff',
    'bmp',
    'ico',
    'webp',
  ];

  protected override hasSignature(head: FileHead): boolean {
    const { ascii } = head;
    return (
      head.startsWith(0xff, 0xd8, 0xff) ||
      head.startsWith(0x89, 0x50, 0x4e, 0x47) ||
      ascii.startsWith('GIF87a') ||
      ascii.startsWith('GIF89a') ||
      ascii.startsWith('II*\0') ||
      ascii.startsWith('MM\0*') ||
      head.startsWith(0x00, 0x00, 0x01, 0x00) ||
      (ascii.startsWith('BM') &&
        ascii.slice(6, 10) === '\0\0\0\0' &&
        bitmapHeaderSizes.includes(ascii.charCodeAt(14)) &&
        ascii[15] === '\0') ||
      (ascii.startsWith('RIFF') && ascii.slice(8, 12) === 'WEBP') ||
      (ascii.slice(4, 8) === 'ftyp' && heifBrands.includes(ascii.slice(8, 12)))
    );
  }

  readonly #ocr: Pool<VisionRead, VisionText>;

  constructor(ocr: Pool<VisionRead, VisionText>) {
    super();
    this.#ocr = ocr;
  }

  // The owner of the pool may run in another program, so the path it reads
  // is absolute. A caller of a parser knows no pool: elt stores the message of
  // a failure as the reason and folds equal ones, and the pool's message names
  // only the job (pool ADR 0019). So Vision's own reason is the message.
  override async text(
    path: string,
    signal?: AbortSignal,
  ): Promise<string | null> {
    try {
      const { text } = await this.#ocr.run({ path: resolve(path) }, { signal });
      return text;
    } catch (error) {
      if (error instanceof JobFailedError)
        throw new Error(error.cause.message, { cause: error });
      throw error;
    }
  }
}
