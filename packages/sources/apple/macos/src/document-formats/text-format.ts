import { extname, resolve } from 'node:path';

import { Command, ExitError } from '@zukhruf/process';

import { DocumentFormat } from './document-format.ts';
import type { FileHead } from './file-head.ts';

// Native textutil formats, as advertised by /usr/bin/textutil -help.
const textutilFormats = ['txt', 'rtf', 'html', 'doc', 'docx', 'odt', 'wordml'];

export class TextFormat extends DocumentFormat {
  readonly identity = 'text-v1';
  protected override readonly extensions = [...textutilFormats, 'md'];

  // RTF is the one text format that names itself in its leading bytes.
  protected override hasSignature(head: FileHead): boolean {
    return head.ascii.startsWith('{\\rtf');
  }

  override async text(path: string): Promise<string> {
    const run = await new Command(
      '/usr/bin/textutil',
      [
        ...['-convert', 'txt', '-format', textutilFormat(path)],
        ...['-stdout', '-noload', '-nostore', '--', resolve(path)],
      ],
      { name: 'textutil', env: {}, clock: globalThis },
    ).run();
    if (run.exitCode !== 0) throw new ExitError('textutil', run);
    // textutil reports read/format errors on stderr with exit code zero.
    if (run.stderr !== '') throw new Error(run.stderr.trim());
    return run.stdout;
  }
}

// textutil reads Markdown as plain text; a file known only by its leading
// bytes is RTF.
function textutilFormat(path: string): string {
  const extension = extname(path).slice(1).toLowerCase();
  if (extension === 'md') return 'txt';
  return textutilFormats.includes(extension) ? extension : 'rtf';
}
