import { readdir } from 'node:fs/promises';
import { basename, extname, join, relative } from 'node:path';

import { TemporaryFiles } from '@zukhruf/fs';
import { DeprecatedRevisionError } from '@zukhruf/pool';

import {
  type DocumentFile,
  DocumentParser,
  EscalatedFailure,
} from '@eltjs/elt';

import { ArchiveFormat } from './document-formats/archive-format.ts';
import {
  ContainerFormat,
  type PartFormat,
} from './document-formats/container-format.ts';
import type { DocumentFormat } from './document-formats/document-format.ts';
import { FileHead } from './document-formats/file-head.ts';
import { PdfFormat } from './document-formats/pdf-format.ts';
import { PlainTextFormat } from './document-formats/plain-text-format.ts';
import { PresentationFormat } from './document-formats/presentation-format.ts';
import { TextFormat } from './document-formats/text-format.ts';
import { VCardFormat } from './document-formats/vcard-format.ts';
import { WalletPassFormat } from './document-formats/wallet-pass-format.ts';
import { WorkbookFormat } from './document-formats/workbook-format.ts';
import { XmlFormat } from './document-formats/xml-format.ts';

// Containers inside containers deeper than this fail the file, as Apache
// Tika limits the depth of embedded documents.
const deepest = 8;

// The text of one file in a parsed file: path is where it sits inside the
// parsed file, empty for the parsed file itself.
type Part = { readonly path: string; readonly text: string };

export class MacOSDocumentParser extends DocumentParser {
  readonly #formats: readonly (DocumentFormat | ContainerFormat)[];
  // Text known by its content alone, as libmagic and Apache Tika fall back to
  // text/plain: asked only when no format claims a file.
  readonly #fallback = new PlainTextFormat();

  constructor(additionalFormats: readonly DocumentFormat[] = []) {
    const formats = [
      new PdfFormat(),
      new TextFormat(),
      new VCardFormat(),
      new XmlFormat(),
      new ArchiveFormat(),
      new PresentationFormat(),
      new WorkbookFormat(),
      new WalletPassFormat(),
      ...additionalFormats,
    ];
    super(
      JSON.stringify([
        'macos-document',
        ...formats.map(({ identity }) => identity),
        new PlainTextFormat().identity,
      ]),
    );
    this.#formats = formats;
    Object.freeze(this);
  }

  // Hosts supply ImageFormat with their OCR pool and AudioFormat with their
  // speech model. A container's text is the text of each file it holds that
  // the container reads, under its path in the container. Unrecognized files,
  // locked PDFs and files without recognizable text return null. Unreadable files throw. A pool
  // whose store holds a newer revision of its kind is deprecated, and the
  // host must start again on the newer code (pool ADR 0022), so its error
  // escalates: no row of the file fails (elt ADR 0037).
  override async parse(
    path: string,
    signal?: AbortSignal,
  ): Promise<string | null> {
    try {
      const parts = await this.#parts(path, basename(path), 0, signal);
      if (parts.length === 0) return null;
      const [only] = parts;
      if (parts.length === 1 && only?.path === '') return only.text;
      return parts.map(({ path, text }) => `${path}\n${text}`).join('\n\n');
    } catch (error) {
      if (error instanceof DeprecatedRevisionError)
        throw new EscalatedFailure(error);
      throw error;
    }
  }

  // A container's text depends on every format that reads the files it
  // holds, so it is named by the whole parser.
  override async identityFor(file: DocumentFile): Promise<string | null> {
    const head = new FileHead(await file.head(FileHead.length));
    const format = await this.#format(file.name, head);
    if (format === undefined) return null;
    return format instanceof ContainerFormat ? this.identity : format.identity;
  }

  // name: the file the caller asked for, which a failure names.
  async #parts(
    path: string,
    name: string,
    depth: number,
    signal?: AbortSignal,
  ): Promise<Part[]> {
    signal?.throwIfAborted();
    const format = await this.#format(path, await FileHead.read(path));
    signal?.throwIfAborted();
    if (format === undefined) return [];
    if (!(format instanceof ContainerFormat))
      return this.#text(format, path, signal);
    if (depth === deepest)
      throw new Error(
        `${name} holds archives nested more than ${deepest} deep.`,
      );
    await using folder = await new TemporaryFiles().directory('macos-parts-');
    await format.unpack(path, folder.path, signal);
    // Only regular files: a symbolic link in the container could name a file
    // outside it.
    const held = (
      await readdir(folder.path, {
        recursive: true,
        withFileTypes: true,
      })
    )
      .filter((entry) => entry.isFile())
      .map((entry) => join(entry.parentPath, entry.name))
      .sort();
    const parts: Part[] = [];
    for (const file of held) {
      const inside = relative(folder.path, file);
      const reader = format.reader(inside);
      if (reader === 'skipped') continue;
      const read =
        reader === 'found'
          ? await this.#parts(file, name, depth + 1, signal)
          : await this.#text(reader, file, signal);
      for (const part of read)
        parts.push({
          path: part.path === '' ? inside : join(inside, part.path),
          text: part.text,
        });
    }
    return parts;
  }

  async #text(
    format: PartFormat,
    path: string,
    signal?: AbortSignal,
  ): Promise<Part[]> {
    const text = await format.text(path, signal);
    return text === null ? [] : [{ path: '', text }];
  }

  async #format(
    name: string,
    head: FileHead,
  ): Promise<DocumentFormat | ContainerFormat | undefined> {
    // The name first, then the content, so no order of the formats decides:
    // a Word document is a zip, but its extension names TextFormat.
    const extension = extname(name).slice(1).toLowerCase();
    const named = this.#formats.find((format) => format.names(extension));
    if (named !== undefined) return named;
    for (const format of this.#formats)
      if (await format.recognizes(head)) return format;
    return (await this.#fallback.recognizes(head)) ? this.#fallback : undefined;
  }
}
