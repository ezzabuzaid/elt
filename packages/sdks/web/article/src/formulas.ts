import { type DOMWindow, JSDOM } from 'jsdom';
import { MathMLToLaTeX } from 'mathml-to-latex';

/**
 * Leaves one copy of each formula of a page: its MathML, with its TeX in
 * MathML's alttext attribute. A formula that gives no TeX has no alttext, and
 * reads as the words of its MathML.
 */
export function nameFormulas({ document, XMLSerializer }: DOMWindow) {
  // The converter reads XML, which has no &nbsp; of HTML.
  const xml = new XMLSerializer();
  for (const math of document.querySelectorAll('math')) {
    const annotated = math.querySelector(
      'annotation[encoding="application/x-tex"]',
    );
    const tex =
      oneLine(annotated?.textContent ?? '') ||
      oneLine(math.getAttribute('alttext') ?? '') ||
      oneLine(convertedMathML(xml.serializeToString(math)));
    if (tex === '') math.removeAttribute('alttext');
    else math.setAttribute('alttext', tex);
    // A sanitizer drops these elements and keeps their text, the TeX again.
    for (const annotation of math.querySelectorAll(
      'annotation, annotation-xml',
    ))
      annotation.remove();
    // KaTeX and MathJax wrap the MathML, and put a drawing of the formula
    // beside the wrapper, hidden from the readers that MathML serves.
    const wrapper = math.parentElement;
    if (wrapper?.childNodes.length !== 1) continue;
    const drawings = wrapper.parentElement?.querySelectorAll(
      ':scope > [aria-hidden="true"]',
    );
    for (const drawing of drawings ?? []) drawing.remove();
  }
}

/** The TeX of a formula's MathML, empty when an element of it lacks a part, such as a fraction with no denominator. */
function convertedMathML(math: string) {
  try {
    return MathMLToLaTeX.convert(math);
  } catch (error) {
    if (Error.isError(error) && error.name === 'InvalidNumberOfChildrenError')
      return '';
    throw error;
  }
}

// An odd number of backslashes escapes what follows them; a pair is a row break.
const pairs = String.raw`(?<!\\)((?:\\\\)*)`;
const comment = new RegExp(String.raw`${pairs}%.*\n`, 'g');
const lastSpaces = new RegExp(String.raw`${pairs}(?:\\ )*\\$`);

/** TeX on one line, as Markdown needs it: a comment ends with its line, so it goes first. */
function oneLine(tex: string) {
  return tex
    .replace(comment, '$1 ')
    .replace(/\s+/g, ' ')
    .trim()
    .replace(lastSpaces, '$1')
    .trim();
}

// Unicode keeps these two for a program's own use, so no page's text has them.
const token = (index: number) => `\uFDD0${index}\uFDD1`;

/**
 * Takes the formulas out of an article's HTML for a converter that would
 * escape their TeX or read their MathML as words. text() and markdown() put
 * each one into the converted text, between the dollar signs that GitHub and
 * Pandoc read.
 */
export function withoutFormulas(content: string) {
  const prose = JSDOM.fragment(content);
  const formulas: { readonly tex: string; readonly inCell: boolean }[] = [];
  for (const math of prose.querySelectorAll('math[alttext]')) {
    const sign = math.getAttribute('display') === 'block' ? '$$' : '$';
    const inCell = math.closest('td, th') !== null;
    const tex = `${sign}${math.getAttribute('alttext') ?? ''}${sign}`;
    math.replaceWith(token(formulas.length));
    formulas.push({ tex, inCell });
  }
  const holder = prose.ownerDocument.createElement('div');
  holder.append(prose);
  const write = (converted: string, cellForm: (tex: string) => string) =>
    formulas.reduce(
      (text, { tex, inCell }, index) =>
        text.replace(token(index), () => (inCell ? cellForm(tex) : tex)),
      converted,
    );
  return {
    html: holder.innerHTML,
    text: (converted: string) => write(converted, (tex) => tex),
    markdown: (converted: string) => write(converted, escapedBars),
  };
}

/** A bar ends the cell of a Markdown table unless a backslash stands before it, so TeX's own \| takes its longer name. */
function escapedBars(tex: string) {
  return tex
    .replace(/\\\\|\\\||\|/g, (part) => {
      if (part === '|') return String.raw`\|`;
      return part === String.raw`\|` ? String.raw`\Vert ` : part;
    })
    .replace(/ (?=\$+$)/, '');
}
