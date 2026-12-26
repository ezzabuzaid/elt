import { JSDOM } from 'jsdom';
import { MathMLToLaTeX } from 'mathml-to-latex';

/**
 * Leaves one copy of each formula of a page: its MathML, with its TeX in
 * MathML's alttext attribute.
 */
export function nameFormulas(document: Document) {
  for (const math of document.querySelectorAll('math')) {
    const tex =
      math.querySelector('annotation[encoding="application/x-tex"]')
        ?.textContent ??
      math.getAttribute('alttext') ??
      MathMLToLaTeX.convert(math.outerHTML);
    // A bar would end the cell of a Markdown table that holds it.
    const written = math.closest('td, th')
      ? tex.replace(/\\?\|/g, (bar) =>
          bar === '|' ? String.raw`\vert ` : String.raw`\Vert `,
        )
      : tex;
    math.setAttribute('alttext', written.replace(/\s+/g, ' ').trim());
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

// Unicode keeps these two for a program's own use, so no page's text has them.
const token = (index: number) => `\uFDD0${index}\uFDD1`;

/**
 * Takes the formulas out of an article's HTML for a converter that would
 * escape their TeX or read their MathML as words. write() puts each one into
 * the converted text, between the dollar signs that GitHub and Pandoc read.
 */
export function withoutFormulas(content: string) {
  const prose = JSDOM.fragment(content);
  const formulas: string[] = [];
  for (const math of prose.querySelectorAll('math')) {
    const tex = math.getAttribute('alttext');
    if (tex === null) continue;
    const sign = math.getAttribute('display') === 'block' ? '$$' : '$';
    math.replaceWith(token(formulas.length));
    formulas.push(`${sign}${tex}${sign}`);
  }
  const holder = prose.ownerDocument.createElement('div');
  holder.append(prose);
  return {
    html: holder.innerHTML,
    write: (text: string) =>
      formulas.reduce(
        (written, formula, index) =>
          written.replace(token(index), () => formula),
        text,
      ),
  };
}
