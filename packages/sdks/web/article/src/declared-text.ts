const textBlock =
  'p, li, blockquote, pre, h1, h2, h3, h4, h5, h6, dt, dd, figcaption, caption, td, th, summary';

/**
 * The text blocks inside each article or main that a page declares. An
 * extraction takes the page apart, so they are read before it.
 */
export class DeclaredText {
  readonly #parts: readonly (readonly string[])[];

  constructor(document: Document) {
    this.#parts = [
      ...document.querySelectorAll(
        'article, main, [role="article"], [role="main"]',
      ),
    ].map(textBlocks);
  }

  /**
   * The text blocks that content leaves out of the part that it was taken
   * from, without the title, which an article has in a field of its own; null
   * when no declared part holds it.
   */
  missingFrom(
    content: ParentNode,
    title: string | null | undefined,
  ): readonly string[] | null {
    const kept = new Set(textBlocks(content));
    const held = this.#parts.map((part) =>
      part.reduce(
        (length, text) => length + (kept.has(text) ? text.length : 0),
        0,
      ),
    );
    const most = Math.max(0, ...held);
    if (most === 0) return null;
    // An article inside a main can hold a little less of the content than the
    // main does, such as without a caption, and is still the closer part.
    const source = this.#parts.findLast(
      (_part, index) => (held[index] ?? 0) >= most * 0.9,
    );
    if (source === undefined) return null;
    const heading = spaced(title ?? '');
    return [
      ...new Set(source.filter((text) => !kept.has(text) && text !== heading)),
    ];
  }
}

function textBlocks(root: ParentNode) {
  return [...root.querySelectorAll(textBlock)]
    .filter(
      (element) =>
        !element.querySelector(textBlock) &&
        !element.closest('nav, [role="navigation"], [hidden]'),
    )
    .map((element) => spaced(element.textContent))
    .filter(Boolean);
}

function spaced(text: string) {
  return text.replace(/\s+/g, ' ').trim();
}
