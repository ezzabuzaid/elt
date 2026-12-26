// The elements of HTML that start text of their own; every other one, such as
// a span or a link, is part of the text around it.
const blocks = new Set(
  'address article aside blockquote caption dd details div dl dt fieldset figcaption figure footer form h1 h2 h3 h4 h5 h6 header li main ol p pre section summary table td th tr ul'.split(
    ' ',
  ),
);
const unread = new Set('nav noscript script style template'.split(' '));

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
    const heading = spaced(title ?? '');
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
    return [
      ...new Set(source.filter((text) => !kept.has(text) && text !== heading)),
    ];
  }
}

/** The text of each block below root, without the text of the blocks inside it. */
function textBlocks(root: ParentNode) {
  const texts = new Map<Node, string>();
  // A list of its own, as a page can nest deeper than the call stack.
  const open: { readonly node: Node; readonly block: Node }[] = [
    { node: root, block: root },
  ];
  for (let next = open.pop(); next !== undefined; next = open.pop()) {
    const { node, block } = next;
    // XHTML and SVG write the names of their elements in lower case, HTML in
    // upper case; localName is lower case in all of them.
    const name = isElement(node) ? node.localName : '';
    if (node.nodeType === node.TEXT_NODE || name === 'br')
      texts.set(block, `${texts.get(block) ?? ''}${node.nodeValue ?? ' '}`);
    if (isElement(node) && !isRead(node)) continue;
    const own = blocks.has(name) ? node : block;
    for (let child = node.lastChild; child; child = child.previousSibling)
      open.push({ node: child, block: own });
  }
  return [...texts.values()].map(spaced).filter(Boolean);
}

function spaced(text: string) {
  return text.replace(/\s+/g, ' ').trim();
}

function isRead(element: Element) {
  return (
    !unread.has(element.localName) &&
    element.getAttribute('role') !== 'navigation' &&
    !element.hasAttribute('hidden')
  );
}

function isElement(node: Node): node is Element {
  return node.nodeType === node.ELEMENT_NODE;
}
