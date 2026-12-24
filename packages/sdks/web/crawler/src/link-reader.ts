import { JSDOM, VirtualConsole } from 'jsdom';
import { lexer, walkTokens } from 'marked';
import { z } from 'zod';

import {
  type CrawlRequest,
  type Finding,
  Reader,
  type Visit,
  anchorText,
  isHtml,
  pageText,
} from './reader.ts';
import { httpUrl } from './web-url.ts';

const stateSchema = z.object({
  // Pages admitted beyond the starting and listed pages.
  followed: z.number().int().nonnegative(),
});
type State = z.infer<typeof stateSchema>;

/**
 * Ordinary links in HTML and Markdown pages: on the starting pages' origins,
 * and on every origin from a page that the crawl expands one step.
 */
export class LinkReader extends Reader<never, State> {
  readonly notes = z.never();
  readonly states = stateSchema;
  readonly #limits: { readonly maxDepth: number; readonly maxPages: number };

  constructor(limits: {
    readonly maxDepth: number;
    readonly maxPages: number;
  }) {
    super();
    if (
      ![limits.maxDepth, limits.maxPages].every(
        (value) => Number.isSafeInteger(value) && value >= 0,
      )
    )
      throw new RangeError('Link limits must be non-negative safe integers');
    this.#limits = { ...limits };
  }

  open(): State {
    return { followed: 0 };
  }

  wants(request: CrawlRequest, state: State) {
    if (
      !request.page ||
      request.hops === 0 ||
      request.hops > this.#limits.maxDepth ||
      state.followed >= this.#limits.maxPages ||
      !request.startingOrigin
    )
      return false;
    state.followed++;
    return true;
  }

  read(
    { response, type, request, wanted }: Visit<never>,
    _state: State,
  ): readonly Finding<never>[] | null {
    if (response.statusCode !== 200) return [];
    const markdown = type === 'text/markdown';
    if (!isHtml(type) && !markdown) return [];
    const origin = new URL(response.url).origin;
    const step = request.expand === 'step';
    // A page on another origin gives no links.
    if (!step && !request.startingOrigin) return [];
    // Starting and listed pages always contribute links; others only when
    // admitted, so a page that is not admitted this time is skipped.
    if (!step && request.hops > 0 && !wanted) return null;
    const text = pageText(response);
    const links = markdown
      ? markdownLinks(text)
      : htmlLinks(text, response.url);
    // Each link to a page, as a logo and a name can link one page twice.
    const pages = links.flatMap((link) => {
      const target = httpUrl(link.href, response.url);
      // The crawl keeps from a one-step expansion only the links that match its patterns.
      return target !== null && (step || new URL(target).origin === origin)
        ? [{ url: target, text: link.text }]
        : [];
    });
    return pages.map(({ url, text }) => ({
      url,
      naming: { how: 'link' as const, text },
      lastModified: null,
      published: null,
      localizedVersions: [],
      page: true,
      list: false,
      linked: true,
      secondAddressOf:
        markdown && new URL(url).origin === origin ? pageUrls(url) : undefined,
      tolerate: [404, 410],
      note: null,
      priority: 'link' as const,
    }));
  }
}

type Link = { readonly href: string; readonly text: string | null };

// The URLs that a docs site can list the page of a Markdown file by: page.md
// is page or page/, and page/index.md is also page/index. Undefined for a URL
// that names no Markdown file.
function pageUrls(url: string) {
  const { pathname } = new URL(url);
  if (!pathname.endsWith('.md')) return undefined;
  const file = pathname.slice(0, -'.md'.length);
  const page = file.replace(/\/index$/, '');
  return [file, page, `${page}/`].map((path) => {
    const target = new URL(url);
    target.pathname = path;
    return target.href;
  });
}

function markdownLinks(text: string) {
  const links: Link[] = [];
  // The callback is synchronous, so walkTokens returns no pending promise.
  void walkTokens(lexer(text), (token) => {
    if (token.type !== 'link') return;
    // An extension of marked can give a token any fields, so marked types them any.
    const href: unknown = token.href;
    const text: unknown = token.text;
    if (typeof href !== 'string' || typeof text !== 'string')
      throw new TypeError('marked gave a link without its URL or its text');
    links.push({ href, text: text.replace(/\s+/g, ' ').trim() || null });
  });
  return links;
}

function htmlLinks(html: string, url: string) {
  // jsdom's own console writes its errors, such as a stylesheet it cannot
  // parse, to the host's console.
  const dom = new JSDOM(html, { url, virtualConsole: new VirtualConsole() });
  try {
    return [
      ...dom.window.document.querySelectorAll<HTMLAnchorElement>('a[href]'),
    ].map((anchor): Link => ({ href: anchor.href, text: anchorText(anchor) }));
  } finally {
    dom.window.close();
  }
}
