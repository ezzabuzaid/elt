import { Readability } from '@mozilla/readability';
import { Defuddle } from 'defuddle/node';
import createDOMPurify from 'dompurify';
import { minify } from 'html-minifier-next';
import { convert } from 'html-to-text';
import { JSDOM, VirtualConsole } from 'jsdom';
import { NodeHtmlMarkdown } from 'node-html-markdown';

import {
  declaredUrl,
  linkDeclarations,
  uniqueVersions,
} from './declarations.ts';
import {
  type Article,
  type ArticlePage,
  Extraction,
  type LocalizedVersion,
} from './extraction.ts';
import { listsPages } from './list-page.ts';

export type ArticleSelection = Omit<
  NonNullable<ReturnType<Readability['parse']>>,
  'content' | 'textContent' | 'length'
> & {
  readonly content: string;
  readonly canonicalUrl: string | null;
  /** The language copies that the head declares with <link rel="alternate" hreflang>. */
  readonly localizedVersions: readonly LocalizedVersion[];
  readonly inferredPublished: string | null;
  /** What the page declares itself, or null when it declares neither. */
  readonly declared: 'live blog' | 'article' | 'list' | null;
};

// schema.org's Article and its subtypes.
const articleTypes = new Set([
  'Article',
  'AdvertiserContentArticle',
  'NewsArticle',
  'AnalysisNewsArticle',
  'AskPublicNewsArticle',
  'BackgroundNewsArticle',
  'OpinionNewsArticle',
  'ReportageNewsArticle',
  'ReviewNewsArticle',
  'Report',
  'SatiricalArticle',
  'ScholarlyArticle',
  'MedicalScholarlyArticle',
  'SocialMediaPosting',
  'BlogPosting',
  'LiveBlogPosting',
  'DiscussionForumPosting',
  'TechArticle',
  'APIReference',
]);

// schema.org's CollectionPage and its subtypes.
const collectionTypes = new Set([
  'CollectionPage',
  'MediaGallery',
  'ImageGallery',
  'VideoGallery',
]);

export class HTMLExtraction extends Extraction {
  readonly mediaTypes = ['text/html', 'application/xhtml+xml'];

  override async extract(
    page: ArticlePage,
    signal: AbortSignal,
  ): Promise<Article | null> {
    signal.throwIfAborted();
    // jsdom's own console writes its errors, such as a stylesheet it cannot
    // parse, to the host's console.
    const dom = new JSDOM(page.body, {
      url: page.url,
      virtualConsole: new VirtualConsole(),
      ...(page.contentType === undefined || page.contentType === ''
        ? {}
        : { contentType: page.contentType }),
    });
    try {
      const selection = await this.select(dom, signal);
      signal.throwIfAborted();
      if (!selection) return null;
      const { declared, ...article } = selection;
      const header = linkDeclarations(page);
      const content = createDOMPurify(dom.window).sanitize(
        await minify(article.content, {
          collapseWhitespace: true,
          conservativeCollapse: true,
          removeComments: true,
          // Markup that browsers recover from, such as an apostrophe inside a
          // single-quoted attribute, is kept as text and parsed below.
          continueOnParseError: true,
        }),
        { FORBID_TAGS: ['footer'], ADD_FORBID_CONTENTS: ['footer'] },
      );
      const prose = JSDOM.fragment(content);
      for (const link of prose.querySelectorAll(
        'a[href]:not(article a, [role="article"] a, table a)',
      ))
        link.remove();
      if (!prose.textContent.trim()) return null;
      const shape = listsPages(content, page.url);
      const textContent = convert(content, {
        wordwrap: false,
        selectors: [{ selector: 'table', format: 'dataTable' }],
      });
      return {
        ...article,
        content,
        markdown: NodeHtmlMarkdown.translate(content, {
          codeBlockStyle: 'indented',
          // In prose, an & that starts an entity and a < that starts a tag
          // or a comment would read as HTML; a CommonMark backslash escape
          // keeps each literal, and every other & and < stays as it reads.
          // The converter leaves code spans and blocks alone.
          textReplace: [
            [/&(?=#?[0-9a-z]+;)/gi, '\\&'],
            [/<(?=[a-z/!?])/gi, '\\<'],
          ],
        }),
        textContent,
        length: textContent.length,
        url: page.url,
        // The head declares first; the Link header adds what it does not.
        canonicalUrl: article.canonicalUrl ?? header.canonicalUrl,
        localizedVersions: uniqueVersions([
          ...article.localizedVersions,
          ...header.localizedVersions,
        ]),
        // Cards outweigh a declared article: a blog index keeps its CMS's
        // Article or og:type article (css-tricks.com, smashingmagazine.com).
        // A live blog's cards are its own updates, and no index declares
        // LiveBlogPosting (theguardian.com live blogs).
        list:
          declared === 'list' ||
          (declared !== 'live blog' && shape === 'cards') ||
          (declared === null && shape === 'links'),
      };
    } finally {
      dom.window.close();
    }
  }

  protected async select(
    dom: JSDOM,
    _signal: AbortSignal,
  ): Promise<ArticleSelection | null> {
    for (const navigation of dom.window.document.querySelectorAll(
      'nav, [role="navigation"]',
    ))
      navigation.remove();
    const { document } = dom.window;
    const canonical = document.querySelector<HTMLLinkElement>(
      'link[rel~="canonical"][href]',
    );
    const canonicalUrl = canonical
      ? declaredUrl(canonical.href, document.URL)
      : null;
    const localizedVersions = uniqueVersions(
      [
        ...document.querySelectorAll<HTMLLinkElement>(
          'link[rel~="alternate"][hreflang][href]',
        ),
      ].flatMap((link) => {
        const url = declaredUrl(link.href, document.URL);
        return url === null
          ? []
          : [{ language: link.hreflang.toLowerCase(), url }];
      }),
    );
    // Post-class hints apply only where semantic article/main markup is
    // absent, and only on a page of one post: the first of several posts is
    // not the page's content. An .entry inside a .post is the same post.
    const postSelector =
      'body:not(:has(article, main, [role="article"], [role="main"])) :is(.h-entry, .hentry, .entry, .post)';
    const posts = [...dom.window.document.querySelectorAll(postSelector)];
    const outermostPosts = posts.filter(
      (post) => !posts.some((other) => other !== post && other.contains(post)),
    );
    const markedPost = outermostPosts.length === 1;
    // Declared content boundaries can contain editorial asides, embedded posts
    // and short sections, which these cleanups take for clutter.
    const unmarked =
      !markedPost &&
      !dom.window.document.querySelector(
        'article, main, [role="article"], [role="main"]',
      );
    const extracted = await Defuddle(
      dom.serialize(),
      dom.window.document.baseURI,
      {
        contentSelector: markedPost ? postSelector : undefined,
        removeExactSelectors: unmarked,
        removeLowScoring: unmarked,
        // Class-name substrings such as "frontMatter" can contain article prose.
        removePartialSelectors: false,
        // Preserve the publisher's inline punctuation and code formatting.
        standardize: false,
        useAsync: false,
      },
    );
    // Readability reads JSON-LD only when @context is a string or names a
    // @vocab, while JSON-LD 1.1 also allows an array, as Fortune declares it;
    // the array's schema.org IRI stands for it (mozilla/readability#1030).
    for (const script of dom.window.document.querySelectorAll(
      'script[type="application/ld+json"]',
    )) {
      let data: unknown;
      try {
        data = JSON.parse(script.textContent);
      } catch {
        continue;
      }
      if (
        typeof data !== 'object' ||
        data === null ||
        !('@context' in data) ||
        !Array.isArray(data['@context'])
      )
        continue;
      const schema: unknown = data['@context'].find(
        (entry: unknown) =>
          typeof entry === 'string' &&
          /^https?:\/\/schema\.org\/?$/.test(entry),
      );
      if (schema !== undefined)
        script.textContent = JSON.stringify({ ...data, '@context': schema });
    }
    // Readability accepts dateline substrings as bylines; remove that hint after content selection.
    for (const attribute of ['class', 'id']) {
      for (const element of dom.window.document.querySelectorAll(
        `[${attribute}*="dateline" i]`,
      )) {
        const value = element.getAttribute(attribute);
        if (value !== null)
          element.setAttribute(attribute, value.replace(/dateline/gi, ' '));
      }
    }
    // A declared title that is only the site's name names no article: every
    // cerebras.ai post declares "Cerebras" as its title and og:title. Such a
    // page takes its one h1, as Readability's own title rule does for a
    // title too short to be one. Parsing changes the document, so the h1s
    // are read first.
    const headings = [...dom.window.document.querySelectorAll('h1')].map(
      (heading) => heading.textContent.trim(),
    );
    const article = new Readability(dom.window.document, {
      charThreshold: 1,
    }).parse();
    if (!article || !extracted.content) return null;
    const letters = (text: string) =>
      text.toLowerCase().replace(/[^\p{L}\p{N}]+/gu, '');
    const siteNames = new Set(
      [
        article.siteName,
        URL.parse(dom.window.document.baseURI)
          ?.hostname.replace(/^www\./, '')
          .split('.')[0],
      ].flatMap((name) =>
        name === null || name === undefined || name === ''
          ? []
          : [letters(name)],
      ),
    );
    const [heading] = headings;
    const title =
      headings.length === 1 &&
      heading !== undefined &&
      heading !== '' &&
      typeof article.title === 'string' &&
      siteNames.has(letters(article.title))
        ? heading
        : article.title;
    // Defuddle gives the top-level JSON-LD objects of the page, whatever their @context, and a
    // script whose top level is an array (theguardian.com) as that array.
    const data: unknown = extracted.schemaOrgData;
    const types = [data]
      .flat(2)
      .flatMap((item: unknown) =>
        typeof item === 'object' && item !== null && '@type' in item
          ? [item['@type']].flat()
          : [],
      );
    const declares = (names: ReadonlySet<string>) =>
      types.some((type) => typeof type === 'string' && names.has(type));
    let declared: ArticleSelection['declared'] = null;
    if (types.includes('LiveBlogPosting')) declared = 'live blog';
    else if (declares(articleTypes)) declared = 'article';
    else if (declares(collectionTypes)) declared = 'list';
    // The schema.org type is the more specific: the-decoder.com's tag pages declare og:type article and a CollectionPage.
    else if (
      extracted.metaTags?.some(
        (tag) => tag.property === 'og:type' && tag.content === 'article',
      )
    )
      declared = 'article';
    // Defuddle reads the declared date first and otherwise takes a date from the text near the h1.
    const published = extracted.published
      ? Date.parse(extracted.published)
      : Number.NaN;
    return {
      ...article,
      title,
      content: extracted.content,
      canonicalUrl,
      localizedVersions,
      inferredPublished: Number.isNaN(published)
        ? null
        : new Date(published).toISOString(),
      declared,
    };
  }
}
