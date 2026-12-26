import { MIMEType } from 'node:util';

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
import { DeclaredText } from './declared-text.ts';
import {
  type Article,
  type ArticlePage,
  Extraction,
  type LocalizedVersion,
} from './extraction.ts';
import { nameFormulas, withoutFormulas } from './formulas.ts';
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
  readonly free: boolean | null;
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

function textLength(elements: readonly Element[]) {
  return elements.reduce(
    (length, element) => length + element.textContent.trim().length,
    0,
  );
}

/** The schema.org types of a JSON-LD item, each as a name also when the page writes its address. */
function schemaTypes(item: object) {
  return '@type' in item
    ? [item['@type']]
        .flat()
        .filter((type) => typeof type === 'string')
        .map((type) => type.replace(/^https?:\/\/schema\.org\//, ''))
    : [];
}

export class HTMLExtraction extends Extraction {
  readonly mediaTypes = ['text/html', 'application/xhtml+xml'];

  override async extract(
    page: ArticlePage,
    signal: AbortSignal,
  ): Promise<Article | null> {
    signal.throwIfAborted();
    if (
      page.contentType !== undefined &&
      page.contentType !== '' &&
      !this.mediaTypes.includes(new MIMEType(page.contentType).essence)
    )
      return null;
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
      nameFormulas(dom.window);
      const declaredText = new DeclaredText(dom.window.document);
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
        {
          ADD_ATTR: ['alttext'],
          FORBID_TAGS: ['footer'],
          ADD_FORBID_CONTENTS: ['footer'],
        },
      );
      const prose = JSDOM.fragment(content);
      const omitted = declaredText.missingFrom(prose, article.title);
      for (const link of prose.querySelectorAll(
        'a[href]:not(article a, [role="article"] a, table a)',
      ))
        link.remove();
      if (!prose.textContent.trim()) return null;
      const shape = listsPages(content, page.url);
      const formulas = withoutFormulas(content);
      const textContent = formulas.text(
        convert(formulas.html, {
          wordwrap: false,
          selectors: [{ selector: 'table', format: 'dataTable' }],
        }),
      );
      return {
        ...article,
        content,
        markdown: formulas.markdown(
          NodeHtmlMarkdown.translate(formulas.html, {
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
        ),
        textContent,
        length: textContent.length,
        omitted,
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
    // not the page's content. An .entry inside a .post is the same post. A
    // post beside others of its kind is one of several, also when it is the
    // only one with a hint: simonwillison.net marks its entries, but not the
    // links, quotes and notes between them.
    const postSelector =
      'body:not(:has(article, main, [role="article"], [role="main"])) :is(.h-entry, .hentry, .entry, .post)';
    const posts = [...dom.window.document.querySelectorAll(postSelector)];
    const outermostPosts = posts.filter(
      (post) => !posts.some((other) => other !== post && other.contains(post)),
    );
    const [post] = outermostPosts;
    // A layout gives one class to a post and the columns, menus and footers
    // around it as well, but only posts of a row hold much text beside it.
    const othersOfItsKind = [...(post?.parentElement?.children ?? [])].filter(
      (sibling) =>
        sibling !== post &&
        [...sibling.classList].some((name) => post?.classList.contains(name)),
    );
    const oneOfARow =
      othersOfItsKind.length >= 3 &&
      textLength(othersOfItsKind) * 3 > textLength(post ? [post] : []);
    const markedPost = outermostPosts.length === 1 && !oneOfARow;
    // Declared content boundaries can contain editorial asides, embedded posts,
    // short sections and reading lists, which these cleanups take for clutter.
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
        removeContentPatterns: unmarked,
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
    const items = [data]
      .flat(2)
      .filter(
        (item: unknown): item is object =>
          typeof item === 'object' && item !== null,
      );
    const types = items.flatMap(schemaTypes);
    // The article's own item decides; another one, such as the product that it
    // reviews, tells about the page only when no article does.
    const flags = items.flatMap((item) => {
      if (!('isAccessibleForFree' in item)) return [];
      // schema.org writes a Boolean as true, "True" or "https://schema.org/True".
      const [, value] =
        /^(?:https?:\/\/schema\.org\/)?(true|false)$/i.exec(
          String(item.isAccessibleForFree),
        ) ?? [];
      if (value === undefined) return [];
      const article = schemaTypes(item).some((type) => articleTypes.has(type));
      return [{ article, free: value.toLowerCase() === 'true' }];
    });
    const deciding = flags.some(({ article }) => article)
      ? flags.filter(({ article }) => article)
      : flags;
    const declares = (names: ReadonlySet<string>) =>
      types.some((type) => names.has(type));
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
      free: deciding.length === 0 ? null : deciding.every(({ free }) => free),
      declared,
    };
  }
}
