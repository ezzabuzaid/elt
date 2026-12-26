# Defuddle's cleanup is off inside declared article boundaries

The default options of Defuddle removed parts of real articles. Its exact-selector removal deleted every `aside` and sidebar, which also removed editorial explanations and contributor lists (backlog item 2924). Its link-density scoring deleted the title row of a post when the row linked categories and resources (2927). Inside a declared article or main, the same scoring deleted text without a warning: it counts a link to a profile on X as the biography of an author, and the words "terms" and "privacy" as navigation. highagency.com lost the three posts that its essay embeds, and a page of legal terms lost "Changes to Terms" and "Contact" (9789). Its content patterns deleted the three contributions that a paper on arXiv lists, the last list of related work of another paper, date rows and lists of further reading. Its standardization changed the punctuation of the publisher, for example in a linked `HKDF-SHA-256`. On pages without article markup, the same cleanup removed navigation and ads that the article must not keep (2926).

Thus the options follow the markup of the page:

- When the page declares an `article`, a `main` or an ARIA article or main, exact-selector removal, low-score removal and the content patterns are off.
- When a page has no such markup and has one post, `.h-entry`, `.hentry`, `.entry` or `.post` select it. An `.entry` inside a `.post`, as classic WordPress themes give it, is the same post. A post beside three or more others that share one of its classes is one post of several, also when it is the only one with a hint: the home page of simonwillison.net marks its entries, but not the links, quotes and notes between them, and gave 82 of 3,883 words when it had one entry (11277). The others hold more than a third of its text: a layout gives one class to a post, its sidebars, its menu and its footer as well, and those hold little. Inside that post, the same three cleanups are off.
- On a page without either, the three cleanups stay on.
- Partial-selector removal and standardization are always off. Asynchronous requests of Defuddle are off.

## Considered Options

- **Keep the default options.** Articles lose asides, title rows and the original punctuation.
- **Turn the cleanup off on every page.** A manual check found Daring Fireball ads in the article.
- **Turn the cleanup off only inside declared boundaries.** This option was selected.
- **Keep low-score removal on inside declared boundaries.** This was the rule until 2026-12-26. Defuddle 0.19.13 scores the same way, so an update of Defuddle does not keep the text.
- **Keep the content patterns of Defuddle on inside declared boundaries.** This was the rule until 2026-12-26, as they also remove breadcrumbs, share widgets and newsletter forms. On 24 real articles they deleted 8 paragraphs of two papers.

## Consequences

- An aside inside a declared article stays in the article.
- Rows of links that a publisher puts inside its own article or main stay in the article, such as a list of its sections, its tags, or the links to the previous and the next post. On 25 real articles on 2026-12-26, the content patterns had taken at most 215 words of such rows and of real text from an article, and 2,625 from one of Wikipedia, most of them its references.
- On a page without declared boundaries, navigation, ads and related posts are still removed. On 31 real pages of this kind on 2026-12-26, low-score removal took only menus, footers, lists of sections and a site banner.
- On 12 real pages of one post with a post class, the post has no sibling that shares a class with it.
- An incidental `.entry` widget cannot replace a declared article or main element.
- A page of several posts, such as a list, is read as a page without markup: its first post is not its content.
- On kottke.org a post has one sentence and a link card that is hidden from assistive technology. Without the `.post` hint, Defuddle's retry for short content took the hidden card for the article, and the acceptance check then rejected the page (backlog item 3208). With the hint, the article is the post and its card.
- These are options of Defuddle, not rules for a publisher.
