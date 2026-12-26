# An article tells what it leaves out, and whether its page is free to read

An extraction leaves text out, and nothing said so. Three times its cleanup deleted real text of an article, and a person found it by chance (backlog items 2924, 2927 and 9789). A page for subscribers gives a preview, and the article looked complete (2952).

Thus `Article` has two fields:

- `omitted` has the text blocks that `content` leaves out of the `article` or `main` that the page declares, in the order of the page, without the title. A text block is the text of one block element of HTML, such as a paragraph, a list item, a table cell or a `div`, without the text of the blocks inside it. When declared parts are inside each other, the innermost one that holds the content counts. It is null when the page declares no part that holds the content, because nothing then tells what belongs to the article.
- `free` is the `isAccessibleForFree` of schema.org that the page declares, or null when it declares neither true nor false. The item of the article decides. Another item, such as a recipe, a course or the product that an article reviews, counts only when no article declares it.

## Considered Options

- **The list of removed blocks of Defuddle.** It exists only with the `debug` option, which writes to the console of the host. It also has the parts outside the article, and it does not know what the sanitizer removes.
- **A flag that says whether an article is complete.** No page proves that. A page that holds only a description, such as one of aa.com.tr, declares nothing.
- **The omitted text and the declaration of the page.** This option was selected (Ezz, 2026-12-26).

## Consequences

- On 25 real articles that declare their part, `omitted` has 1 block in the median, such as a date row or a row of tags. Wikipedia has about 40, most of them its languages and its menus. A blog of Stripe marks its code as hidden from assistive technology, so the code is left out, and `omitted` has it.
- A loss as in item 9789 is now in the result.
- `omitted` compares whole blocks. A block that lost one word, such as a button inside a paragraph, is in the list with all its text.
- Native Markdown is kept as it is, so its `omitted` is empty and its `free` is null. When it has an HTML counterpart, both fields come from the counterpart, as `content` does.
