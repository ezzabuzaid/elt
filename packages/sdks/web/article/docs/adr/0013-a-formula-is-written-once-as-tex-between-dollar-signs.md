# A formula is written once, as TeX between dollar signs

A page writes a formula as MathML. arXiv and KaTeX also put its TeX into the MathML, in an `annotation`. DOMPurify does not allow that element and keeps its text, so each formula came out two times: "k-element" was `kk\-element`. A formula without TeX lost its structure: the quadratic formula of Wikipedia was `−b+b2−4ac2a`, which reads as another formula (backlog item 10169).

Thus each formula has one TeX, in the `alttext` attribute of its `math` element. The annotation gives it, else the `alttext` of the page, else `mathml-to-latex` makes it from the MathML. `markdown` and `textContent` write it as `$…$`, or as `$$…$$` when the page shows it as a block. GitHub and Pandoc read both forms. `content` keeps the MathML.

The converters do not know formulas. node-html-markdown has other rules in a link and in a table cell than in prose, and it gives no public way to change those. Thus a formula goes through a converter as a token of two Unicode noncharacters and a number, and its TeX goes into the result.

## Considered Options

- **The `standardize` option of Defuddle.** It has rules for MathML, but on an arXiv paper each formula still came out two times. It also changes the blank lines of a code block and removes the title (ADR 0002).
- **A custom translator of node-html-markdown and a formatter of html-to-text.** The translator does not run in a link or in a table cell: an arXiv paper lost 36 of 142 formulas.
- **The text of the MathML, one time.** Fractions, roots and exponents are not readable.
- **TeX between dollar signs.** This option was selected (Ezz, 2026-12-26).

## Consequences

- On two arXiv papers, all 405 formulas are in the Markdown and in the text. On the Wikipedia page of the quadratic formula, all 209 formulas convert without an error.
- In a table cell of the Markdown, a bar in a formula has a backslash, which GitHub and Pandoc take off again, and `\|` is `\Vert`. The text has the formula as it is.
- A comment of TeX ends with its line, and a formula goes on one line, so a comment that has a line after it is removed.
- MathML that lacks a part, such as a fraction with no denominator, gives no TeX. Such a formula reads as the words of its MathML.
- KaTeX and MathJax put a drawing of the formula beside the MathML, with `aria-hidden`. The drawing is removed.
- A dollar sign in prose, such as a price, is not escaped.
