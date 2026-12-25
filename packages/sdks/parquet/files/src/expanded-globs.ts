import { expand } from 'brace-expansion';

// The globs with no brace that the pattern stands for. Throws for a pattern that
// can leave files out with no error, since the caller takes a file that is not
// listed for deleted.
export function expandedGlobs(pattern: string): readonly string[] {
  const refuse = (reason: string) => {
    throw new TypeError(`The glob ${JSON.stringify(pattern)} ${reason}`);
  };
  // Node reads it as a `/`, and bash as an escape.
  if (pattern.includes('\\'))
    refuse(
      'has a "\\", which escapes nothing here: put the character after it in brackets, such as "[*]", and write "/" between folders',
    );
  if (pattern.length > most)
    refuse(`has more than ${most} characters: ${shorter}`);
  // expand drops an empty glob, and can drop others with it once it has `max` of
  // them. After a `/` none is empty.
  if (expand(`/${pattern}`, limits).length > most)
    refuse(`stands for more than ${most} globs: ${shorter}`);
  const globs = expand(pattern, limits);
  // Such as `{a}` or `{a,b`. expand also leaves a `{` where it gives up, in
  // braces that are nested too deep.
  if (globs.some((glob) => glob.includes('{')))
    refuse(
      'has a "{" that gives no alternatives: write "?" for a "{" in a name',
    );
  // Node reads it as a character of a name, and other tools as an exclusion. A
  // `!(a|b)` excludes within its own part.
  if (globs.some((glob) => /^!(?!\()/.test(glob)))
    refuse(
      'has a "!" at the start, which excludes nothing, since a glob only includes: list the folders that are wanted, such as "data/**/*.parquet", and write "?" for a "!" in a name',
    );
  const parts = new Set(globs.flatMap((glob) => glob.split('/')));
  // `{,}` stands for no glob, as an empty pattern does.
  if (globs.length === 0) parts.add('');
  for (const part of parts) {
    const plain = plainPart(part);
    if (dots.test(plain))
      refuse(`has an empty, "." or ".." part, so it can miss files: ${rooted}`);
    // What is left has no end in this part.
    if (/[?*+@!]\(/.test(plain))
      refuse(
        `has a group with no end or with a "/" in it, so it can miss files: ${rooted}`,
      );
  }
  return globs;
}

const most = 1000;
// One more than is taken, to tell. The two bounds hold the length of the result,
// and brace-expansion 5.0.12 counts more characters than it gives.
const limits = { max: most + 1, maxLength: Infinity };

const shorter = 'use "*", or a glob for each folder';
const rooted =
  'write it from the root down, such as "*.parquet" or "data/**/*.parquet"';

// No path of a listing has such a part.
const dots = /^\.{0,2}$/;

// The part with `x` for each class, such as `[a-z]`, and for each group, such as
// `@(a|b)`, but the dots of one that can be nothing else.
function plainPart(part: string): string {
  return withoutGroups(
    part.replaceAll(/\[[!^]?\]?[^\]]*\]/g, (set) =>
      /^\[[.-]+\]$/.test(set) && set.includes('.') ? '.' : 'x',
    ),
  );
}

// Each group is replaced by its shortest alternative of nothing or dots. A group
// with none is an `x`: whatever it matches is a part of a name.
function withoutGroups(part: string): string {
  const [group, alternatives] = /[?*+@!]\(([^()]*)\)/.exec(part) ?? [];
  if (group === undefined || alternatives === undefined) return part;
  const [shortest = 'x'] = alternatives
    .split('|')
    .filter((alternative) => dots.test(alternative))
    .sort();
  return withoutGroups(part.replace(group, shortest));
}
