# Code copied between packages

Code that another package also has, as the Rule of Three asks. Make each fix in both places, and name both files in the commit.

## The count of the change events of a folder

`src/watched-folder.ts` keeps the same knowledge as `packages/sdks/apple/mail/src/mail-version.ts`: a recursive `fs.watch` whose events are counted into the value of a gauge, opened again after it failed, and refused after the dispose. The two were written apart. A third place extracts it (backlog #9681).

- Here, a folder that goes away reads as unavailable, and one that comes back gets a new watcher. Mail finds its version folder first, and also reads the version of its index.
- Here, the first check after a watcher opens counts as a change (ADR 0001). Mail does not have this fix yet (backlog #9680).

## The flag of an iCloud file that is not on this Mac

`src/icloud-files.ts` knows the same facts as `packages/sdks/apple/books/src/icloud-files.ts`: macOS marks a placeholder with `SF_DATALESS`, the `stat` of Node does not show it, and a read or a listing of a placeholder downloads it. A third place extracts it (backlog #9687).

- Here, `/usr/bin/find` answers for the entries of up to 256 folders at once. Books asks `/usr/bin/stat` for the flags of a few dozen items.
