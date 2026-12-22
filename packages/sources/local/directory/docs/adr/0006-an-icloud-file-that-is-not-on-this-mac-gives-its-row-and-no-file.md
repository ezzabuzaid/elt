# An iCloud file that is not on this Mac gives its row and no file

Status: Accepted 2026-12-22 (backlog #7168).

Decision-makers: Ezz chose to build it now, with the column. The elt session of #7168 proposed it from the Books source.

macOS can keep only a placeholder of a file in iCloud Drive. A process that reads the placeholder, or that lists a folder that is one, makes macOS download it. A source that reads the text of `~/Documents` would thus download all of it.

## Decision

On macOS, each pass first asks `/usr/bin/find` for the entries of each folder with the flag `SF_DATALESS`. It does not go into a folder that has the flag. A file with the flag gives its row with `availableLocally: false` and no file, so its text and its stored ref are null. The source does not list a folder with the flag, and the rows below it stay. That folder is no unread entry, since the user can do nothing wrong there. On Linux `availableLocally` is always true.

When macOS downloads the file, `availableLocally` changes, so the row loads again, with its file.

## Considered Options

- **Read every file.** The first load would download everything and could fill the disk.
- **Leave out the row of a placeholder.** A reader could not find a file that the user sees in Finder.
- **`/usr/bin/stat` for each file, as the Books source does.** It took 4.0 s for 64,597 files, and `find` took 0.7 s and 1.5 s. Books asks for a few dozen items.
- **`blocks` of the `stat` of Node.** Apple does not document that it is 0 for a placeholder.

## Consequences

- The flag is known in two places, here and in `@eltjs/sdk-apple-books`. That is strike 2 of the Rule of Three.
- A file that macOS removes from the Mac to save space loses its text until it is downloaded again.

## Confirmation

The Books source proved the flag on real placeholders on macOS 27 (2026-10-01): two loads changed the flag of no item. For this source the check is still to run: load the iCloud Drive of the Mac mini, which held 269 placeholders on 2026-12-22, and count them again.
