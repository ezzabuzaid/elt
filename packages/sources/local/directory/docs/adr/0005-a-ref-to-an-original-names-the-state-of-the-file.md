# A ref to an original names the state of the file

Status: Accepted 2026-12-22 (backlog #7169).

Amended on 2026-12-22 (#9688) by [elt ADR 0053](../../../../../elt/docs/adr/0053-a-computed-refresh-keeps-an-output-whose-input-its-rule-cannot-identify-now.md): a text that the same parser made stays while its original is out of reach. The row fails only when it has no text to keep or the parser changed.

Decision-makers: the elt session of #7169, from a prototype. Ezz chose to build it with the source.

A copy that stores files copies their bytes, so an index of a whole disk would need a second disk. A file storage must never give new content under an old ref, and a user edits an original in place.

## Decision

`originals` of the source is a `FileStorage` that saves no bytes. The ref is the file state and the absolute path. `open` and `head` compare the state again: a file that changed or went away is not the file of the ref, so they throw a `StoredFileMissingError`, which fails only the row of that ref until the next pass gives the new one. A file that this process may not read any more throws the same error. `retain` removes nothing. `save` refuses a path outside the folders of the source, such as a staged file of another source, which its owner removes.

It is in this package, not in elt. This source is its first user, and only a source knows that the path it gives is the original.

## Considered Options

- **The path alone as the ref.** An edit would keep the ref, so its text would never be extracted again.
- **The hash of the content as the ref.** A file that moves would keep its text, but each save would read the whole file.
- **A hard link to the original.** An edit in place changes the linked file too, and a link cannot cross disks.

## Consequences

- The text of a file that is gone goes with it. A host that must keep the file stores the bytes.
- A file that moves, or that gets a new permission or a Finder tag, is extracted again.

## Confirmation

A prototype with `DocumentText` into SQLite (2026-12-22): the first run parsed 3 files, a run with no change parsed none, an edit parsed one, a renamed folder parsed its one file again, and a deletion removed the text. No file was copied, and elt needed no change.
