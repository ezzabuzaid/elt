# A listing saves its walk beside the link of its library, and the delta goes on from that link

Status: Accepted 2026-12-02 (backlog #5297).

Decision-makers: the elt session that fixed #5297 (a subagent of session ab798a6e), from the evidence below. Ezz gave the go to fix #5297 on 2026-12-01 and set one rule: an old checkpoint is not migrated, and may start its listing over.

A folder that moves into the scope folders through a later delta is listed with each item under it, since a delta does not give the items of a folder again when the folder moves ([ADR 0003](./0003-a-site-limited-to-folders-is-named-by-folder-urls-and-tracked-by-item-ids.md)). #5292 made the first read save a checkpoint after each page of children, but the listing of a folder that entered through a delta had no checkpoint of its own: it ran inside the page of the delta that gave the folder, and the only checkpoint followed that page. A failure during that listing committed no row that named the files it stored, so the reconcile of the failed run (`FileStorage.retain`) deleted them, and the retry downloaded and stored them again. The reproduction moved a folder of five files into Proposals and failed the fourth page of its children: the failed run stored CV.docx, b1 and b2, its reconcile deleted all three, and the retry downloaded all five again.

A resume inside such a listing needs two positions: where the listing stands, and where the delta stands. The page of the delta that gave the folder is not applied in full while the folder is listed, so the link after that page is not yet a place to resume from.

## Decision

Every listing of a library, the listing of the scope folders that the first read makes and the listing of a folder that enters them through a page of the delta, saves its walk `{ folders, next }` in `scope.walks` after each page of children. The library keeps its link in `links` beside the walk: where its delta goes on once the walk ends.

- The first read takes the delta link of the library and puts it in `links` before it lists, as `{ delta }`. Once the listing ends, the same run reads the delta from that link.
- During a page of the delta, the link of the library is still the link that gave the page: the next link of the page before, or the delta link the read started from. A folder that enters lists under that link, and a checkpoint during the listing saves it with the walk.
- A read that finds a walk lists on from it first, then reads the delta from the link. For a walk that a page of the delta opened, the page comes again and is applied in full. The folder that entered is in the checkpoint's items by then, so it loads its own row and is not listed again.
- A drive with no link has had no first read. A walk of the older form `{ delta, folders, next }` has no link beside it, so its library starts its first read over (Ezz's rule: no migration).

The walk is one fact, the listing a library owes before its delta goes on, so one type holds it for both reads, and one path resumes it.

## Considered Options

- **Two kinds of walk: the first read's `{ delta, folders, next }`, and a walk of a delta page beside the link.** Two shapes and two resume paths for one fact, and the first read alone would not read the delta after its listing.
- **Save the place of the entering folder in its page, and skip the items before it on a resume.** Graph documents no order of the items of a page that holds when a link is requested again. Applying an item again is safe instead: "The delta feed shows the latest state for each item", and "The same item may appear more than once in a delta feed … You should use the last occurrence you see" ([driveItem: delta, Remarks](https://learn.microsoft.com/en-us/graph/api/driveitem-delta?view=graph-rest-1.0), microsoft-graph-docs 079340ab). An item that a resume applies again is an upsert, and a deletion of an item that the checkpoint no longer holds sends nothing.
- **Apply the whole page first and list the folders that entered after it, under the link after the page.** No page comes again, but the walk must then drop a folder that left later in the same page, and a folder whose parent also entered in that page is listed two times, once from its own change and once under its parent. Listing at once has neither case, since a folder listed earlier in the page is in the items when its children come.

## Consequences

- A failure during the listing of a folder that entered the scope loses at most the page of children that the read was listing. The retry downloads only the files after the last checkpoint.
- A resume reads the page of the delta that gave the folder again, and downloads again the accepted files of that page that changed before the folder. That is at most one page of the delta, and only after a failure.
- The first read of a scoped library makes one more request: the delta from the link it took, at the end of its listing. A change during the listing now loads in the same run, not in the next.
- A library with an open walk has a link too. `links` gains the library when its first read starts, not when its listing ends.

## Confirmation

- `a folder that a later delta moves into a scope folder, whose listing fails partway, keeps the files it stored, so the next run lists it on and downloads only the files after them` in `src/sharepoint-source.test.ts`: Team Bios with five files moves into Proposals, and Late.docx is added to Proposals after it in the same page of the delta; the fourth page of the children of Team Bios answers 500. Red before the change: the three files that the failed run stored were gone after its reconcile (`[false, false, false]`). Green after it: the three files stay, the retry asks `children?$skiptoken=3` and `children?$skiptoken=4` of Team Bios only, downloads b3, b4 and Late.docx, and stores three files.
- Mutation results of that test, with write-test's `mutate.mjs` (each mutant in the memory of the test process): the listing of an entering folder without a checkpoint, CAUGHT; a resumed walk listed from the start, CAUGHT; the link after a page saved before its items are applied, CAUGHT (Late.docx is lost); a walk kept after its listing ends, CAUGHT.
- Each other test of the package stays green, the #5292 tests of the first read among them.
