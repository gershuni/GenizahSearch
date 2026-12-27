## [Unreleased] -- Community, Browse by Identification and the What's New tour: faults found in review (web + desktop, branch `claude/fix-review-b2`)

### Fixed

Browse by Identification (desktop):

- The menu of a manuscript's "More" and of a right click opens again. It named a command that is gone, and nothing
  happened. Its comment entry reads "Comment or ask...", as in the search results.
- "Browse manuscript" opens the manuscript that was pressed, also where another shelfmark or image number was still
  typed in Browse.
- A correction begun in the Manuscript Viewer while the next page of the list is on its way is kept.
- "Clear" pressed while a whole list is read to be ticked leaves nothing ticked, and "Stop" pressed while the Excel
  file is made writes no file.
- The tooltip of the chosen manuscript no longer shows signs such as `&quot;`.

Community:

- Saving an edited post writes only what was changed, in both apps. A second image of the same manuscript and the notes
  beside a manuscript were lost, and the kind of an old post was changed.
- In the desktop, a reply that is on its way is not sent a second time when the discussion is left and opened again.
- The window of a comment or a post stays open until it is known whether it was saved; a post is not sent while its
  shelfmark is being looked up, and a shelfmark typed meanwhile stays; closing an edited post asks also where only its
  kind, its manuscripts or its name was changed; a comment begun under one account is not sent from another unasked.
- "Comment or ask" opens also from the comments of a manuscript shown in the Manuscript Viewer.
- "Open all in the Reading Desk" asks before it takes the place of a desk that is open.
- Where only some of the versions of a correction or the pairs of a join could be deleted, the tab says so and shows
  what is left.
- Updates that could not be read are said to be so, and not "Nothing here yet".
- After a sign-out, what is kept on the computer no longer tells whose an anonymous post of that account is.
- An image number that a manuscript does not have shows no picture, and not that of its last image.
- A title with signs such as `<b>` is shown in the list's tooltip as it was written.

What's New tour (desktop):

- It gives back the volume of the manuscript that was open, also on its first page, and the search mode that was chosen.
