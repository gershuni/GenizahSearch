## [Unreleased] -- The Community tab, rebuilt, and Helpful raises a post (web + desktop, branch `claude/ecstatic-golick-e7a860`)

- The desktop's Community tab is the website's Community page, in the window's own shape: one list of questions, findings,
  joins, corrected readings and notes, each kind with its true number, and the chosen item open beside it with its
  picture. It was four panels, each with its own small lists, and a separate window for each kind. An open question
  comes first. A kind with nothing in it has no number, and a tab with nothing to show says how to take part.
- A corrected reading shows what changed, word by word, in one text or side by side; "Mark the changes" takes the marks
  off. The unchanged lines are folded.
- Answers to a question or a finding are shown and can be written. The desktop always said "Responses (0)" and refused
  every answer (GS-32). A writer can edit and delete their own post, and mark a question answered (GS-145).
- "Mine" opens with what is new for the reader: answers to their posts, further answers in a discussion they joined,
  and reviewed corrections. The tab no longer shows a reputation number.
- The comment button of Browse and of the Manuscript Viewer, and the right-click menu of a search result, are "Comment or
  ask": one window writes a comment, a question or a finding, and for the last two goes on to the form with the
  manuscript and the words in it. The separate "Share Discovery..." of the menu is gone.
- One form shares a finding or asks a question: a typed shelfmark, the shelf, or a manuscript opened recently, with its
  image and the volume where there are several. Closing it with something written asks first.
- Without a connection the tab shows what was saved on this computer and says so; after a sign-out it no longer says that
  the computer is offline (GS-79). Reads, writes and pictures stay off the window's thread.
- Who wrote an item is called "Anonymous" only where they asked for it, not where the name could not be read.
- In both apps "Helpful" raises a post: each reader it helped moves it up the list, as if it were a week newer. A post pinned
  by an administrator still stands first, and the open question with the highest place leads.
- What both apps follow is now shared code: `shared/community.py` (the model and the order), `community_store.py` (the
  writes, checked for rows that did not change; in the desktop, hiding a post reported success either way, GS-33),
  `community_words.py`, `community_notices.py`. The tab: `desktop/community_tab.py`, `community_panes.py`,
  `community_parts.py`, `community_pictures.py`, `community_actions.py`, `community_refresh.py`,
  `community_share.py`. The old dialogs, the panels in `genizah_app.py`, their client methods and 131 translations that only
  they used are removed.
