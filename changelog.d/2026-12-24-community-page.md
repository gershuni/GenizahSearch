## [Unreleased] -- Community: a new page, and what a correction changed (web, branch `claude/community-tab-redesign-972c0d`)

- The Community page (`/discoveries`) is new (`web/pages/community.py`, `community_post.py`, `community_share.py`,
  `community_parts.py`; `web/pages/discoveries.py` is gone). An open question comes first, with the manuscript's
  picture and a button to answer it; then findings, joins, corrected readings and notes, each with its own tab and
  its true number. "Mine" shows a signed-in reader their own.
- Each finding and question has a page of its own (`/discoveries/<id>`): the image beside the text, the answers, a
  link to copy and a citation. Its author can edit it and mark a question answered.
  An old post or correction opens at its address however many came after it.
- A corrected reading shows what changed, word by word (`shared/text_changes.py`,
  `web/components/changed_words.py`): on the Community page, on a page of its own
  (`/discoveries/correction/<id>`), and in My Edits & Comments, for the reader and for the reviewer. The two
  readings can also be seen side by side.
- One form shares a finding or asks a question (`/discoveries/share`): typed shelfmark, the shelf, or a manuscript
  opened recently, with its image; it shows how the post will look. What was written before signing in is kept.
- Browse names the posts readers wrote about the manuscript, and so does its Comments window
  (`web/components/readers_line.py`).
- The comment button is now "Comment or ask" (`web/components/comment_dialog.py`): its window writes a comment, a
  question or a finding, and for the last two goes on to the Community form with the manuscript and the words in
  it. It opens from Browse, a search result, Parallels Search, the Joins Lab (with the fragments marked as fitting)
  and the Fragment Puzzle (with all the fragments on it).
- A comment written in English reads left to right in the Comments window.
- A comment or a correction made from a Parallels Search result is about the page that matched, and its volume;
  it was always saved on page 1.
- Where a manuscript is in several volumes, a corrected page, a note and a post name the volume, show its image and
  open it in Browse; so do a link pasted into a text, My Edits & Comments and the admin's waiting corrections, which
  opened the same image number of the first volume.
- The account menu opens with what is new for the reader (`web/community_notices.py`,
  `web/components/user_menu.py`): an answer to their post, another answer in a discussion they joined, a correction
  that was approved or not accepted. A number on the icon says how many are new; "Mine" on the Community page lists
  them all. The menu also leads to sharing, asking and the reader's own contributions, and shows the questions that
  wait for an answer and, for a reviewer, the corrections that wait.
- A review from the Review tab now records who reviewed and when, as the admin page does.
- My Edits & Comments no longer has a leaderboard, a reputation number, or the vote buttons that did nothing
  (GS-104 d). Nothing stored was deleted.
- Fixed: editing a post always failed; "delete", "hide" and "pin" reported success when nothing was changed
  (GS-149, for posts, joins and puzzles); a post's manuscripts and images were not shown (GS-305, GS-306); a post
  with many replies showed only the oldest (GS-326); signing in with Google to answer left the page and lost the
  text.
- The page's data is read once and kept for a minute (`web/community_feed.py`), instead of on every visit.
