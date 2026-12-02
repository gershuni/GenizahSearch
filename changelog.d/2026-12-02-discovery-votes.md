## [Unreleased] -- Votes on discoveries work (web + desktop, branch `claude/community-voting-buttons-4df6c7`)

Deploy: run `migrations/add_discovery_vote_counts.sql` in the Supabase SQL editor and its
verify queries, then the code. Until the file runs, a vote fails with a message.

### Fixed
- **The thumbs up / down on the community page did nothing.** The website wrote a column
  `vote_type` that `discovery_votes` does not have (it stores `vote`, 1 or -1), and a failed
  vote showed no message. A vote now shows the new numbers on the card at once, colours the
  visitor's own vote (read when the card opens; the thumbs wait for it, since the same thumb
  pressed again takes the vote back), and says so when it fails.
- **The numbers did not count other people's votes.** Nothing in the database kept
  `discoveries.upvotes` / `downvotes`; the desktop app wrote them itself, which the database
  allows only a discovery's author. `migrations/add_discovery_vote_counts.sql` adds a trigger
  that counts a discovery's votes again after every vote, stops the apps writing the numbers,
  recounts every discovery once, and restates the table's rules: one vote per person, 1 or -1,
  each person reads and changes only their own votes, on discoveries they can see.
- **Both apps vote through one database function**, `cast_discovery_vote`, which reads and
  changes the caller's vote in one transaction and returns the new numbers. Reading the old
  vote and writing the new one in separate requests let two tabs, or both apps, collide; the
  desktop's upsert also failed when a vote was changed.
