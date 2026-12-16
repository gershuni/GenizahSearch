## [Unreleased] -- Letter-level search picked while its index opens no longer offers to download it (desktop, branch `claude/passage-gate-load-window`)

- **No question about an index that is already there.** The letter-level index is opened on a
  worker in the first seconds after the window appears. Picking letter-level search in Parallels
  Search during those seconds read as "no index", and the app asked whether to download the index
  or build it here, though it was already on the computer. Now nothing is asked while the index is
  being opened. The pick is kept, and letter-level search comes on when the index is open.
- **If the index is not found, the question still comes.** Once the index has been looked for and
  is not there, the app asks, as before. A pick made while the index was being opened counts as
  asked for on purpose, so "Do not ask again" does not hide the question.
- **The line under the method says what is happening.** While the index is being opened, the line
  reads "The letter-level index is being opened." The line goes once the index is open or found
  missing.
- **Where it lives.** The rules for when to ask moved from `GenizahGUI._maybe_offer_passage_build`
  to `desktop/passage_offer.py::maybe_ask`, which now also checks `_passage_load_in_flight`.
