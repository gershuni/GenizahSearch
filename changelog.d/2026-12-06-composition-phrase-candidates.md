## [Unreleased] -- Composition Search: phrase-ranked candidates and Max frequency in pages, behind a switch (web + desktop, branch `claude/composition-phrase-candidates`)

`COMPOSITION_PHRASE_CANDIDATES_ENABLED`, off by default on both apps: with it off,
nothing changes (a golden file of the chunk method's full output pins it).

With it on, the chunk method of Composition Search (Exact, Variants, Fuzzy; not the
letter-level method) no longer reads only the first 50 documents holding a chunk's words
anywhere:

- A chunk's candidates are the pages holding every word, in every spelling its check
  accepts; the pages holding the words as a near phrase come first. A phrase page past
  the first 50 is found, and so is a page with lacuna brackets between two words.
- Max frequency counts the distinct pages holding the phrase itself (a page's two
  transcriptions once; a match across a page break on the page where it starts), so it
  filters at any value, 50 and above included.
- A page found by a common run of words stays in the results when a less common run of
  the text is found on it too.
- A chunk whose candidates cannot all be read in time keeps its pages in the results, and
  the search says it may have missed some ("N+", partial).

The "?" of Max frequency and the public API's description of `max_freq` say which count
applies; `/api/parallels` echoes `max_freq_counts: "pages_with_phrase"` when the switch is
on. To be measured on the real index (query time, candidates per chunk, how often a search
ends partial) before it is turned on.
