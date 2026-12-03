## [Unreleased] -- "Also short" returns everything Normal does (web + desktop, branch `claude/short-contains-normal`)

- "Also short passages" (and the first search of "Also very short") now returns every manuscript
  the Normal length returns for the same text. Before, it missed 0-37 of them per text on the ten
  texts measured: matches of about 40-60 letters that the short rule's narrower window put under
  a stricter edit-density limit than the ordinary rule's window does. A candidate the short rule
  rejects is now judged again by the ordinary rule and kept if that accepts it.
- Measured on the production index (widest-40, normal depth): the additions are exactly the
  manuscripts that were missing (Antiochus +1, the six held-out pilot texts +0-5, three Birkat
  Hamazon sections +20-37); nothing is lost; on the Antiochus deck one more witness (59 -> 60 of
  83), noise unchanged. Engine time is unchanged within run-to-run noise.
- A manuscript "Also short" already returned can gain a passage from the ordinary rule, and so a
  slightly higher score. With "Also very short", 0-17 manuscripts per text that were shown among
  the very short additions now appear in the main list, where Normal had them; no new addition
  appears. Conditions and the very short second search carry the same rule.
- With "Min. chunk matches" set, a passage found only by the short rule can join two passages the
  ordinary rule keeps apart. The filter now counts a manuscript's separate passages under each
  rule as well as merged, so it still keeps every manuscript Normal keeps, and the row's chunk
  count reports that number (it can exceed the passages highlighted on the row); the page's saved
  results keep it. The JSON export lists the highlighted passages only.
- Short policies get new policy ids; the bare width presets keep theirs.
  `shared/passage_policy.py::PassagePolicy.ordinary_fallback`, `fallback_pair`;
  `QueryReport.accepted_by_ordinary_pair`; `docs/specs/passage-matching-algorithm.md`, section 8.3.
