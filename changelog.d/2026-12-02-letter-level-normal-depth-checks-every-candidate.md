## [Unreleased] -- Letter-level search checks every candidate at normal depth (web + desktop, branch `claude/letter-level-parallels-handoff-760cc3`)

- Normal search depth verifies up to 50,000 candidates instead of 3,000, which is every candidate
  on almost every text measured (22K-55K). At ordinary passage length this adds 0-8 manuscripts on
  the six held-out pilot texts and one more witness on the Antiochus deck; nothing is lost. Engine
  time goes from about 0.5 s to about 1-1.5 s.
- "Also short" and "Also very short" judge only the strongest 3,000 candidates by the short rule,
  as before, and every other candidate by the ordinary rule. Judging all of them by the short
  rule added 61-435 manuscripts per text, almost all a shared formula, verse or number. Deep and
  deepest are unchanged; conditions still judge every candidate by their own rule. The Search
  depth tooltip says so on both apps; its sentences now live once, in
  `shared/passage_policy.py::DEPTH_TOOLTIP`.
- The public API's projected cost is now 0.8 s a witness (measured 0.77 s on a 25-witness request),
  so a 10 s passage ceiling admits 12 witnesses rather than 13. At the default 30 s ceiling the
  limit is still 25.
- The bare width presets keep their measured policy ids; the product's normal-depth policies get
  new ones. `shared/passage_policy.py::DEPTH_PROFILES`, `SHORT_RULE_CAPS`,
  `PassagePolicy.short_rule_cap`; the measurements are in
  `docs/specs/passage-matching-algorithm.md`, section 10.2c.
