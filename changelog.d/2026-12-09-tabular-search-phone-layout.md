## [Unreleased] -- Web: Tabular Search fits a phone (web, branch `claude/zen-rubin-noxisa`)

- **Tabular Search on a phone: each component the full width.** The components sat side by side
  with a Distance field between them, so on a phone the Distance field kept its 130px while each
  component shrank to a sliver: measured at 390px, a 30px card with 24px word boxes. The rule that
  makes a dialog full-screen on a small phone (no minimum width for any card in a dialog) reached
  the component cards inside the dialog too. Up to 640px the components now stack, each the full
  width (356px at 390), and the Distance between two of them is a narrow field (88px) beside its
  label on a row of its own. Wider screens keep the side-by-side layout.
- `web/pages/search.py` sets `tab-builder-comps`, `tab-builder-comp` and `tab-builder-dist`;
  the rules are in the search page's phone block of `web/static/common.css`. Test:
  `tests/test_phone_layout_rules.py::test_tabular_search_stacks_its_components_on_a_phone`.
