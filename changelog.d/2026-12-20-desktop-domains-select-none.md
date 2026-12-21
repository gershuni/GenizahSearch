## [Unreleased] -- Desktop: the Search Domains filter's "Select None" hides every result with a domain (desktop, branch `claude/desktop-search-results-line`)

- **Every domain the results carry now has a box in the Domains filter.** A result tagged only
  with a third-level domain, such as Talmud Bavli (under "Talmud Bavli: Texts and Anthologies",
  under Rabbinic Literature), had none when no result carried its second-level domain. Neither
  its own box nor "Select None" could exclude it, so after Select None those results still
  showed. Counted over the catalogue, 25,481 manuscripts stayed whenever their own domains were
  the whole result list; now none do. A second-level domain now shows when it or one of its
  own domains is among the results, with their count, and a domain the levels do not place gets
  a box of its own (`desktop/dialogs_filter.py::DomainFilterDialog`). Parallels Search uses the
  same dialog.
- **"Uncategorized" counts the whole result list**, not the rows loaded so far, so Select None
  also hides the results further down that have no domain (`GenizahGUI._open_domain_filter_dialog`;
  Parallels Search already counted its whole list).
- **The label beside the Domains button is in the window's language**: "[119 מוחרגים]", not
  "[119 excluded]" in a Hebrew window, as Parallels Search's label already was.
- **Tests:** `tests/test_desktop_domain_filter_select_none_qt.py` (new; eight of its ten fail
  without the change).
