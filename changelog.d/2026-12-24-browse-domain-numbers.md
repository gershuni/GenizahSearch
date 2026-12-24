## [Unreleased] -- Browse by Identification: a domain lists all that stands under it, and its number says how many (web + desktop, branch `claude/browse-domain-numbers`)

### Fixed

- **A domain lists everything under it in the tree, at any depth.** It listed its own records and those of the
  parts right under it: nine of the 25 top domains left out manuscripts of their third level, or of a part
  recorded without its parent. Piyut and its Interpretation listed 24,452 manuscripts and its part Piyyut 51,302;
  it lists 51,324. "Search in these results", Search's domain filter and the public API's `domains` read a domain
  the same way (`shared/fjms_service.py::_domains_rows`), so they find more under such a domain, and leave out
  more where it is excluded.
- **The number beside a domain is the number of manuscripts it lists.** A manuscript in two parts of a domain
  counted twice under it (Bible: Texts and Translations: 56,028 beside the name; 48,372). All 202 numbers of the
  tree now equal their lists. They are counted again once, in about 2 s, and kept beside the catalogue.
- **"Other" is one domain under each domain that has it.** On the desktop a click on any of the fifteen listed
  all of them; the chip now names the one it is, "Other (Kabbalah)", and so does the link from Browse.
