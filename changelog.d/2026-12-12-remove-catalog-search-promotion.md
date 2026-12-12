## [Unreleased] -- The catalogue search's launch promotion removed (web + desktop, branch `claude/remove-catalog-search-promo-d82e8d`)

### Removed
- **The one-time "New"** on the catalogue search, in both apps: the highlighted search-mode list
  with its "New! Catalog (%)" item, and "New! Fuzzy search" on Title's switch. The list and the
  switch now always read as they do once the "New" is spent.
  - Website: `web/components/new_mark.py` and its amber classes in `common.css` are gone;
    `/reset-hints` no longer clears its keys. What the readers' storage already holds is left
    unread.
  - Desktop: `GenizahGUI._update_new_feature_marks` and its call sites are gone. The
    `catalog_mode_new_seen` / `title_fuzzy_new_seen` flags already in config.pkl are left unread.
- **The website's New Features! line** for the catalogue search ("New: search the catalogue
  information about the manuscripts...", from 10.1.0). The menu's key is unchanged, so no reader
  gets the unread dot. `/whats-new` keeps the 10.1.0 entry.

### Kept
- The Catalog item's tooltip, "Search the catalogue information", built by the mode list's option
  slot, now in `web/components/mode_list.py`. The slot's captions, hidden choices and line above
  Title are unchanged.
- The three desktop startup tips: Catalog mode, "Found in the catalogue records" and Title's Fuzzy
  search. Turning Fuzzy search on in Title mode still retires its tip, and so does running a
  Catalog search or a Title search with Fuzzy search.
- `option_help.for_select` loses its `tooltip=` switch, which only the "New" used.
