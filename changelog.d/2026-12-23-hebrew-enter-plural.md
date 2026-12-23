## [Unreleased] -- Hebrew: "enter" in the plural, as the site addresses its readers (web + desktop, branch `claude/hebrew-enter-plural`)

### Changed
- The Hebrew strings that ask the reader to enter something (a search, a shelfmark, a name, an
  email address, a password) said "הזן", the masculine singular; they now say "הזינו", the plural
  the rest of the site uses, with the verbs beside them to match ("ומצאו"). 32 strings, in both
  apps (`shared/genizah_translations.py`); "your email address" drops "שלך". Browse's lead line
  also reads "לעיין" for "לדפדף". `tests/test_hebrew_enter_plural.py` fails a new string in the
  singular.
