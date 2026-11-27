## [Unreleased] -- Lewis-Gibson shelfmarks as libraries write them: the alias rules (web, branch `claude/pr3b-alias-rules-fd7279`)

The new `shared/shelfmark_alias.py` turns a loosely written shelfmark into the catalogue's
spelling. Its first rule is for the Lewis-Gibson collection: `L-G Bible 7.37` (the holding
library's own form), `L-G Bib. 7.37`, `Lewis-Gibson Bible 7.37` and Cambridge's classmark id
`MS-LG-BIBLE-00007-00037` all become `L-G Bib. VII 37`. Today none of them finds the manuscript.

- An alias changes how a shelfmark is written, never which manuscript is meant. A spelling the
  catalogue already holds is not rewritten, so `L-G Bib. V 37` keeps its own record.
- Only a complete shelfmark is rewritten, and only to a volume its series has: `L-G Bib.737`,
  `L-G Bib` and `L-G Bible 9.1` give nothing.
- The module only proposes spellings; each is to be checked against the resolver, exactly.

**Not wired yet:** no lookup calls the module, so nothing on the website changes with this
entry. The plain record page's shelfmark lookup, Browse and the API's Shelfmark search take it up
in a later change.

Tests check every proposal against `libraries.csv` (`tests/test_shelfmark_alias.py`), including
that the rule's series and volumes are the catalogue's; each part of the rule was removed in turn
and a test failed for it.
