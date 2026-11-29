## [Unreleased] -- A Bodleian shelfmark cited as the literature cites it is found (web, branch `claude/vigorous-hopper-993370`)

The shelfmark resolver found nothing, and suggested nothing, for a Bodleian leaf written the way
the literature cites it: `Bodl. MS Heb. e. 25, fol. 5`, `MS Heb. e. 25, fol. 5`,
`Bodl. MS Heb. e. 25/5` and `Bodleian MS Heb. e. 25 fol. 5` all answered nothing, while the
catalogue holds the leaf as `MS heb. e.25/5` (an AI agent's trial of the public pages,
2026-11-29). `shared/shelfmark_alias.py` has a second rule, `BODLEIAN`, beside the
Lewis-Gibson one: it drops the library's name in front (`Bodl.`, `Bodleian`,
`Bodleian Library`, `Oxford`) and reads `fol. N`, `fols. N` or `f. N` as the leaf `/N`, so
these spellings now open the record (`/manuscript?shelfmark=`), Browse and Joins Lab, and the
API's and MCP's Shelfmark search (searched as `MS heb. e.25/5`, with the
`shelfmark_searched_as` warning). A whole volume cited with the library in front
(`Bodl. MS Heb. f. 111`) is found too.

As with the Lewis-Gibson rule, an alias only proposes spellings: the resolver takes one only when
it names a record exactly, and only where the shelfmark as typed found nothing, so a spelling
that resolved before keeps its answer. The series letter comes before the volume, so the series
`f` is never read as a folio. A leaf is read only as digits: `fol. 5a` (a side, or a lettered
leaf of its own in some volumes) and `fols. 5-6` are not rewritten. Tests check every Oxford
`MS heb.` shelfmark in `libraries.csv` cited by folio (its candidate names the same records as
its stored spelling, all of them Oxford's), that no stored call number of any library is
rewritten, and 17 spellings of the sample through the real resolver with the alias step and
without it.
