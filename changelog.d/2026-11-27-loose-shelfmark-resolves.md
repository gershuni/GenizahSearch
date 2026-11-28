## [Unreleased] -- A loosely written Lewis-Gibson shelfmark finds its manuscript (web, branch `claude/quirky-brahmagupta-0fedf7`)

`L-G Bible 7.37` is how the holding library writes the manuscript the catalogue stores as
`L-G Bib.VII.37`; an agent also tried `L-G Bib. 7.37`, `Lewis-Gibson Bible 7.37` and
Cambridge's `MS-LG-BIBLE-00007-00037`. None of them found anything. Now each finds it, through
the alias rules of `shared/shelfmark_alias.py`:

- **The plain record page** (`/manuscript?shelfmark=`), **Browse** (`/browse?shelfmark=` and its
  go-to box) and **Joins Lab** open the manuscript; a shelfmark several records share lists
  them, as its stored spelling does. One order, in `web/services.py::resolve_shelfmark`: an
  exact match, a catalogue form, the alias, then the similar shelfmarks. An alias answer
  replaces only the similar shelfmarks: before, Browse opened a lone similar shelfmark it
  happened to find.
- **The API's and MCP's Shelfmark search** (`POST /api/search`, `search_manuscripts`): a search
  that finds nothing is searched once more as the catalogue writes the shelfmark, and also
  without a library's name in front (`CUL L-G Bib. VII 37`, which found nothing either). The
  results keep the query as sent and carry a new warning, `shelfmark_searched_as`, naming the
  spelling searched. The second search runs in the same request, with the same filters and
  under the same deadline, and is counted once. It returns only the manuscripts the shelfmark
  resolver names for that spelling: without that bound, `Manchester A 1` searched as `A 1`
  returned 59,931 records. A library's name keeps choosing the library: where two libraries
  hold the same shelfmark, the named one's record is returned, as Browse opens it.
- An alias changes how a shelfmark is written, never which manuscript is meant: a spelling the
  catalogue holds keeps its answer (`L-G Bib. V 37` opens its own record), and a partial one
  (`L-G Bib.737`) still finds nothing.

The desktop is unchanged: nothing in the search engine or the resolver changed.

Tests: 41 spellings of the manuscript on the real `libraries.csv`, with the alias and without
it (an input that resolved keeps its answer); the API and MCP search on the real index (local
data); Browse's page; and a mutation pass, each part removed in turn.
