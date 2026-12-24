## P2 data: The number beside an author is not how many manuscripts the author's list has
Where: `shared/fjms_service.py::_query_browse_authors_v5`, `_build_browse_conditions`
Opened: 2026-12-24

Browse by Identification, both apps. The authors' list counts `COUNT(*)` over distinct (manuscript, title,
author) rows, so a manuscript recorded under two titles of one author counts twice; the listing counts
manuscripts. Measured on the full catalogue, the number in the list and the manuscripts listed: Moses b.
Maimon 6,832 and 5,164; Saadiah Gaon 5,798 and 4,653; Isaac al-Fasi 3,516 and 3,423; Samuel b. Hofni 1,243
and 1,060. The other way too: the author with no name has 5,045 in the list and 5,207 manuscripts, since the
listing takes a record's direct author (`c.Author = ?`) also where the record has a title, and the count
takes it only where there is none.

Fix sketch: count distinct manuscripts per person over the union of the two paths, each with the listing's
own condition, and pin the two against each other for every author of a small catalogue. The numbers are
kept in `<file>.browse_cache.json`: raise `_BROWSE_CACHE_VERSION`. The per-domain list is read at each
choice of a domain, so measure its time (the present query was written to go from 30 s to 0.3 s). Works count
rows of one title and look right; check them the same way.
