## P3 search: One word at a line's start or end is missed where a mark is attached to it
Where: `shared/indexer.py::_extract_position_fields`, `shared/search_engine.py::_POSITION_FIELDS`
Opened: 2026-12-24

"Line starts" and "Line ends" for one word look it up in a field that holds each line's first (last) run of
characters as written, so `שלום:` or a bracket standing apart (`] שלום`) is not the word there. Measured
2026-12-24 on the main index, Exact, `שלום`: 92 pages of 6,015 missed at a line's start, 80 of 5,388 at its end
(1.5%). About 34 more come only from the whole-manuscript documents, which is why such a search still reads them
all and takes 10 to 13 s.

Several words are looked up in the text itself since 2026-12-24 and miss none. For one common word that would read
tens of thousands of pages. A fix would store the bare word in the field too, and needs an index rebuild.
