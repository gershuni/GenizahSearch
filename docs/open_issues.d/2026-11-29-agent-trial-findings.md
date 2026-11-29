## P3 api: /api/browse gives PGP's languages as a list of single letters
Where: `shared/browse_service.py::_pgp_sync`, `shared/search_serializer.py::_build_pgp_subset`
Opened: 2026-11-29

`metadata.pgp.languages_primary` and `languages_secondary` come back as
`["H","e","b","r","e","w",","," ","J", ...]`. pgp.db stores each as one string
("Hebrew, Judaeo-Arabic"): all 31,400 documents that have a primary language hold a
string, none a JSON array (measured on the local sidecar, 2026-11-29). Both functions
call `list()` on it, which splits a string into its characters. The MCP tool
`browse_manuscript_page` returns the same envelope. Found by an agent reading the public
API. Fix sketch: split the string on its commas and strip each name, once, in
`_pgp_sync`; a list stays a list.

## P3 search: A Bodleian shelfmark written with "Bodl." or ", fol. N" is not found and gets no suggestion
Where: `shared/shelfmark_alias.py`, `web/services.py::resolve_shelfmark`
Opened: 2026-11-29

`/manuscript?shelfmark=Bodl. MS Heb. e. 25, fol. 5` answers "Shelfmark not found" with
no similar shelfmarks, where a loosely written Cambridge, Mosseri or British Library
shelfmark gets a list. Measured through `resolve_shelfmark` on the real catalogue
(2026-11-29): `Bodl. MS Heb. e. 25, fol. 5`, `MS Heb. e. 25, fol. 5`,
`Bodl. MS Heb. e. 25/5` and `Bodleian MS Heb. e. 25 fol. 5` all answer `none`;
`MS. Heb. e. 25/5` and `heb e 25 5` answer `exact`. So the library's name before the
shelfmark, and the leaf written as "fol. N", each defeat the lookup. This is how the
printed literature cites these leaves. Fix sketch: an Oxford rule in
`shelfmark_alias.alias_candidates`, beside the Lewis-Gibson one: drop a leading
`Bodl.` / `Bodleian` (and `Oxford`), and read `, fol. N` / ` fol. N` / `f. N` as `/N`.

## P3 api: /api/browse and the MCP tool do not say that a PGP text is a join's
Where: `shared/search_serializer.py::serialize_browse_payload`, `web/mcp_server.py`
Opened: 2026-11-29

For a manuscript whose PGP document is made of several fragments, the text with
`text_source: "pgp_transcription"` is the document's, and can hold what is written on
the other fragments; nothing in the envelope says so or names them. T-S AS 151.33 and
T-S NS J384 are one PGP document (8779): an agent learned of the join only by reading
both records and seeing the same description. The plain pages say it since 2026-11-29
(`web/transcription_page.py::scope_html`, from `shared/page_texts.py`); the JSON does
not. Fix sketch: an additive `metadata.pgp.fragments` (shelfmark and sys_id of each, in
PGP's order) from `manuscript_record.document_fragments`, and a sentence in the MCP
tool's `how_to_cite` or warnings when there are several.

## P3 docs: The API's documentation does not say what the shelfmark search mode matches
Where: `docs/SEARCH_API.md` (the `search_mode` row), the OpenAPI description in `web/search_api.py`
Opened: 2026-11-29

`POST /api/search` with `{"query": "T-S NS J22", "search_mode": "shelfmark"}` returns
11 manuscripts on the live site (2026-11-29): T-S NS J22 first, then T-S NS J220 to
J229. The mode finds every shelfmark that begins with the query; the documentation
describes every other mode and says of this one only "call number lookup", and
`/llms.txt` gives it as the way to find a manuscript by shelfmark. An agent that takes
every result as the manuscript asked for mixes eleven fragments. Fix: say in the
`search_mode` row and in the OpenAPI text that the mode matches the beginning of a
shelfmark, the exact one first, and that `/manuscript?shelfmark=` is the exact lookup.
