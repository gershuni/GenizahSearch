## P2 search: A joined document's text is a hit on a fragment that does not hold the match
Where: `shared/editions_indexer.py::pgp_documents` (one copy per linked fragment), `shared/editions_search.py::_folded_row` (`also_in`)
Opened: 2026-11-30

A PGP text is indexed once per fragment its document links, each copy holding the whole text, so
a joined document is found on each fragment. The editions index now places a joined text's
sections only on the fragment whose IIIF manifest holds their canvas, and leaves the rest
unlocated in every other copy. A copy on a fragment that holds none of the match still answers
the search, with its page not identified: PGP 30838 (source 10) has one section, on T-S 12.821
canvas 2, and also links ENA 3682.5. A search for that section's words with a JTS library filter
returns ENA 3682.5 alone; without the filter ENA 3682.5 is named in `also_in` under T-S 12.821.
Fix sketch: a part known to be on another fragment carries that fragment's `sys_id` and page in its
boundary, so a hit there is that manuscript's (and a library filter judges that manuscript), or the
copy leaves such parts out of what it answers for.

## P3 search: In the editions leg, a match crossing into the next page can hide that page's own match
Where: `shared/search_engine.py` (the editions leg's scan: `pos = max(m.end(), pos)` after a page is settled)
Opened: 2026-11-30

The editions counterpart of GS-44. After a match that starts on one part of an edition and runs
into the next, the scan resumes at the match's end, so a match that begins on the next part inside
that span is not found: text `שלום שלום שלום`, page 1 `[0,5)`, page 2 `[5,14)`, query `שלום שלום`
keeps the crossing match `[0,9)` and never sees `[5,14)`. Found by reading the code (Codex audit,
2026-11-30); how often it happens is not measured. Fix sketch: after settling a page, resume at the
next unsettled part's start even when that is before the match's end.

## P3 data: Many scholarly texts cannot be placed on a page because their canvases do not number the fragment's images
Where: `shared/editions_indexer.py::_canvas_numbers`, `fgp_documents` (whole-document rows' `page_num`)
Opened: 2026-11-30

The index now reads a page number only from a canvas at `<the fragment's own manifest>/canvas/N`
(Cambridge's form). Canvases addressed by an identifier (Princeton's Figgy manifests for JTS and ENA),
the Bodleian manifests' `.../canvas/<shelfmark>/N.json`, Manchester's `canvas/cN`, NLI's
`IIIFv21/FL<id>` and PGP's own textblock canvases are left unread, and so are their texts' pages: on
the local sidecars (2026-11-30) 326 PGP copies with identifier canvases, 147 with Bodleian ones and
137 with textblock canvases that were placed before (by the sidecar's `canvas_num`, which for an
identifier canvas counts sections across the edition) are now unplaced.
PGP sections placed by their recto / verso labels (202 copies) are unplaced too: a label is the
document's heading, and a document's recto can be on the fragment's verso. FGP whole-document rows are
no longer placed by `page_num` (a page of the PDF the transcription came from). Fix sketch: an NLI
canvas names its page's FL id directly; for the others, read each manifest's canvas order once and keep
a canvas -> image number table beside the sidecar, used only where the manifest is this fragment's.
