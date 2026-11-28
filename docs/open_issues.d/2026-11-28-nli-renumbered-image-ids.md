## P2 web: Saved and published puzzles hold NLI ids from before NLI renumbered them
Where: `web/pages/puzzle.py` (`load_document`, `_restore_tab_canvas`, `_invalidate_and_refetch`), `desktop/puzzle.py::_load_document`, `shared/puzzle_export.py::compose_puzzle_export`

A puzzle fragment keeps the NLI image id it was added with (joins.db `fragments_json`, the
published copies, tab storage). Ids saved before the renumbering are ids NLI no longer knows:
`/api/puzzle_image?fl_id=` and the direct IIIF fallbacks fail for them, unless the processed
image is already in the cache, which is keyed by the id. Ids added through Browse's or Search's
*Add to Puzzle* were the locator's, so even recent puzzles may hold them. Exports, published
images and the Reading Desk's puzzle pane drop such fragments without notice. Not measured how
many saved fragments are affected.

Fix sketch: when a fragment's id is not in its manuscript's current list
(`_resolve_folios`), find it again by its folio label, else its page index, and save the new id.

## P3 desktop: The Result dialog's "open in NLI's viewer" link names the page by its locator id
Where: `desktop/result_dialog.py::open_viewer`
Opened: 2026-11-28

The link is `…docid=PNX_MANUSCRIPTS<sys_id>-1,FL<id>` with the page's locator id, which NLI no
longer knows (it renumbered its image ids). Not checked what NLI's viewer then opens (the
manuscript's first image, or an error). Fix sketch: the id at the page's place in the current
list (`images_nli`), or the manuscript alone.

## P3 browse: Browse and the API show the locator's FL id as the page's NLI image id
Where: `web/pages/browse.py` (the details panel's "FL ID"), `shared/search_serializer.py::_build_browse_image` (`sources[].fl_id`)

Browse's details panel shows "FL ID" and /api/browse's `image.sources[].fl_id` gives the
page's locator id, which NLI no longer knows (renumbered; 0 of 33 sampled in its manifests,
2026-11-28). A reader or an agent who asks NLI for it gets HTTP 500. /api/browse's `fl_id`
parameter still finds the page by it, and only by it. Fix sketch: label it as the index's page
id, or give the id at the page's place in NLI's current list.
