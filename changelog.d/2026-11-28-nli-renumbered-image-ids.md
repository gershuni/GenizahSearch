## [Unreleased] -- Images after NLI renumbered its image ids (web + desktop, branch `claude/vigorous-poincare-889eb6`)

NLI renumbered its image ids. The search index's page locators (`IE…_P…_FL…`) carry the ids
from when it was built, and NLI answers each one HTTP 500 `identifier`: on 2026-11-28, 0 of 33
seeded locators (3 per library) was in NLI's current manifest for its volume, while the id at
the locator's place answered. Browse asks for a page's image by its place and was not affected.

- **Nothing asks NLI for an image by a locator's id any more** (both apps). Browse's and
  Search's *Add to Puzzle* name the page by its place (`?add=<sys_id>,page:<index>`,
  `web/puzzle_add_link.py`); an Oxford image that fails falls back to NLI's by place, not to
  the dead id; the desktop viewer no longer builds an address from a Katz page's id (it showed
  no image); `BrowsePage.thumb_url` / `image_url` are no longer built from it
  (`web/services.py::get_thumbnail_url` and `get_full_image_url` are gone).
- **An id NLI does not know is not an NLI outage** (`shared/nli_fetch.py::nli_refused`, both
  apps). Its 500 `<parameter>identifier</parameter>` counted toward the NLI circuit breaker:
  three such requests closed every NLI image off for a minute.
- **The API names a page's image in its own volume, and only where a route answers**
  (`shared/search_serializer.py::page_image_route`): /api/browse's `image.url` and
  /api/search's `image_url` add `suffix` for a later volume (they named volume 1's image), use
  NLI's route (CUL and JTS included) and Manchester's own (offset past the earlier volumes), and are null for
  Oxford, Mosseri, Lehmann and Geneva, where the route answered "Image not found" or, for
  Oxford's own route, an HTML page. A library not measured keeps NLI's route, as before.
- **Katz Center scans show again on transcribed pages** (both apps). A page found its Penn scan
  by its index id, which NLI no longer has, so Browse showed NLI's image instead. A page whose id
  is not in NLI's current list now takes the scan at its place, the one matched to the NLI image
  shown there (`web/components/image_resolution.py`, `desktop/viewers.py::set_katz_page`). On 10
  real pages checked by eye the two showed the same side.
- **Add to Puzzle carries the page's volume**, and the Puzzle reads that volume's images
  (`web/pages/puzzle.py::_resolve_folios`; Manchester's list from that volume's first canvas).
