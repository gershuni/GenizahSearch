## [Unreleased] -- The Bodleian's images come through one named client (web + desktop, branch `claude/gracious-gates-wi3gaa`)

The Bodleian's Genizah Fragments site (`hebrew.bodleian.ox.ac.uk`) has been behind an Anubis bot
check since September (GS-255). GenizahSearch asked it for images in three ways the Bodleian could
not tell from the scrapers the check keeps out: readers' browsers loaded its images directly, the
website's server fetched them with a browser's User-Agent and the Bodleian's own address as
Referer, and each desktop fetched them from its own computer. This change makes GenizahSearch one
client the Bodleian can allow by name. The images stay unavailable until the Bodleian does.

### Changed
- **One client.** Only the website's server asks the Bodleian (`shared/bodleian_images.py`).
  Readers' browsers load `/api/bodleian_image/<full|thumbs>/<file>` (`web/services.py::get_oxford_image_src`;
  Browse, Quick View, search results, the reading desk, the candidate grid, Visual Similarity, the
  viewer script's retry), and the desktop asks genizahsearch.com for the same path
  (`via_website`: the image loader, the shelf picker, the join workbench, the puzzle). A link a
  person clicks still opens the Bodleian. `/api/oxford_image` and `/api/proxy_image` use the same
  client and no longer redirect a browser to the Bodleian when it fails: 503 with Retry-After, and
  the viewer shows "Image not available" with its Bodleian link.
- **Named.** User-Agent `GenizahSearch/<version> (+https://genizahsearch.com; <BODLEIAN_CONTACT>)`;
  no Referer.
- **Slow and stops when told.** At most one request a second, two at a time
  (`BODLEIAN_MIN_INTERVAL`, `BODLEIAN_MAX_CONCURRENT`, `BODLEIAN_MAX_WAIT`); the bot check's page, a
  401, 403, 429 or 5xx stops every request for 15 minutes (`BODLEIAN_PAUSE`) or a longer
  Retry-After; two readers asking for one image make one request.
- **Asks once.** Each image is kept on disk (`BODLEIAN_IMAGE_CACHE_DIR`, 20 GB cap,
  `BODLEIAN_IMAGE_CACHE_MAX_BYTES`). Lists and grids use the Bodleian's own thumbnails.
- **Counted.** Each day's requests in `requests_by_day.json` beside the images;
  `scripts/bodleian_requests.py` prints them by month.
- `/api/bodleian_image` is session-free (cacheable by Cloudflare) and charged to the per-address
  image budget (`web/image_proxy_limits.py`).

### Deploy
Code only. Set `BODLEIAN_CONTACT` on the server, and `BODLEIAN_IMAGE_CACHE_DIR` if the default
folder is not on a disk with room. Then ask the Bodleian to let this client through (by the
server's address and the User-Agent).

Tests: `tests/test_bodleian_images.py`, `tests/js/manuscript_viewer_credit_check.js`, and the
Oxford image tests updated to the new addresses.
