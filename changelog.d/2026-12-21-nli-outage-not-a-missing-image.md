## [Unreleased] -- A library that does not answer is no longer shown as a missing image (web, branch `claude/nli-outage-503`)

### Fixed

- **An NLI outage read as "Image not available", for good** (design review 2026-12, web item 0;
  a reader's survey answer and session recording of 12 December). While NLI's circuit breaker was
  open, its image routes answered 404, the answer for an image that does not exist, and the viewer
  gave up.
  - `/api/nli_image/{fl_id}` and `/api/nli_image_by_sysid/{sys_id}` answer 503 with `Retry-After`
    when NLI did not answer: the breaker open, a timeout, a failed connection, a 5xx, a 429. 404
    is kept for an image NLI does not have (an id it no longer knows is still not an outage).
    `Retry-After` is the breaker's time left, or its 60-second window while it is still closed.
  - A manuscript whose image list did not come because NLI did not answer is remembered as an
    outage, not as having no images (the same 60 seconds as before): asked again meanwhile, the
    route says 503, not 404.
  - Each request learns whether NLI failed it from the breaker itself
    (`shared/nli_circuit_breaker.py::watch_trouble`), which every NLI call site already reports
    to; no helper passes a flag up.
  - The same for Cambridge's fallback to NLI's image, and `/api/proxy_image` names its wait for
    NLI's hosts. At Cambridge, Manchester, JTS and Katz a timeout or a failed connection answers
    503 with `Retry-After`, as an open breaker there already did (it was 500, or 502 at Katz).
- **The image viewer says so** (`web/static/manuscript_viewer.js`): when every source has failed,
  it asks the website's route once more what happened. For a 5xx or a 429 it says "The library's
  image server is not answering", tries again by itself after the route's wait (five times, about
  a minute apart), and gives a "Try again now" link; the image then starts again from its first
  address. If the route answers with the image (the library came back meanwhile), the image is
  loaded again, once. A synthetic record, which skips NLI, is asked too: its library image comes
  through the website's own route. When the last fallback has no image, the image's first
  route is asked too: a library that is not answering (a Cambridge 503 before NLI's 404) is not
  hidden by its fallback. A missing image still says "Image not available". Browse, its full screen and Quick
  View carry the texts in the reader's language (`web/components/image_resolution.py::
  failure_label_attrs`).

### Tests

- `tests/test_image_outage_answers.py`: the routes' 503 and its wait, against 404 for a missing
  image; a remembered outage stays 503; the other libraries' timeouts; the breaker's note of a
  request's trouble (per thread, nesting). 12 of its 15 tests fail on the code before.
- `tests/js/manuscript_viewer_credit_check.js`: the viewer's message, its wait from Retry-After,
  "Try again now" putting the image back, the stop after five tries, an image shown again when the
  route answers with it (once, and only for an image type), a synthetic record's Cambridge
  image, the first library's outage or image behind a fallback's 404, 404 unchanged, and that a library's
  own address is never asked from the page.
