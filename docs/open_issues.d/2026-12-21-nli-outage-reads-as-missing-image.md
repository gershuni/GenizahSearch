## P2 web: An NLI outage reads as a missing image, for good
Where: `web/api.py` (`/api/nli_image/{fl_id}`, `/api/nli_image_by_sysid/{sys_id}`, Cambridge's fallback to NLI), `web/static/manuscript_viewer.js::handleImageError`
Opened: 2026-12-21
Status: ⏳ Needs a check: fixed on the branch `claude/nli-outage-503`; check on the live site after its deploy

While NLI's circuit breaker was open (`shared/nli_circuit_breaker.py`, three failures close NLI off
for 60 s), the NLI image routes answered 404 "Image not found", the answer for an image that does
not exist. A manuscript whose image list did not come was remembered for 60 s as having none, and
answered 404 too. The viewer then ran out of fallbacks and said "Image not available"; nothing
said the library was not answering, and nothing tried again once the breaker closed.

Evidence: a survey answer about the manuscript page and its session recording, 12 December 2026
(evening, UTC). The manuscript was an RNL fragment, Ms. EVR ARAB II 11 (sys_id
990000862190205171, 7 pages, images from NLI); the route answered 404 again and again, the viewer
said "Image not available", and the reader left by the Ktiv link. On 2026-12-20 all seven pages
load at NLI and through the site, so it was passing.

The fix: 503 with `Retry-After` when NLI did not answer (the breaker open, a timeout, a 5xx, a
429, a remembered outage), 404 only when NLI answered and has no image; the viewer asks the
failed route once more, says the library's server is not answering, tries again after the wait
and gives "Try again now". The other libraries' routes already answered 503 while their breaker was
open; a single timeout there answered 500 (502 at Katz) and now answers 503 too.
