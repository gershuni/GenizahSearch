## [Unreleased] -- A plain page for each manuscript page, with its text (web, branch `claude/pr3e-page-text-2b3db4`)

Each transcribed page of a manuscript now has a page of its own, at
`/manuscript/<system number>/page/<locator>`: ordinary HTML with no JavaScript, beside the
record page (new `web/transcription_page.py`). Until now a page's text was served only under
`/api/`, which robots.txt refuses to every crawler, and on Browse, which needs JavaScript.

- **The address names the page by its locator** (`IE…_P…_FL…`, as `/api/browse` takes it),
  never by its number: numbering can start again in each volume, and for a number a
  manuscript does not have the search engine answers the nearest page.
- **The same text as the API:** the page is built from what `GET /api/browse` answers for
  that page, by the same code (`fetch_browse_bundle`, `serialize_browse_payload`): the
  Princeton Geniza Project's transcription of the page where there is one, else the
  automatic transcription, cut at the API's 4,000 characters, and the page says when it was
  cut. Each text has its credit (`shared/transcription_credits.py`); a PGP text whose document
  is a translation is credited as a translation.
- **The page:** its label and the manuscript's shelfmark with a link to the record; the text
  inside `<bdi>`, exactly as the API gives it; the previous and next transcribed pages from
  the record's page list; links to Browse (with the image and any other scholarly editions),
  to the same page as JSON, and to its image.
- **Image links that open (fixed):** the record page's "its image" asked NLI for the image id in
  the page's locator, and NLI renumbers its images: for T-S 13 J 2.5 and L-G Bib.VII.37 its
  manifests now list other ids, so the link answered "Image not found", and each such answer
  counted toward the NLI circuit breaker (none of 93 sampled locators' ids was in NLI's
  manifests). Both pages now ask for the image as Browse does, by the place the locator names
  in its volume (`web/transcription_page.py::page_image_href`): through NLI's current manifest
  (`/api/nli_image_by_sysid`) for Cambridge, JTS, the National Library of Russia, the British
  Library, AIU and NLI, through Manchester's own images for a Manchester manuscript. Where
  neither was seen to answer (Oxford, Mosseri, other libraries), or a volume's manifest cannot
  be told from another's, there is no image link, and Browse, linked beside it, shows the image.
- **Every outcome is said:** a locator the manuscript does not have is 404 with the number of
  transcribed pages, and the page that comes back must carry the locator asked for, so another
  page is never shown; "No transcription for this page."; a read past its deadline is 504, as
  the API; the catalogue still loading is 503.
- **Limits:** a page request spends `/api/browse`'s own counters, once: its 120-a-minute
  limiter and the daily budget shared with search and parallels (`SEARCH_API_DAILY_LIMIT`),
  through the new `web/search_api.py::charge_browse`, which the API's handler now calls too.
- **The record page links to them:** each transcribed page in its list gains a link "its
  text".
- **The record page names its sources:** the identification (system number, shelfmark, call
  numbers, title) as the National Library of Israel's catalogue, with a link to the
  manuscript's current record there; the domains, catalogue records, descriptions, full
  catalogue texts and bibliography as the Friedberg Genizah Project's catalogue database; the
  recorded images as NLI's cross-reference. A note under the opening says these are copies
  that may have changed since, and to check the current record at NLI, FGP or PGP.
- **Links to NLI's own files:** the record page links NLI's catalogue record as MARC XML (not
  for Oxford manuscripts, where NLI often has none) and NLI's IIIF manifest of the images, one
  per volume.
- **Who may fetch it:** as the record page (everything under `/manuscript`): disallowed in
  robots.txt except to the fetchers that act on a person's request, never indexed, never
  cached, no session cookie.
