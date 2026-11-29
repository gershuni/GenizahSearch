## P3 browse: A metadata-only Katz page shows the other side's scan for a moment
Where: `web/components/image_resolution.py` (the `katz_idx = page_idx` fallback)

Browse draws a metadata-only Katz page (no transcription) before its catalogue folio rows
arrive. Until then `catalogue_folios` is `None`, so the scan is taken by the page's own index;
once the rows land, the scan is taken by the folio's side. Where NLI's list does not follow the
folio order, the two differ: on Halper 77 (`990001664240205171`, NLI's list is 1v, 1r), page 2
(folio 1v) first shows the recto's scan, then the verso's. The right scan always arrives: with
the render-smoke test waiting for it, 0 failures in 20 runs (40 metadata-only cases),
2026-11-28. The test used to accept the first Katz scan and failed in 4 of 22 runs.

Fix sketch: on a metadata-only page whose folio rows are still loading, draw no Katz scan
until they land, without changing the case where no folio rows exist at all.
