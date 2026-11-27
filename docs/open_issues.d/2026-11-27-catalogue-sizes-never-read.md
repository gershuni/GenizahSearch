## P3 data: The catalogue detail never reads the sizes: their table has no record ids
Where: `shared/fjms_service.py::FjmsService.get_catalog_detail`

`get_catalog_detail` reads `catalog_sizes` by `UnitCatalogRecId`, but the sidecar in use
(`fjms_enrichment.db` 5.1.0, measured 2026-11-27) keys that table by `AlmaId` and `Shelfmark`
and has no record id. The query fails with "no such column: UnitCatalogRecId", the error is
logged at debug level, and the sizes come back empty wherever the detail is used: the
catalogue details, the manuscript-details route's `fjms_catalog` section, and the plain record
page. A manuscript's dimensions then show only where a description or a full catalogue text
gives them (L-G Bib.VII.37: 22.7 x 28.5 cm, in its full text only).

Found while building the plain record page, whose strict read treats a missing table or column
in the detail's later parts as the sidecar's schema rather than a failed read
(`shared/fjms_service.py::_schema_gap`), so the page is not affected beyond the missing sizes.

Fix sketch: when the table has no `UnitCatalogRecId`, read it by `AlmaId` and show the sizes as
the manuscript's own rather than a catalogue record's; check the desktop dialog and the
details route against the new shape.
