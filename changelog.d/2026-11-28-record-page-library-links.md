## [Unreleased] -- The record page links the holding library's own manifests, records and images (web, branch `claude/record-library-manifests-7b427c`)

The plain record page (`/manuscript/<system number>`) now lists, under "Other ways to read
this manuscript", the holding library's own links for the manuscript, other than NLI's
(new `shared/library_manifests.py`):

- **Cambridge** (CUL and Mosseri records): the Cambridge Digital Library's IIIF manifest and
  its TEI catalogue record, for the item the app's record-level decision names
  (`MetadataManager.resolve_cambridge`); a record made of several items gets each.
- **JTS:** the Princeton Digital Library's IIIF manifest whose shelfmark is exactly that of
  one of the record's images (never with a leaf number stripped).
- **Manchester:** LUNA's IIIF manifest of each image, by the image's own file name.
- **Penn (Katz):** the IIIF manifest of the record's Penn item, or of each named item.
- **Oxford:** what Browse links: the images of the leaf the shelfmark names, recto and verso,
  and the volume's page in the Bodleian's catalogue, with a line saying that the Bodleian's
  site checks first that a browser is asking.

Every address is built from the local data, so the page still reads everything under its one
deadline; nothing is fetched. The links are a ninth part of the record: when they cannot be
read the page says so once, and the record is not complete. Every address was checked on a
seeded, spaced sample on 2026-11-28 (each answered with a manifest or record of that
manuscript); the British Library has no address in the local data, and Penn's XML records
were empty, so neither is linked. Strict readers added: `NliCrossrefService.get_jts_manifest_exact`,
`get_manchester_luna_id(strict=True)`, `nli_crossref_service.katz_items`.
