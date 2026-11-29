## [Unreleased] -- The translations in the text search (web + desktop, branch `claude/translations-search`)

The FGP and PGP translations (about 6,100 texts, mostly English and modern Hebrew) can be
searched beside the scholarly transcriptions.

- **The Transcriptions selector** has two more choices: "Scholarly and translations" and
  "Translations only" ("Automatic" is now "Automatic only"). "All", the default, reads the
  translations too; "Scholarly" and "Automatic only" give the results they gave. The
  translations are searched once the editions index holds them, and the two choices appear then.
- **An English query** in a text mode asks whether to search the catalogue records or the
  translations, where both can answer it (with "All" too); "Scholarly and translations" and
  "Translations only" search it as typed. Without the translations, the website sends it to the catalogue as before and the
  desktop searches it as typed. English words are found in any case.
- **A hit in a translation** is named "English Translation" or "Hebrew Translation" with its
  translator; it never supplies the text of a result whose own transcription matched, and opens
  on the translation with the match marked. The count line adds "N in translations". The "has a
  scholarly transcription" filter does not count translations.
- **The Transcriptions choice** starts at "All" on each new visit and each start of the
  desktop, and is highlighted while it is another (the desktop too, now); a search with another
  choice that finds nothing offers the other choices beside the catalogue offer.
- **Counts in the result filters:** Prints, PGP, Scholarly transcriptions and Matched in show
  beside each choice how many results it leaves, as Domains and the library filter do.
- **Matched in**, a new result filter in both apps: after a search that read the scholarly
  transcriptions or the translations, it shows only the results that matched in one kind of
  text (the automatic transcription, a scholarly transcription, a translation). The
  "Scholarly transcriptions" filter still asks whether the page has an edition.
- **The editions index** (`shared/editions_indexer.py`, builder 4) holds the translations as
  documents of their own, marked by a `relation` field that each search keeps or leaves out where
  it reads its hits; its folded field and its start, end and line fields are lower-cased. `scripts/verify_editions_index.py`
  recomputes them on its own and fails a translation left out or marked as an edition.
- **API and MCP:** `sources` takes `editions_translations` and `translations`, and `all` (the
  default) reads the translations too; edition records
  add `relation` and `language`; `GET /api/browse?version=` reads a translation
  (`text_source` `fgp_translation` / `pgp_translation`); new code `translations_unavailable`.
- **The research skill and the AI tools guidance:** the skill takes the two choices, reads a
  translation with `browse.py --version`, and never counts a phrase found only in a translation
  as a phrase of the manuscript (tier T, after C); a translation is never quoted as the
  manuscript's words, and its translator is credited.
- **Deploy:** code first, then `scripts/deploy_editions_index.ps1`; the desktop rebuilds its
  index by itself.
