## [Unreleased] -- A catalogue record taken from a book names the book, FJMS sidecar 5.1.1 (web + desktop, branch `fix/fjms-source-names`)

A catalogue record that FIST took from a book used to say only "Books": on the plain record
page ("Record from: Books"), as a column of the catalogue dialogs on Browse and in the desktop
app, and in the "Catalog Records (N)" counts. FIST files such a record under its source 600
with the book's title id, and the sidecar export kept only the category.

- **The name** (`scripts/fjms_book_names.py`): the authors' surnames, the book's title, the
  volume when it is one, and the year, e.g. "Yeivin, The Hebrew Language Tradition as reflected
  in the Babylonian Vocalization, vol. 1 (1985)". Titles keep FIST's spelling; the Hebrew name
  uses the Hebrew title and year when FIST has them. A book with no running title is named by
  its English full title, else its short name. Cancelled author links are left out; an author
  FIST names in one language only is named on both sides.
- **A new export names the book** (`scripts/export_fist_enrichment.py`, in `catalog` and
  `catalog_free_desc`), and stops if FIST lacks the title or author tables.
- **An existing file is renamed** by `scripts/fix_fjms_source_names.py`, the last step of the
  sidecar build: on the current file, 7,962 catalogue rows and 6,255 free-description rows; 1
  row cites a book missing from FIST's title list and keeps "Books". It sets `meta.version` 5.1.1, so a
  desktop copy downloaded earlier no longer masks the installer's file.
- **Cambridge is named in the Hebrew names of Cambridge's sources**, by the same script:
  "קטלוג יחידת המחקר לגניזה, קיימברידג' (10/2015)" and "(2018)" (they lacked Cambridge), and
  "יחידת הגניזה – קיימברידג'" (it spelled it "קמברידג"), as the undated catalogue's name already
  reads. Only those exact pairs are rewritten: 166,157 catalogue rows and 17,913
  free-description rows on the current file.
- **Not changed:** the personal handlists. The ones FJMS names were already named; the group
  labelled "Personal handlist - preliminary" stays as it is, since FIST's ids behind it do not
  reliably name a scholar.
- **Deploy:** the 5.1.1 `fjms_enrichment.db` goes to the server and into the installer. The
  catalogue search file does not use these names and needs no rebuild; until it is rebuilt, its
  startup log says it was built from FJMS 5.1.0.
