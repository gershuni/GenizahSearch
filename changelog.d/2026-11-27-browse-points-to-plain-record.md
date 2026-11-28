## [Unreleased] -- Browse points to the manuscript's plain record (web, branch `claude/pr3a2-browse-link-976c8d`)

A manuscript's Browse page now names its plain record page (`/manuscript/<system number>`),
so a reader or an agent that starts from Browse finds the record without guessing an address.

- **One visible link, "Plain record"** (new `web/components/plain_record_link.py`): small, in
  the green card's top corner, out of the card's rows, so the title and the controls keep all
  their room. A phone's card has no free corner: there it is an entry of the card's ⋮ menu.
  Its words and its tooltip are English in the Hebrew interface too, as the record itself is:
  those it serves most are AI assistants. It is built with the card on every move to another manuscript, so it always names the one
  shown, and it is left out for a manuscript the whole catalogue does not have (one known only
  from the NLI cache), whose record page would answer "No such manuscript".
- **In the served page, for a fetcher that runs no scripts** (`web/browse_head.py`, from the
  catalogue in memory, nothing new read while the page is built): the Manuscript JSON-LD
  gains the title, the other call numbers and the plain page's address; a
  `<link rel="alternate">` names the plain page; and a `<noscript>` block gives the
  shelfmark, the title, the library and the link. The facts come only from a catalogue row
  that is there: while the catalogue loads, the block holds the link alone, and a manuscript
  the whole catalogue does not have gets no link to a record page that would answer "No such
  manuscript". An address that gives only a shelfmark links to the plain page's own lookup
  (`/manuscript?shelfmark=...`); it is not resolved while the page is built. A shelfmark that
  is a system number, which Browse opens as that manuscript, now gets that manuscript's tags
  and facts too.
- **The library's name in the JSON-LD is always English**, as the plain page gives it. It
  followed the language the desktop app last saved on the machine that runs the site, not
  the page.
- Every value written into the page is escaped; a browser that runs scripts sees only the
  new link.
