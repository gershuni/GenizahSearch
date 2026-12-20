## [Unreleased] -- My Lists rebuilt: the lists, the open list and a preview side by side (web, branch `claude/lists-rebuild`)

### Changed

- **/lists is three panes** (`web/pages/lists.py`, `web/static/common.css` "Lists"): the lists in
  a column of their own (in their projects, the chosen one marked), the open list, and a preview
  of the manuscript chosen in it. The preview shows the page's image, the shelfmark, library and
  title, the note and tags, and the page's text, with Browse Full Manuscript, Open in Joins Lab
  and Add to Puzzle a click away, and steps to the previous or next row; the page is not left.
  - From 1440px the preview is the third column. Narrower, it opens over the page beside the
    list, and on a phone it is a sheet at the foot of the screen, each with a close button.
  - With no list open, every list is a tile (its colour, name, count and project), the recently
    viewed first; one click opens it. On a phone the lists column is that first state.
  - A list's rows are compact: the shelfmark with its page, the library and title on one line,
    the note and tags under them, and the row's buttons at its end. A list longer than eight
    rows has a filter (shelfmark, library, title, note or tags).
  - The open list's head: its colour, its name (click it to rename, as before), its count and
    project, Add from the shelf, Export, and a menu with Add to project... and Delete.
  - Create List also offers the visitor's projects, and its colours show which one is chosen;
    the new list opens.
- **Several rows at once.** Each row has a checkbox, and a bar over the rows chooses them all
  (the rows the filter shows), says how many are chosen, and acts on them: Export (only those
  rows: `/api/export/list/<id>/excel?items=`), Open in the Reading Desk (each manuscript once, as
  many as the desk holds), Add to the Puzzle (as the shelf picker hands them over), and Remove
  from the list, which asks first. While rows are chosen the bar stays in view.
- **Hebrew wording, site-wide** (both apps read `shared/genizah_translations.py`): buttons are
  nouns of action -- עריכה, עיון, הוספה לפאזל, פתיחה במעבדת הצירופים, יצירת רשימה (were ערוך, עיין,
  הוסף לפאזל, פתח במעבדת הצירופים, צור רשימה), with the emoji forms of Edit and Browse and the Hebrew
  Help's mentions of the Puzzle button. "Browse Full Manuscript" is now "Browse the shelfmark" /
  עיון במספר המדף, since not every shelfmark is a manuscript; the preview's hint names a shelfmark
  too, in the plural (בחרו מספר מדף ...). The longer labels follow: עיון בכתב יד, עיון בכתיב,
  עיון במסמך, עיון בקטע זה, עיון בתוצאות and the rest; עריכת רשימה, עריכת פריט, עריכת הגרסה שלך
  and the rest; הוספה לרשימה (Add to List) and הוספה לפאזל קטעים. An invitation keeps the verb in
  the plural (ערכו תעתיקים כדי לעזור לשפר את המאגר); verbs inside sentences are unchanged.
- **Icons and colours in the site's look.** The site's drawn tool icons for its tools (Joins
  Lab, the Puzzle, the shelf, My Lists in the title); the outlined Material face for every other
  icon. Every colour comes from the theme, so light, parchment and dark each have their own; a
  list's and a project's colour is the user's data and is drawn as it is. The title was dark
  green on the dark theme's card (2.05:1, found 2026-12-18).
- Unchanged: creating, renaming, deleting, moving and restoring lists and projects, the trash,
  export, add from the shelf, editing an item's note and tags, removing an item, and the reads
  and writes behind them.
- Tests: `tests/test_lists_colour_ratchet.py` (no fixed colour in the page or its column, none in
  its rules, every theme variable it reads defined; fails on the old page, 33 found);
  `tests/test_lists_page_preview.py` (the tiles open their list, a row opens its preview at its
  page, a later choice wins over an earlier one still reading, the preview steps on, Create List
  sends its colour and project; chosen rows export only themselves, go to the Puzzle together,
  and are removed only after the question; the export route takes only the rows named); the page
  and phone-layout tests follow the new layout.
