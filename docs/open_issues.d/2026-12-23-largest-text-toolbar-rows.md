## P3 desktop: At a 225% Windows font and the Largest text size, two rows still need a wider window
Where: `genizah_app.py` (`_update_filter_chip_bar`), `desktop/browse_toolbar.py` (the row over Browse's text)
Opened: 2026-12-23

The Search and Browse toolbars now grow with the program's text size. At the far end, a 225%
Windows font with Largest selected, two rows that keep their controls on one line ask for more
width than the window gives. The first was measured in Segoe UI at 96 dpi (not in the running
program), the second in Qt:

- **Search's filter row with many filters**: the filters and the Focus Search count share one row
  that does not wrap, outside any horizontal scrolling. Eight text filters (Babylonian Talmud,
  Palestinian Talmud, Mishnah, Tosefta, Halakhic Midrash, Aggadic Midrash, Rabbinic Literature,
  Responsa) with the count's lookup failure message come to about 1,358 px in a 1,280 px window
  (about 1,111 px before the text sizes, when the count stayed at 11 px). One or two filters fit.
- **The row over Browse's text with the image shown**: its least width grew from 497 to 685 px, so
  Browse with the image needs 1,162 px (1,116 px in Hebrew), against 974 px before. It fits a
  1,280 px window, not a 1,024 px one.

Fix sketch: the filter row becomes a `FlowLayout` (the chips wrap) or keeps the count off the row
when it is tight; "Folio 3r" leaves the row over the text when it is tight (the page list shows
the same folio), which gains about 146 px. Each needs a case in
`tests/test_text_fits_its_room_qt.py` (eight filters with a failed count, Browse with the image at
1,024 px). Found by a code review of the toolbar text sizes, and left open once the review had
narrowed the defects to this far end.
