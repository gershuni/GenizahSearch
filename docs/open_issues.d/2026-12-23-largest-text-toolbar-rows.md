## P3 desktop: At a 225% Windows font and the Largest text size, Search's filter row needs a wider window
Where: `genizah_app.py` (`_update_filter_chip_bar`)
Opened: 2026-12-23

The Search and Browse toolbars grow with the program's text size. At the far end, a 225% Windows
font with Largest selected, Search's filter row with many filters asks for more width than the
window gives (measured in Segoe UI at 96 dpi, not in the running program): the filters and the
Focus Search count share one row that does not wrap, outside any horizontal scrolling. Eight text
filters (Babylonian Talmud, Palestinian Talmud, Mishnah, Tosefta, Halakhic Midrash, Aggadic
Midrash, Rabbinic Literature, Responsa) with the count's lookup failure message come to about
1,358 px in a 1,280 px window (about 1,111 px before the text sizes, when the count stayed at
11 px). One or two filters fit.

Fix sketch: the filter row becomes a `FlowLayout` (the chips wrap) or keeps the count off the row
when it is tight, with a case in `tests/test_text_fits_its_room_qt.py` (eight filters with a failed
count). Found by a code review of the toolbar text sizes. (Browse's row over the text, found with
it, wraps now: `desktop/browse_bars.py`.)
