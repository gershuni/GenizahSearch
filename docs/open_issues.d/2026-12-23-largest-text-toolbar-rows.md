## P3 desktop: At a 225% Windows font and the Largest text size, Parallels Search's filter row needs a wider window
Where: `genizah_app.py` (`comp_filter_chip_bar`)
Opened: 2026-12-23

Parallels Search's row of filter chips grows with the program's text size and does not wrap: the
filters and the Focus Search count share one `QHBoxLayout`. Search's row had the same fault: eight
text filters (Babylonian Talmud, Palestinian Talmud, Mishnah, Tosefta, Halakhic Midrash, Aggadic
Midrash, Rabbinic Literature, Responsa) with the count's lookup failure message came to about
1,358 px in a 1,280 px window at a 225% Windows font with Largest selected (measured in Segoe UI at
96 dpi, not in the running program). One or two filters fit. Search's chips wrap now
(`desktop/search_bars.py`); Parallels Search's row was not measured apart.

Fix sketch: `comp_filter_chip_bar` becomes a `FlowWidget`, as `filter_chip_bar` is, with its case in
`tests/test_text_fits_its_room_qt.py`. Found by a code review of the toolbar text sizes.
