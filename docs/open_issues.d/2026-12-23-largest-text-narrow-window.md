## P3 desktop: At a 225% Windows font and the Largest text size, four places still need a wider window
Where: `genizah_app.py` (My Lists' sidebar and action bar, Search's status row, the item preview's tags, Browse's volume selector), `desktop/widgets/flow_layout.py::ScrollPane`
Opened: 2026-12-23

The program's text sizes grow its controls with the text, and the rows that ran past the window
wrap or scroll. At the far end, a 225% Windows font with Largest selected (22.5 pt), four places
still ask for more width than a narrow window gives. Each was measured in Segoe UI at 96 dpi (not
in the running program):

- **My Lists with the shelf picker installed**, 800 px, English: Personal Lists (191 px), Add from
  the shelf (247 px), New List (60 px), the open preview's 250 px floor, the shelf icon and the
  margins come to more than 800 px. `ScrollPane` keeps its widest control plus a scrollbar's room.
  The test's My Lists never opens the shelf tree, which is what shows that button.
- **Search's status after an Advanced search**, 1,024 px, English: "Showing 133 of 133 results,
  in 113 shelfmarks (searching 42 expanded terms)" is 1,017 px on a label that does not wrap,
  beside List and Export, outside the scrolling pane. The narrow-window tests leave it at Ready.
- **One long tag in the item preview**, 1,024 px, English: each tag is a label that does not wrap,
  and a flow layout keeps its widest item whole. "[Manuscripts to check against the first printed
  edition]" is 772 px in bold. Tags have no length limit.
- **Browse's volume selector** stays 170 px, filled only for a record with volumes: "כרך 1 (253
  pages)" (RNL Ms. EVR II B 39, sys_id 990000571680205171) is 236 px before the arrow, so the
  closed selector cuts it. The fit test skips a hidden or empty selector.

Fix sketch: the status row and the tags wrap (or elide, with the whole text as a tooltip); the
volume selector follows the text size as the other lists do; My Lists' sidebar lets its action
buttons wrap rather than keeping the widest whole. Each needs its case in
`tests/test_text_fits_its_room_qt.py` (the shelf tree open, a finished Advanced search with counts,
a long tag, a record with volumes). Found by a code review of the text-size change, and left open
once the review had narrowed the defects to this far end.
