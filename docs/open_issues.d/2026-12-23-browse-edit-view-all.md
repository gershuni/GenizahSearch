## P3 desktop: In Browse, Edit over View All or on the Reading Desk files the whole text as one page's correction
Where: `genizah_app.py::GenizahGUI._browse_toggle_edit_mode`, `genizah_app.py::GenizahGUI._browse_save_correction`
Opened: 2026-12-23

Edit is offered for the manuscript (`_browse_offer_edit`), not for what the text pane holds. With
View All on, or on the Reading Desk, the pane holds every page, or several manuscripts' texts one
under the other; Edit opens that text, and Save or Submit sends all of it as a correction of the
page Browse was on (`page_number=self.current_browse_p`). Found from the code while giving Exit Edit
its page; not tried against the server.

Fix sketch: `_browse_offer_edit(False)` while View All or the desk holds the pane, and the page's own
offer again when it is left.
