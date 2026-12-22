## P3 community: In a manuscript whose pages repeat a number and are not in the volume map, the pages' corrections cannot be told apart
Where: `genizah_app.py::GenizahGUI._browse_save_correction`, `desktop/result_dialog.py::ResultDialog._rd_save_correction`, `desktop/result_dialog.py::ResultDialog._rd_refresh_versions`
Opened: 2026-12-22

A correction is stored with the page's number (`page_number`) and, where the volume map knows it,
the volume (`ie_id`); both windows list the corrections whose `page_number` equals the page's.
Pages that share a number in a manuscript the volume map does not cover (no `ie_id` to separate
them) each show the other's corrections, and a correction of one can be chosen, or given as the
default, under the other. Found in review of the toggles and Exit Edit change; not measured on the
corpus.

Fix sketch: store the page's own identity with the correction (its `uid` or `fl_id`) and match on
it, falling back to the number for corrections saved before.

## P3 community: Submit after saving a draft sends the draft as saved, not the text typed since
Where: `genizah_app.py::GenizahGUI._browse_save_correction`, `desktop/result_dialog.py::ResultDialog._rd_save_correction`
Opened: 2026-12-22

Edit, Save (a draft), type more, then Submit: both windows call `submit_correction(draft_id,
notes)` whenever a draft id is held, which submits the draft's saved text; the newer text in the
editor is not sent, and edit mode then ends, so it is lost. Found in review of the toggles and Exit
Edit change, from the code (`if submit and draft_correction_id:`).

Fix sketch: when the editor's text differs from the saved draft, update the draft with it (or
create the correction from it) before submitting.
