## P3 desktop: Clear all in the refinement strip turns off "Only results with all terms" but keeps it hiding rows
Where: `genizah_app.py::_clear_refinement_chain`, `_apply_all_terms_filter_and_rerender`; `desktop/result_view.py::rules_from_window`
Opened: 2026-12-10

All-terms is a rule of the result view since v11.4.0 (GS-9): `_apply_all_terms_filter_and_rerender`
stores `_all_terms_applied = (last_results, common_uids)`, and `rules_from_window` applies those
uids while `last_results` is the same object. `_clear_refinement_chain` (the strip's "Clear all",
and removing the first chip through `_remove_refinement_step`) sets `_all_terms_filter = False`
and hides the strip, but it neither resets `_all_terms_applied` nor re-renders. The list is still
the same object, so the view and the status line keep hiding the rows outside the old all-terms
set, and the checkbox that would undo it is gone with the strip. Found reading the code
2026-12-10 (not reproduced in the running app: PyQt6 is not installed here). Fix sketch: in
`_clear_refinement_chain`, when `_all_terms_applied` holds uids for the current list and no search
is running, call `_apply_all_terms_filter_and_rerender()` (with the filter off it stores `None`).
The comment above the refine completion ("put the full list back") describes the old swap.
