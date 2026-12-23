## P3 desktop: Two Lab rebuilds can run at once, and the first then fails with a file error
Where: `genizah_app.py::LabPanel.run_rebuild`, `shared/lab_engine.py::LabEngine.rebuild_lab_index`
Opened: 2026-12-23

The Search tab's and Parallels Search's Lab panels each have a "Rebuild Lab Index" button, on one
shared `LabEngine`, and each turns off only its own button while its rebuild runs. Started from
both, two rebuilds run on the same folder at once. Reproduced (2026-12-23, Windows, a scratch
test with two threads on one engine, the first held at its commit): the second rebuild finished
with 5 of 5 documents, and the first then failed with Tantivy's "Failed to open file for read:
FileDoesNotExist(...fieldnorm)", which its panel shows as an error; the Lab index left was whole
and opened, on `master-main` and with the build marker alike. Not reproduced, but possible with
the marker: a rebuild that finishes removes the marker another one, still running, has written,
so if that one then stops part way its half-built Lab index is opened. Fix sketch: one rebuild
at a time per engine -- a lock taken without waiting at the start of `rebuild_lab_index`, a
second rebuild raising an error the panel shows ("The Lab index is being rebuilt"), or both
buttons off while either runs.
