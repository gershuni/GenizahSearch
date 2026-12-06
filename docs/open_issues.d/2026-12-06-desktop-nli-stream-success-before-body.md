## P3 desktop: An NLI image whose transfer breaks after the headers never opens the NLI breaker
Where: `desktop/image_loader.py::ImageLoaderThread._download_bytes`
Opened: 2026-12-06

The desktop loader fetches with `stream=True`. For an NLI host it records the breaker's success
on the 200 status (`_nli_record_success(path='desktop_image_loader')`) before it reads the body
(`return resp.content`). When the transfer then stalls or breaks (a `ConnectionError` from the
read), the handler records one failure, after the counter was just reset: repeated broken NLI
transfers leave the count at 1 and never reach `NLI_CIRCUIT_THRESHOLD`, so every image waits out
its read timeout (30 s for a Rosetta stream). Library hosts no longer have this: their success is
counted only after the body is read (`shared/upstream_fetch.py::guarded_get(read_body=True)`).
Left as it is for NLI because NLI's accounting was kept unchanged on purpose. Fix sketch: read
`resp.content` before `_nli_record_success`, inside the same `try`, as `guarded_get` does.
