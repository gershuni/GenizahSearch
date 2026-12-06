## [Unreleased] -- A manuscript's tab title stays in the page's language (web, branch `ccr-e2e2a3f3-vqrgns`)

- **The tab title on a Hebrew Browse page no longer turns English.** The served page named the
  manuscript in the page's language ("Or. 1324 — ספריית אוניברסיטת קיימברידג׳ | אתר הגניזה של
  דיקטה"), but once the manuscript loaded Browse replaced it with "Or. 1324 | Dicta Genizah Search"
  in both languages, so the English title also lost its library. Browse now writes the served
  head's own title (`web/site_head.py::record_title`, the library from `record_library`) in the
  page's language, after the first load and after every move to another manuscript or page.
  `tests/render_smoke/test_browse_head_escaping.py`.
