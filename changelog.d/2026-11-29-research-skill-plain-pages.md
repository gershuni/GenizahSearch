## [Unreleased] -- The research skill names the whole manuscript's text page (web, branch `claude/skill-plain-pages`)

The plain pages now show every version of a text and the whole manuscript's text, and the
skill (`skills/cairo-genizah-research/`) says so:

- `SKILL.md` and `README.md` name `/manuscript/<sys_id>/text`: the scholarly texts each once
  and whole, then the automatic transcription page by page, 50 entries (a scholarly text or
  one page) at a time, continued with `?from=`; a 503 with `Retry-After` when a source could
  not be read.
- A page's page shows the texts the version chooser offers, each with its credit, and names
  a project whose texts could not be read. Each text on these two pages costs one
  `/api/browse` request and is cut at 10,000 characters. An agent is told to report the
  count or range of texts a page did not show as not read (the pages do not say which they
  were), and to carry the page's statement of what a text is into its report (a join's
  text, a whole document's, a part of a longer text), never presenting a join's text as one
  fragment's.
- The record page's printed-catalogue numbers and an Oxford leaf's part in the Bodleian
  catalogue are named, as shown only where recorded.
- Shelfmark search matches the parts typed, in order, the last one as a beginning
  (`T-S NS J22` also returns `T-S NS J220` to `T-S NS J229`; `T-S 12` also returns
  `T-S AS 100.12`): the skill and the MCP server's instructions (with the Claude plugin's
  and Gemini extension's copies) say so and say to pick the exact shelfmark.

The drift guard checks the two numbers against `TEXTS_PER_REQUEST` and `page_text_cap()`,
and the shelfmark examples against Shelfmark search on the tracked `libraries.csv`.
