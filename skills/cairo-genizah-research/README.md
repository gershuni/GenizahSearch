# Cairo Genizah Research

Research Cairo Genizah manuscripts with an AI assistant: search phrases, read
pages, and find letter-level parallels through the public GenizahSearch API.
No desktop search application or local corpus is required.

## Other ways in

Not every assistant can run scripts. Two ways need none:

- **Plain pages** (HTML, no scripts, readable by any fetcher):
  - `https://genizahsearch.com/manuscript?shelfmark=<shelfmark>` looks a shelfmark
    up exactly (a loosely written one is resolved too); one manuscript opens its
    record, several are listed.
  - `https://genizahsearch.com/manuscript/<sys_id>`: the manuscript's record,
    catalogue and bibliography with their sources, its numbers in the printed
    catalogues and an Oxford leaf's part in the Bodleian catalogue (where
    recorded), its pages and images.
  - `https://genizahsearch.com/manuscript/<sys_id>/page/<uid>`: the texts of one
    page (the scholarly editions and translations, then the automatic
    transcription), each with its credit; the record lists each page with its uid.
  - `https://genizahsearch.com/manuscript/<sys_id>/text`: the whole manuscript's
    text, the scholarly texts each once and whole, then the automatic
    transcription page by page; 50 entries at a time (a scholarly text or one
    page, a page with no automatic text included), continued with `?from=`.
    Each text shown on these two pages counts as one `/api/browse` request.
  - `https://genizahsearch.com/browse?sys_id=<sys_id>&page=<n>`: the same manuscript
    with its images, for a person in a browser (drawn by scripts; a fetcher that
    runs none gets a short summary and a link to the record).
  - `https://genizahsearch.com/llms.txt` lists these and the JSON addresses.
- **MCP server** at `https://genizahsearch.com/mcp` (Streamable HTTP, no sign-in):
  an MCP client (Claude as a connector, ChatGPT, Gemini) gets the same research
  as tools — search, parallels, page reading with citations, catalogue and
  bibliography — without this skill's scripts.

## Requirements

Python 3.10+, the `requests` package (`python -m pip install requests`), and an
assistant that can execute scripts and access `https://genizahsearch.com`.
The public API currently requires no key; your AI provider's usage limits apply.
Network availability depends on the runtime and organization.

## Claude web or Desktop

1. Obtain a ZIP containing the complete `cairo-genizah-research` folder, including
   SKILL.md, scripts, and references. Uploading SKILL.md alone is insufficient.
2. Enable **Code execution and file creation** in **Settings → Capabilities**.
3. Open **Customize → Skills → + → Create skill → Upload a skill**, upload the
   ZIP, and enable the skill.
4. Ask Claude to run the smoke test below. Installation alone does not establish
   that the runtime can contact `genizahsearch.com`.

Organization settings may control these options. See the current
[Claude instructions](https://support.claude.com/en/articles/12512180-use-skills-in-claude).
The upload route is documented by Claude; test this specific skill in your account.

## Claude Code

Copy the complete folder to `~/.claude/skills/cairo-genizah-research/` for personal
use, or `.claude/skills/cairo-genizah-research/` inside a project. On Windows `~`
means your user profile directory. Ask the assistant to read SKILL.md and run a test.

## Codex and other agents

Give the agent the [skill directory](https://github.com/gershuni/GenizahSearch/tree/master-main/skills/cairo-genizah-research)
and ask its skill installer to install that subdirectory. Alternatively, give it
the extracted folder and explicitly ask it to read SKILL.md and run its scripts.
The scripts do not depend on Claude-specific tools or environment variables.
See [Codex skill documentation](https://developers.openai.com/codex/skills/).

## Smoke test

From the installed skill directory:

```bash
python scripts/search.py --query "זכרינו לחיים" --search-mode exact --limit 1
python scripts/parallels.py --method passage --text-file passage.txt
```

Supply your own UTF-8 text in passage.txt. Success returns `results` and `warnings`;
a structured `error` means the search did not complete. Passage search never
silently falls back to word chunks. The legacy method is available explicitly
with `--method chunk` (also the script's backward-compatible default).

For several witnesses of one work, create a JSON array:

```json
[
  {"label": "Witness A", "text": "First witness text"},
  {"label": "Witness B", "text": "Second witness text"}
]
```

```bash
python scripts/parallels.py --method passage --witnesses-file witnesses.json --sort fused
```

## Sharing a ZIP

Run the bundled packager; it excludes caches and local throttle state:

```bash
python scripts/package_skill.py --output cairo-genizah-research.zip
```

Distribute the ZIP with these instructions. Creating it does not publish it online.

## Configuration and research limits

`GENIZAH_API_BASE` overrides the API URL, including `--base-url`.
`CAIRO_GENIZAH_STATE_DIR` can place throttle state in a writable directory if the
installed folder is read-only. Other options are documented in SKILL.md.

The site allows each address a daily number of requests (search, browse and
parallels together; manuscript details apart). When one runs out the scripts
return `daily_limit_reached`: stop and try again after the time it gives.

Automatic text can contain errors. Check significant readings against photographs.
Catalog descriptions do not prove authorship or publication. Truncation warnings
mean results are not exhaustive. See [API contract](references/api_contract.md)
and [public API docs](https://genizahsearch.com/api/docs).

## Catalog and bibliography

The skill also includes `scripts/details.py` for FJMS catalog/bibliography, cached
NLI catalog/bibliography, and PGP/FGP edition credits. Resolve a manuscript with
search first, then supply its returned ID:

```bash
python scripts/details.py --sys-id RETURNED_SYS_ID --section fjms_bibliography
```

Follow `next_offset` and `snapshot` for more records. No ChatGPT account is needed;
the newer `/api/chatgpt/manuscript-details` endpoint must be deployed. NLI coverage
is limited to the site's existing cache. See SKILL.md and references/api_contract.md
for source interpretation and missing-data handling. Rebuild the installation ZIP
to include this new script when distributing an updated skill.

## Editions, catalogue search and manuscript features

`scripts/search.py --sources editions` searches the scholarly editions (FGP, PGP)
where the site serves them, and `scripts/browse.py --version <edition.version>`
reads one. `--sources translations` (or `editions_translations`) searches the FGP
and PGP translations, and `all` reads them too: a translation is a modern
rendering, never the manuscript's own words. `--search-mode catalog` searches what the catalogues say about the
manuscripts (a hit is a catalogue description, not the manuscript's text).
`scripts/criteria.py` lists the manuscript features (script, region, lines,
material, period of copy, ...) that `--criteria-json` filters by. SKILL.md
explains each.
