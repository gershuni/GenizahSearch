# GenizahSearch Developer Guide

> Quick start guide for developers working on GenizahSearch
> Last updated: 2026-09-18

---

## Prerequisites

- **Python 3.11+**
- **Git**
- **~10GB disk space** (for indexes and transcription data)

---

## Quick Start

### 1. Clone the Repository

```bash
git clone https://github.com/gershuni/GenizahSearch.git
cd GenizahSearch
```

### 2. Create Virtual Environment

```bash
python -m venv venv

# Windows
venv\Scripts\activate

# Linux/Mac
source venv/bin/activate
```

### 3. Install Dependencies

```bash
pip install -r requirements.txt -c requirements-lock.txt
```

> **Note:** `requirements.txt` installs both apps (it includes `requirements-web.txt` and
> `requirements-desktop.txt`, which each include `requirements-base.txt`). For one app only:
> `pip install -r requirements-web.txt -c requirements-lock.txt` (what the server installs) or
> `pip install -r requirements-desktop.txt -c requirements-lock.txt` (a desktop build environment,
> plus `pyinstaller`). `requirements-lock.txt` holds the full transitive tree at the versions CI tested;
> `-c` applies it as constraints, so nothing lock-only (pytest, ruff) is installed.

### 4. Set Up Environment Variables

Create a `.env` file in the project root:

```bash
# Required for user features (lists, corrections, etc.)
SUPABASE_URL=https://your-project.supabase.co
SUPABASE_ANON_KEY=your-anon-key

# Required to run the web app at all (it refuses to start without it);
# any random 32+ character value works locally:
#   python -c "import secrets; print(secrets.token_urlsafe(32))"
GENIZAH_STORAGE_SECRET=

# Optional
GENIZAH_PORT=8081
GENIZAH_FJMS_DB_PATH=  # optional absolute fjms_enrichment.db path; from a git worktree point it at the main checkout's file, never a junction (docs/guides/ENV_VARS.md)
WEB_PUZZLE_ENABLED=true   # enables web puzzle page (set false to hide)
ATLAS_PREVIEW_ENABLED=false  # Visual Atlas Preview beta (/atlas); default OFF, ANDed with baked-asset readiness
CATALOG_TEXT_SEARCH_ENABLED=true  # the catalogue text search (Catalog mode, API/MCP search_mode='catalog'); default ON, only 0/false/no/off turn it off; ANDed with catalog_data/catalog_text.db present and checked (web/catalog_assets.py)
MANUSCRIPT_INDEXING_ENABLED=false  # search engines may index the plain manuscript pages; default OFF, ANDed with each source's credit on the page (web/manuscript_indexing.py); withdraw is the only way back from true
MANUSCRIPT_SITEMAP_CHUNKS=0  # 40,000-address sitemap files of the plain pages listed once a page can be indexed; each records file takes its manuscripts' Browse files out of sitemap.xml; default 0
GOOGLEBOT_DAILY_EXEMPT_ENABLED=false  # verified Googlebot (user agent + Google's published ranges) spends no daily budget on the plain record and whole-text pages, and no per-minute browse limiter on the whole-text page; the record page's minute limit stays (web/verified_googlebot.py); default OFF
PUZZLE_UPLOAD_SECRET=xxx  # HMAC secret for puzzle upload tokens (auto-generated if unset)
NLI_DISK_CACHE_TTL=2592000  # how long the NLI image-id store (nli_fl_ids.db) keeps an entry, seconds (default 30 days)
NLI_MAX_CONCURRENT_FETCHES=4  # concurrent NLI manifest fetch cap
NLI_SEMAPHORE_TIMEOUT=20  # seconds to wait for an NLI fetch slot
```

> **Note:** You can get Supabase credentials from the project admin, or set up your own Supabase project for development.

### 5. Download Transcription Data

Download `Transcriptions.txt` from [Zenodo](https://zenodo.org/records/17734473) and place it in the project root.

### 6. Build Search Index (First Time Only)

```bash
python build_index.py
```

This takes ~1 hour and creates the `Genizah_Index/` directory.

### 7. Run the Web Application

```bash
python -m web.main
```

Open http://localhost:8081 in your browser.

---

## Running Without Supabase

If you don't have Supabase credentials, the app will still work for:
- Search
- Browse
- Parallels

User features (lists, corrections, comments) will be disabled.

---

## Running the Desktop App

```bash
python genizah_app.py
```

---

## Project Structure

The authoritative description of where code and data live -- with a decision for every
top-level directory and root file, the dependency rules and the tests that enforce them -- is
[docs/architecture/OVERVIEW.md](../architecture/OVERVIEW.md); data artifacts are in
[docs/architecture/DATA_LIFECYCLE.md](../architecture/DATA_LIFECYCLE.md). The short form:

```
GenizahSearch/
├── web/            # NiceGUI web app; web/main.py is the entry point; FastAPI /api/* in web/api.py
├── desktop/        # PyQt6 modules; genizah_app.py at the root is the desktop entry point
├── shared/         # code both apps use (search, metadata, sidecar services, discovery, passage)
├── scripts/        # tooling and data pipelines (flat namespace package)
├── tests/          # flat suite + lane subdirectories; run via scripts/run_local_tests.py
├── docs/           # documentation by class (architecture/, decisions/, guides/, specs/, archive/)
├── genizah_core.py # permanent facade over shared/
├── build_index.py  # Tantivy index builder (main | lab)
└── libraries.csv, oxford_full_db.json, Help.html, ...   # root data assets Config resolves
```

Gitignored on every checkout, provisioned by hand: the transcription corpus
(`Transcriptions.txt`), the Tantivy indexes under `Genizah_Index/`, and the SQLite sidecars
(`pgp_data/pgp.db`, `fist_data/fjms_enrichment.db`, `nli_data/nli_crossref.db`,
`fgp_data/fgp_transcriptions.db`, `libraries_translations.db`, `catalog_data/catalog_text.db`,
`shelfmark_tree_data/shelfmark_tree.db`). See DATA_LIFECYCLE for each. The desktop installer
carries none of them: the desktop downloads them through the signed data list (decision 0013),
and `scripts/build_data_manifest.py` runs their gates (WAL checkpoint, the pgp check, the
catalogue and shelf tree verifiers, the FGP check) before it publishes one. A local build is
refused until two keys are pinned (`scripts/check_thin_bundle.py --source`);
`GENIZAH_DEV_THIN_BUILD=1` builds a test copy that is never released.

---

## Key Concepts

### Shelfmarks

Manuscript identifiers like `T-S 12.123`, `MS Heb c 57`.

### sys_id

Internal unique identifier for manuscripts (from the MiDRASH dataset).

### fl_id

Fragment/leaf identifier. Format: `{shelfmark}.{folio}{side}`
- Example: `T-S 12.123.1r` = T-S 12.123, folio 1, recto

### Page vs Folio

- **Page**: A single side (recto or verso)
- **Folio**: A physical sheet (has recto and verso)

---

## Development Workflow

### Making Changes

1. Create a feature branch: `git checkout -b feature/my-feature`
2. Make changes
3. Test locally
4. Commit with descriptive message
5. Push and create PR
6. CI runs automatically on push/PR (lint + docs + tests on Ubuntu and Windows)

### Code Style

- Use type hints
- Hebrew comments are acceptable
- Follow existing patterns in the codebase

### Testing

```bash
pytest tests/
```

---

## Common Tasks

### Add a New Page

1. Create `web/pages/my_page.py`:
   ```python
   from nicegui import ui

   def create_page():
       with ui.column().classes('w-full'):
           ui.label('My Page')
   ```

2. Register in `web/main.py`:
   ```python
   @ui.page('/my-page')
   def my_page():
       create_page()
   ```

### Add a New Component

Create `web/components/my_component.py`:
```python
from nicegui import ui

def my_component(text: str):
    with ui.card():
        ui.label(text)
```

### Change the Help

Both apps' Help is written once, in `shared/help/*.md`, a file for each topic, English and Hebrew one under
the other. The top of `shared/help_source.py` gives the format: a part for one app, a part that waits for a
switch, the lines of the options' "?". After a change run `python scripts/build_help.py`, which writes the desktop's
`Help.html` (never edit that file); the website reads the source itself. Name a button as its screen does, in
both languages. `tests/test_help_source.py` and `tests/test_help_names.py` check all of this. A tool's "?" leads to a
section by its name: `help_link('puzzle')` on the website, `open_help_center(anchor='puzzle')` in the program.

Help's pictures of the screen (`shared/help/pictures/`, one of each scene for each app and language) are taken from the
running programs by `scripts/build_help_pictures.py` and `scripts/build_help_pictures_desktop.py`, whose first lines say
how. Take one again when the screen it shows has changed. Show only photographs that may be reused: the Katz Center's.

### Change a Quasar Colour in a Theme

`color=primary`, `color=green` and the like come out as Quasar's classes (`bg-primary text-white`,
`text-green`). NiceGUI loads Quasar's `!important` rules in a cascade layer, `quasar_importants`,
and a layered `!important` beats an unlayered one whatever its selector. A rule in
`web/static/common.css` such as `[data-theme="dark"] .text-green { color: ... !important; }`
therefore does nothing, with no error. Two ways work:

- **The seven named colours** (`primary`, `secondary`, `accent`, `positive`, `negative`, `info`,
  `warning`) are read from variables: set `--q-primary` and the rest, with `!important` on the
  theme (Quasar writes its defaults into the body's inline style), or without it on one element
  to change that element and what is inside it.
- **A palette name** (`green`, `red-9`) is written into the class: change it inside
  `@layer overrides { ... }`, with `!important`. That layer comes before `quasar_importants`,
  and between layers the earlier `!important` wins.

A colour is used both as a ground under white text and as text on the theme's surfaces; choose
the two together. `tests/test_theme_control_contrast.py` computes both for the three themes,
and fails for a palette name a page uses that a theme has not been given and for a rule for one
of these classes written outside the layer.

A page's own coloured card (Browse's manuscript card, its dialogs' heads) uses the masthead
variables: `--bg-masthead` (a gradient), `--primary-ground` (the main colour as a solid ground
under white), `--text-on-masthead` and `--text-on-masthead-soft`; the frame around an image,
dark in every theme, uses `--image-frame` and its kin. Browse's `.browse-masthead` sets
`--q-primary` to the white on the card, so a flat button inside it is white with no style of its
own; a filled control inside it (a badge's `bg-primary`) then needs its own ground.
`tests/test_browse_colour_ratchet.py` keeps Browse's fixed colours from growing back.

### Query Supabase

```python
from web.supabase_client import get_client

client = get_client()

# Select
result = client.table('corrections').select('*').eq('status', 'pending').execute()

# Insert
result = client.table('comments').insert({'content': 'Hello', 'sys_id': '123'}).execute()

# Update
result = client.table('profiles').update({'full_name': 'New Name'}).eq('id', user_id).execute()
```

### Search the Index

```python
from genizah_core import SearchEngine

engine = SearchEngine()
results = engine.execute_search('שלום', mode='variants', gap=2)
# Only the first 100 rows, the rest counted (results[0]['result_total']), as the API asks:
first = engine.execute_search('שלום', mode='variants', gap=2, max_rows=100)
```

---

## Environment Variables Reference

See **[`ENV_VARS.md`](ENV_VARS.md)** — the single source of truth for every variable.

---

## Troubleshooting

### "Index not found"

Run `python build_index.py` to create the search index.

### "SUPABASE_ANON_KEY not set"

Create a `.env` file with Supabase credentials, or run without user features.

### "Port already in use"

Change the port: `GENIZAH_PORT=8082 python -m web.main`

### PyQt6 Issues (Desktop App)

```bash
pip install PyQt6 PyQt6-WebEngine
```

---

## Continuous Integration

The project uses GitHub Actions for CI. The workflow is defined in `.github/workflows/ci.yml`.

### Triggers

- **Push** to `master-main` branch
- **Pull requests** to any branch

### Jobs

| Job | Runner | What it does |
|-----|--------|-------------|
| `lint-and-docs` | `ubuntu-latest` | Installs `ruff==0.15.10`, runs `ruff check .`, runs `python scripts/check_docs.py` |
| `tests` | `ubuntu-latest` + `windows-latest` | Installs from `requirements-lock.txt`, runs `pytest tests/` |
| `web-requirements` | `ubuntu-latest` | Installs only `requirements-web.txt` (lock as constraints), as the server does; checks PyQt6 is absent, imports `web.main`, runs the web requirements and health tests |

Every job that installs the lock caches pip's downloads (`cache: pip`, keyed on the lock).

`.github/workflows/dependency-audit.yml` runs `pip-audit` on the pinned versions: for a PR that
changes a `requirements*.txt`, and every Monday in the public repository. GitHub's alerts are read by
`scripts/check_security_alerts.py` (from `scripts/init.ps1` and before a release); an alert is fixed,
or dismissed on GitHub with a reason.

The `tests` job depends on `lint-and-docs` -- tests only run if lint and docs checks pass first.

Both test runners use Python 3.11 (matching the pinned dependency set).

### Local Pre-Push Checks

Before pushing, run these locally to catch CI failures early:

```bash
ruff check .                          # Lint (same as CI)
PYTHONIOENCODING=utf-8 python scripts/check_docs.py  # Doc health
pytest tests/ -x -q                   # Tests (quick mode)
```

> **Windows note:** `scripts/check_docs.py` uses emoji in output. Set `PYTHONIOENCODING=utf-8` or pipe through `| Out-Null` if your terminal uses cp1255/cp1252.

---

## Dependency Management

### Adding a New Dependency

1. Add the package with `==` pin to the file of the app that imports it: `requirements-web.txt`,
   `requirements-desktop.txt`, or `requirements-base.txt` when both apps (`shared/`) do; a package
   only `scripts/` uses goes in `requirements.txt` itself. One file per package
   (`tests/test_requirements_pinned_like_lock.py`).
   ```
   new-package==1.2.3
   ```
2. Install it: `pip install -r requirements.txt`
3. Regenerate the lock file from the full set: `pip freeze > requirements-lock.txt`
4. Run tests: `pytest tests/test_web_requirements_complete.py tests/test_desktop_requirements_complete.py`,
   then the rest. A package in the wrong app's file fails one of those two.
5. Commit the requirements file and `requirements-lock.txt`

### Upgrading a Dependency

1. Edit the version where the package is listed (e.g., `requests==2.32.5` -> `requests==2.33.0` in `requirements-base.txt`)
2. Install: `pip install -r requirements.txt`
3. Regenerate lock: `pip freeze > requirements-lock.txt`
4. Run tests: `pytest tests/`
5. Verify CI passes, then commit both files

### The requirements files

| File | Purpose | Maintained by |
|------|---------|---------------|
| `requirements-base.txt` | What both apps import (the shared core) | Human |
| `requirements-web.txt` | The web app: `-r requirements-base.txt` plus NiceGUI, MCP, ...; what `deploy.sh` installs on the server | Human |
| `requirements-desktop.txt` | The desktop app: `-r requirements-base.txt` plus PyQt6, keyring; the installer's build environment | Human |
| `requirements.txt` | Both apps, plus packages only `scripts/` uses | Human |
| `requirements-lock.txt` | Full transitive tree (`pip freeze` output): the one place versions are pinned, used as `-c` | Machine (regenerate after any change) |

CI installs from `requirements-lock.txt` to ensure fully reproducible builds; its `web-requirements`
job installs the web file alone, as the server does.

### Dev Tools (pytest, ruff)

`pytest` and `ruff` are **CI-only dev tools** and are NOT listed in `requirements.txt` (which is for runtime dependencies only). They are installed separately in the CI workflow:

- `pip install ruff==0.15.10` (in the lint-and-docs job)
- `pip install pytest` (in the tests job)

For local development, install them manually: `pip install ruff pytest`

### Known Limitations

The lock file is generated from a single environment (`pip freeze` on the developer's machine). Platform-specific transitive dependencies (e.g., Windows-only packages) may differ between Ubuntu and Windows CI runners. In practice this has not caused issues because the 14 direct dependencies all have cross-platform wheels. If a CI runner fails to install from the lock file, regenerate it on that platform or remove the platform-specific line from the lock file.

---

## Linting

The project uses [ruff](https://docs.astral.sh/ruff/) for linting, configured in `ruff.toml` at the project root.

```bash
# Check for violations
ruff check .

# Auto-fix what can be fixed
ruff check --fix .
```

Current ruleset: syntax errors (`E9xx`) and import hygiene (`F401`, `F811`, `F821`). The ruleset will expand over time.

Configuration is in `ruff.toml` at the project root. Key settings:
- `line-length = 120` (not enforced yet, future-friendly default)
- `extend-exclude`: `.claude`, `extension`, `dist`, `build`
- `select`: `E9` (syntax errors), `F401` (unused imports), `F811` (redefined unused), `F821` (undefined name)

CI runs `ruff check .` on every push and PR. All violations must be fixed before merging.

---

## Useful Commands

```bash
# Run web app with hot reload
NICEGUI_RELOAD=true python -m web.main

# Build main index only
python build_index.py main

# Build lab index only
python build_index.py lab

# Run tests
pytest tests/ -v

# Check code style (ruff)
ruff check .
```

---

## Resources

- [NiceGUI Documentation](https://nicegui.io/documentation)
- [Supabase Python Client](https://supabase.com/docs/reference/python)
- [Tantivy Search](https://github.com/quickwit-oss/tantivy-py)
- [Project Documentation](../DOCUMENTATION_INDEX.md)
