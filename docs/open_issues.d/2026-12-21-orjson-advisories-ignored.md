## P2 build-ci: orjson advisories ignored in the dependency audit; the website still runs the affected code
Where: `.github/workflows/dependency-audit.yml` (`--ignore-vuln`), `requirements-lock.txt` (`orjson==3.11.7`)
Opened: 2026-12-21

The dependency audit fails on PYSEC-2026-4403, PYSEC-2026-4405 and PYSEC-2026-4406 against
`orjson==3.11.7`. No release fixes them: OSV lists every version through 3.13.0 as affected
(published unpatched 2026-12-10), and 3.12.0 and later add PYSEC-2026-4404. They are
`--ignore-vuln`ed so the audit can catch anything new; the exposure stays.

orjson is not imported by our code. NiceGUI 3.18.0 requires `orjson>=3.11.5` (64-bit
CPython) and uses it for websocket traffic, including messages from the browser:
- PYSEC-2026-4403, `loads()` hash collision substitutes one object key for another: applies,
  since a visitor controls the JSON decoded. Impact depends on whether a key there is
  trusted for access control.
- PYSEC-2026-4406, `dumps()` heap overflow on nested arrays: possible, if a visitor can shape
  nested arrays that NiceGUI sends back. Not confirmed.
- PYSEC-2026-4405, use-after-free on a released `memoryview`: probably not reached; NiceGUI
  passes str/bytes. Not confirmed.

Fix: when orjson ships a fixed release, bump the pin in `requirements-lock.txt` and
`requirements.txt` (held together by `tests/test_requirements_pinned_like_lock.py`), confirm
pip-audit is clean, and remove the three `--ignore-vuln` lines. Meanwhile, a possible
mitigation: NiceGUI falls back to the standard `json` module when orjson cannot be imported
(`nicegui/json/__init__.py`), so keeping orjson off the server removes the exposure at some
JSON speed; a deploy change, not done.
