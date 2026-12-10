# -*- coding: utf-8 -*-
"""The decision to withhold the translations must survive a build on any machine.

The regenerated Hebrew PGP translations do not ship:
~28% of them are materially wrong. The website never had them, and the desktop was handled
by lifting ``pgp_translations`` out of ``pgp_data/pgp.db``, because ``GenizahSearchPro.spec``
bundles that file into every installer.

But ``pgp_data/*.db`` is gitignored. The removal is therefore local file state, not a
property of the repository -- so nothing stopped a build host that kept the old sidecar,
or anyone who ran ``scripts/restore_pgp_translations.py`` to measure against the old
corpus, from shipping it anyway. A decision that a routine build can silently reverse is
not enforced.

These tests pin the enforcement, and that the path ``pgp.db`` reaches users by actually runs it.
The installer no longer carries the file (decision 0013): it reaches desktop users only through the
signed data list, so the guard runs where that list is built (``scripts/build_data_manifest.py``),
and the web deploy runs it before an upload (that script and its tests are kept in the
private repository).
"""
from __future__ import annotations

import importlib.util
import os
import pathlib
import re
import shutil
import sqlite3
import subprocess

import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
SCRIPT_PATH = REPO_ROOT / "scripts" / "check_shipping_sidecar.py"


@pytest.fixture(scope="module")
def guard():
    """Import by path -- scripts/ is a flat namespace package with no __init__."""
    spec = importlib.util.spec_from_file_location("_check_shipping_sidecar", SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


FAKE_SHA = "0123456789abcdef0123456789abcdef01234567"


def _sidecar(path, with_translations=False, with_doc_relation=True, drop_table=None,
             revision=FAKE_SHA, dirty=False):
    conn = sqlite3.connect(str(path))
    try:
        doc_cols = "pgpid INTEGER PRIMARY KEY, description TEXT"
        if with_doc_relation:
            doc_cols += ", doc_relation TEXT"
        conn.execute("CREATE TABLE documents (%s)" % doc_cols)
        for table in ("document_sources", "document_footnotes", "document_fragments"):
            conn.execute("CREATE TABLE %s (id INTEGER PRIMARY KEY)" % table)
        conn.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        # What the deploy binds to: the revision that BUILT this file, stamped at build time.
        if revision is not None:
            conn.execute("INSERT INTO meta VALUES ('source_revision', ?)", (revision,))
        conn.execute("INSERT INTO meta VALUES ('source_dirty', ?)", ("1" if dirty else "0",))
        if with_translations:
            conn.execute(
                "CREATE TABLE pgp_translations (pgpid INTEGER PRIMARY KEY,"
                " description_he TEXT)"
            )
            conn.execute("INSERT INTO pgp_translations VALUES (1, 'x')")
        if drop_table:
            conn.execute("DROP TABLE %s" % drop_table)
        conn.commit()
    finally:
        conn.close()
    return str(path)


def test_a_clean_sidecar_ships(guard, tmp_path):
    assert guard.check_sidecar(_sidecar(tmp_path / "pgp.db")) == []


def test_the_source_revision_is_read_from_the_sidecar(guard, tmp_path):
    """The deploy used to call the CURRENT HEAD "the commit this
    sidecar was built from", but nothing read such a commit from the file. pgp_data/*.db is
    gitignored, so a database built at A survives a checkout of B and would be cleared against
    B's code. The revision now comes out of the database."""
    rev, problem = guard.read_source_revision(_sidecar(tmp_path / "ok.db"))
    assert problem is None and rev == FAKE_SHA

    rev, problem = guard.read_source_revision(_sidecar(tmp_path / "none.db", revision=None))
    assert rev is None and "no meta.source_revision" in problem
    assert "export_pgp_sidecar.py" in problem, "say how to fix it"

    rev, problem = guard.read_source_revision(_sidecar(tmp_path / "unknown.db",
                                                       revision="unknown"))
    assert rev is None and "no meta.source_revision" in problem

    rev, problem = guard.read_source_revision(_sidecar(tmp_path / "dirty.db", dirty=True))
    assert rev is None and "uncommitted changes" in problem, (
        "a sidecar built from a dirty tree came from code in no commit and cannot be bound"
    )

    rev, problem = guard.read_source_revision(str(tmp_path / "absent.db"))
    assert rev is None and "does not exist" in problem


def test_the_exporter_stamps_the_revision_it_was_built_from(tmp_path):
    """The other half: a sidecar the guard can bind is only produced if the exporter records
    the stamp. Runs the real create_meta() against a temp database."""
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "_exporter_meta", str(REPO_ROOT / "scripts" / "export_pgp_sidecar.py"))
    module = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(module)
    except Exception as exc:  # pragma: no cover - optional third-party deps
        pytest.skip("export_pgp_sidecar.py is not importable here: %s" % exc)

    conn = sqlite3.connect(str(tmp_path / "built.db"))
    try:
        module.create_meta(conn.cursor(), 1, 1, 1, 1, "https://example.supabase.co")
        meta = dict(conn.execute("SELECT key, value FROM meta"))
    finally:
        conn.close()

    assert "source_revision" in meta, "the sidecar must record the code that built it"
    assert "source_dirty" in meta and meta["source_dirty"] in ("0", "1")
    # In this checkout git answers, so the stamp must be a real sha rather than the
    # unknown-provenance fallback.
    assert len(meta["source_revision"]) == 40, meta["source_revision"]

    revision, dirty = module.source_revision()
    assert revision == meta["source_revision"] and isinstance(dirty, bool)

    # Fail CLOSED. If git cannot answer, the build has unknown provenance, which must be
    # recorded as unpinnable -- never as a clean build, which the deploy would then accept.
    def _no_git(*_args, **_kwargs):
        raise OSError(2, "No such file or directory", "git")

    real_run = module.subprocess.run
    module.subprocess.run = _no_git
    try:
        assert module.source_revision() == (None, True)
    finally:
        module.subprocess.run = real_run

    # ...and the same when git is present but answers non-zero (not a repository).
    class _Failed:
        returncode = 128
        stdout = ""

    module.subprocess.run = lambda *a, **k: _Failed()
    try:
        assert module.source_revision() == (None, True)
    finally:
        module.subprocess.run = real_run


def test_a_sidecar_carrying_the_withheld_translations_is_refused(guard, tmp_path):
    """The exact state produced by scripts/restore_pgp_translations.py."""
    problems = guard.check_sidecar(_sidecar(tmp_path / "pgp.db", with_translations=True))
    assert problems
    assert any("pgp_translations" in p for p in problems)


def test_the_override_is_explicit(guard, tmp_path):
    path = _sidecar(tmp_path / "pgp.db", with_translations=True)
    assert guard.check_sidecar(path, allow_withheld=True) == []


def test_a_pre_1_1_0_sidecar_is_refused(guard, tmp_path):
    """No documents.doc_relation means 891 translations would ship labelled as
    transcriptions -- the defect this guard exists to catch."""
    problems = guard.check_sidecar(_sidecar(tmp_path / "pgp.db", with_doc_relation=False))
    assert problems
    assert any("doc_relation" in p for p in problems)
    # ...but an emergency build must still be possible, knowingly.
    assert guard.check_sidecar(
        _sidecar(tmp_path / "other.db", with_doc_relation=False), allow_stale_schema=True
    ) == []


def test_a_missing_core_table_is_refused(guard, tmp_path):
    problems = guard.check_sidecar(
        _sidecar(tmp_path / "pgp.db", drop_table="document_fragments")
    )
    assert any("document_fragments" in p for p in problems)


def test_a_missing_sidecar_is_refused_and_no_stub_is_created(guard, tmp_path):
    """A bare sqlite3.connect() on a missing path creates a 0-byte file that later reads
    as 'no such table'."""
    missing = tmp_path / "nope.db"
    assert guard.check_sidecar(str(missing))
    assert not missing.exists()


def test_a_non_database_is_refused_rather_than_raising(guard, tmp_path):
    junk = tmp_path / "pgp.db"
    junk.write_bytes(b"this is not a database")
    assert guard.check_sidecar(str(junk))


def _publish(sidecars, out):
    """Build a data list from ``sidecars`` as the publisher does (scripts/build_data_manifest.py)."""
    from scripts import build_data_manifest
    return build_data_manifest.build(str(sidecars), str(out), versions={"pgp.db": "1.0.0"}, app="",
                                     level=3, log=lambda *a: None)


def _source(tmp_path, **kw):
    folder = tmp_path / "src" / "pgp_data"
    folder.mkdir(parents=True)
    _sidecar(folder / "pgp.db", **kw)
    return tmp_path / "src"


def test_the_published_pgp_db_goes_through_the_guard(tmp_path):
    """A guard the publishing path does not call is decoration: the data list is how the file
    reaches a desktop user now, so the list's build must refuse what the installer refused."""
    out = tmp_path / "out"
    with pytest.raises(ValueError, match="pgp_translations"):
        _publish(_source(tmp_path, with_translations=True), out)
    # Refused before anything was compressed or listed: nothing to publish by mistake.
    assert not list(out.glob("pgp-*")) and not list(out.glob("manifest-*"))


@pytest.mark.parametrize("kw, reason", [
    ({"with_doc_relation": False}, "doc_relation"),
    ({"drop_table": "document_fragments"}, "document_fragments"),
], ids=["pre-1.1.0", "missing-table"])
def test_every_refusal_of_the_guard_stops_the_publishing(tmp_path, kw, reason):
    with pytest.raises(ValueError, match=reason):
        _publish(_source(tmp_path, **kw), tmp_path / "out")


def test_a_clean_pgp_db_is_published(tmp_path):
    import json
    path = _publish(_source(tmp_path), tmp_path / "out")
    entry = json.loads(pathlib.Path(path).read_text(encoding="utf-8"))["artifacts"]["pgp.db"]
    assert entry["version"] == "1.0.0" and entry["parts"]


REFRESH_PS1 = REPO_ROOT / "scripts" / "refresh_pgp_data.ps1"


def _ps1_lines(path):
    return [ln.strip() for ln in path.read_text(encoding="utf-8").splitlines()]


def test_deploy_sh_records_the_running_revision_only_after_a_successful_restart():
    """A checkout is not a deployment. `git reset --hard` can land
    new code while the old process keeps serving, so the sidecar deploy must ask what is
    RUNNING. deploy.sh answers that question, and its answer is only honest if it is written
    after the restart and only when the service actually serves. The behaviour (a failed or stuck
    restart, an unhealthy service, an interrupted deploy: no record) is pinned by
    tests/test_deploy_pinned.py; this checks the shape that makes it so."""
    sh = (REPO_ROOT / "deploy.sh").read_text(encoding="utf-8", errors="replace")
    lines = [ln.strip() for ln in sh.splitlines()]

    clear = next(i for i, ln in enumerate(lines) if ln == "rm -f .deployed_revision")
    restart = next(i for i, ln in enumerate(lines) if "sudo systemctl restart" in ln)
    assert clear < restart, "the marker must be cleared before the restart, not left stale"
    writers = [ln for ln in lines if "> .deployed_revision" in ln]
    assert writers == ['printf \'%s\\n\' "$EXPECT" > .deployed_revision'], writers
    # The one writer runs only in the parent, after the health wait or, for a commit without
    # web/health.py, after `systemctl is-active`; both exit non-zero instead of returning.
    main = sh[sh.index("\nmain() {"):]
    assert main.index("wait_until_healthy") < main.index("record_running")
    assert main.index("is-active --quiet") < main.index("record_running")
    assert "exit 4" in sh[sh.index("wait_until_healthy() {"):sh.index("\nmain() {")]
    assert "record_running" not in sh[sh.index("section() {"):sh.index("record_running() {")]


def test_the_refresh_runner_runs_the_documented_steps_in_order_and_stops_on_failure():
    """The guide's block was eight unchained lines; step 5 ran after step 4 exited 1."""
    text = REFRESH_PS1.read_text(encoding="utf-8")
    lines = _ps1_lines(REFRESH_PS1)
    steps = [ln for ln in lines if ln.startswith("Step ")]
    numbers = [int(ln.split()[1]) for ln in steps]
    assert numbers == list(range(9)), numbers
    for expected, ln in zip((
        "fist_shelfmarks_export.py", "fetch_pgp_metadata.py", "pgp_transcriptions_export.py",
        "import_pgp_full.py", "import_pgp_full.py', '--execute", "update_doc_relation.py",
        "import_pgp_sections.py", "export_pgp_sidecar.py", "check_shipping_sidecar.py",
    ), steps):
        assert expected in ln, (expected, ln)

    body = text[text.index("function Step"):text.index("\n}\n") + 3]
    body_lines = [ln.strip() for ln in body.splitlines()]
    # Strict form: `-and $false` inside the condition kept a looser pin green.
    assert any(ln == "if ($LASTEXITCODE -ne 0) {" for ln in body_lines), body_lines
    # A STATEMENT that exits -- not the word "exit" inside the error message, which is
    # what a first version of this pin matched while `return` replaced the real exit.
    assert any(ln.startswith("exit ") for ln in body_lines), (
        "a failing step must END the run, not be printed and passed over"
    )
    # The write steps sit behind the -Execute gate, after the dry run.
    assert text.index("-not $Execute") < text.index("Step 4")
    assert not any("&&" in ln for ln in lines if not ln.startswith("#"))


def test_the_withholding_decision_is_recorded_where_it_is_enforced(guard):
    """Reversing the decision should be a one-line edit in an obvious place, with the
    reason attached -- not a silent change of behaviour somewhere else."""
    assert "pgp_translations" in guard.WITHHELD_TABLES
    assert "PGP_TRANSLATION_QUALITY.md" in guard.WITHHELD_TABLES["pgp_translations"]


def test_every_bundled_layout_is_checked_not_just_the_first(guard, tmp_path, monkeypatch):
    """CompileScriptGenizah.iss packages the whole dist tree recursively, so checking
    only the first candidate layout lets a clean `_internal` copy vouch for a stale
    `pgp_data/pgp.db` sitting beside it that still carries the withheld table."""
    clean = tmp_path / "internal.db"
    stale = tmp_path / "stale.db"
    _sidecar(clean)
    _sidecar(stale, with_translations=True)

    monkeypatch.setattr(guard, "BUNDLED_SIDECARS", (str(clean), str(stale)))
    code = guard.main(["--bundled"])
    assert code == 1, "the stale second layout must still fail the guard"


def test_bundled_passes_only_when_every_layout_is_clean(guard, tmp_path, monkeypatch):
    a, b = tmp_path / "a.db", tmp_path / "b.db"
    _sidecar(a)
    _sidecar(b)
    monkeypatch.setattr(guard, "BUNDLED_SIDECARS", (str(a), str(b)))
    assert guard.main(["--bundled"]) == 0


def test_sidecar_and_bundled_are_both_checked(guard, tmp_path, monkeypatch, capsys):
    """`--sidecar X --bundled` used to check only the bundled copies and silently drop X."""
    dirty = _sidecar(tmp_path / "source.db", with_translations=True)
    clean_bundled = _sidecar(tmp_path / "bundled.db")
    monkeypatch.setattr(guard, "BUNDLED_SIDECARS", (clean_bundled,))

    assert guard.main(["--sidecar", dirty, "--bundled"]) == 1
    err = capsys.readouterr().err
    assert "source.db" in err and "pgp_translations" in err


def test_a_view_or_a_leftover_staging_copy_of_the_withheld_table_is_caught(guard, tmp_path):
    """Name-based matching on `type='table'` let two things through: a VIEW called
    pgp_translations, which TranslationService reads exactly as it reads the table, and
    pgp_translations_restore_tmp, which restore_pgp_translations.py stages into and a
    Ctrl-C (a BaseException its `except Exception` does not see) leaves behind."""
    path = _sidecar(tmp_path / "view.db")
    conn = sqlite3.connect(path)
    conn.execute("CREATE VIEW pgp_translations AS SELECT pgpid, description AS description_he "
                 "FROM documents")
    conn.commit()
    conn.close()
    problems = guard.check_sidecar(path)
    assert any("'pgp_translations'" in p for p in problems), problems

    path = _sidecar(tmp_path / "tmp.db")
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE pgp_translations_restore_tmp (pgpid INTEGER)")
    conn.commit()
    conn.close()
    problems = guard.check_sidecar(path)
    assert any("pgp_translations_restore_tmp" in p for p in problems), problems


def test_the_withheld_table_is_caught_whatever_its_case(guard, tmp_path):
    """SQLite identifiers are case-insensitive: `CREATE TABLE PGP_TRANSLATIONS` is read by
    `SELECT ... FROM pgp_translations`. One once slipped through the guard."""
    path = _sidecar(tmp_path / "caps.db")
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE PGP_TRANSLATIONS (pgpid INTEGER PRIMARY KEY, description_he TEXT)")
    conn.execute("INSERT INTO PGP_TRANSLATIONS VALUES (1, 'x')")
    conn.commit()
    # ...and the lower-case query really does read it.
    assert conn.execute("SELECT COUNT(*) FROM pgp_translations").fetchone()[0] == 1
    conn.close()
    problems = guard.check_sidecar(path)
    assert any("PGP_TRANSLATIONS" in p for p in problems), problems


# ── the .ps1 files, run for real with stubbed remote commands ─────────────────
#
# Every text pin stayed green while (a) appending `; $LASTEXITCODE = 0`
# to the ssh line, (b) inserting `$LASTEXITCODE = 0` after `& python @Command` in the
# refresh runner, and (c) adding `if ($message -like "scp failed*") { return }` inside Fail.
# Each made the script report success after a failure. Text cannot pin behaviour; running
# the script can. `scp`, `ssh` and `python` are shadowed by .cmd stubs first on PATH that
# log their invocation and exit with a chosen code.


def _powershell():
    exe = shutil.which("powershell")
    if not exe or os.name != "nt":
        pytest.skip("Windows PowerShell not available")
    return exe


def _stubs(tmp_path, fail_on=None, dir_answer="absent", **exit_codes):
    """Each stub logs its invocation and exits with `exit_codes[name]`. With `fail_on=<the
    full argument string of one invocation>` that invocation exits 7 instead -- so a step
    in the MIDDLE of a sequence can be made to fail, not only the first.

    An invocation that asks `test -d` (the deploy asking the server whether it has an editions
    index) prints `dir_answer`: "absent" by default, a server without one, whose path is the
    upload, the swap and the restart.

    Deliberately no `find`/`type` tricks: on this machine Git's usr/bin precedes System32
    on PATH, so `find /c /v ""` is GNU find walking the C: drive."""
    stubs = tmp_path / "stubs"
    stubs.mkdir()
    for name, code in exit_codes.items():
        (stubs / (name + ".cmd")).write_text(
            "@echo off\r\n"
            "echo " + name + " %* >> \"%STUB_LOG%\"\r\n"
            # ssh's arguments carry double quotes; strip them before comparing, and prefix
            # with x so an empty argument list cannot break the substitution.
            "set \"ARGS=x%*\"\r\n"
            "set \"ARGS=%ARGS:\"=%\"\r\n"
            "set \"HIT=%ARGS:test -d=%\"\r\n"
            # No answer means no line at all: a bare `echo` would print cmd's echo state.
            "if not \"%HIT%\"==\"%ARGS%\" if defined STUB_DIR_ANSWER echo %STUB_DIR_ANSWER%\r\n"
            "if \"%ARGS%\"==\"x%STUB_FAIL_ON%\" exit /b 7\r\n"
            "exit /b " + str(code) + "\r\n",
            encoding="ascii",
        )
    log = tmp_path / "stub.log"
    env = dict(os.environ, PATH=str(stubs) + os.pathsep + os.environ.get("PATH", ""),
               STUB_LOG=str(log), STUB_FAIL_ON=fail_on or "<never>", STUB_DIR_ANSWER=dir_answer)
    if not dir_answer:
        env.pop("STUB_DIR_ANSWER")
    return env, log


def _run_ps1(script, args, env):
    proc = subprocess.run(
        [_powershell(), "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(script), *args],
        capture_output=True, text=True, cwd=str(REPO_ROOT), env=env, timeout=120,
    )
    return proc.returncode, proc.stdout, proc.stderr


def _log_lines(log):
    return [ln.split()[0] for ln in log.read_text(encoding="ascii", errors="replace").splitlines()
            if ln.strip()] if log.exists() else []


def _log_raw(log):
    """Full invocations, arguments included. `_log_lines` keeps only the command name, which
    cannot tell one ssh from another -- and the whole point of the pre-upload ssh is WHICH
    revision it asks the server about."""
    return [ln for ln in log.read_text(encoding="ascii", errors="replace").splitlines()
            if ln.strip()] if log.exists() else []


def test_refresh_really_stops_at_the_first_failing_step(tmp_path):
    """python is stubbed to fail; the runner must exit with ITS code and run nothing more."""
    env, log = _stubs(tmp_path, python=7)
    rc, _out, err = _run_ps1(REFRESH_PS1, [], env)
    assert rc == 7
    assert "REFRESH STOPPED at step 0" in err
    assert _log_lines(log) == ["python"], "step 1 must not run after step 0 failed"


def test_refresh_runs_every_dry_run_step_when_they_pass(tmp_path):
    env, log = _stubs(tmp_path, python=0)
    rc, out, _err = _run_ps1(REFRESH_PS1, [], env)
    assert rc == 0
    assert "Dry run complete" in out
    assert _log_lines(log) == ["python"] * 4, "steps 0-3, then stop before -Execute"


def test_no_script_resets_the_exit_code_it_is_about_to_check():
    """Belt to the braces above: an assignment to $LASTEXITCODE anywhere in the script
    is how a check gets blinded, and there is no legitimate reason to write one."""
    for script in (REFRESH_PS1,):
        code = [ln for ln in script.read_text(encoding="utf-8").splitlines()
                if not ln.strip().startswith("#")]
        assert not any(re.search(r"\$LASTEXITCODE\s*=[^=]", ln) for ln in code), script.name


WRITE_STEPS = [
    (4, "scripts/import_pgp_full.py --execute"),
    (5, "scripts/update_doc_relation.py --execute"),
    (6, "scripts/import_pgp_sections.py --execute"),
    (7, "scripts/export_pgp_sidecar.py"),
    (8, "scripts/check_shipping_sidecar.py --sidecar pgp_data/pgp.db"),
]


@pytest.mark.parametrize("step, command", WRITE_STEPS)
def test_refresh_really_stops_when_a_write_step_fails(tmp_path, step, command):
    """Only step 0 failing was once exercised, so
    `& python @Command; if ($Number -ge 4) { cmd /c exit 0 }` ran every write step after
    one failed, printed "Refresh complete" and exited 0 -- with every test green."""
    env, log = _stubs(tmp_path, fail_on=command, python=0)
    rc, out, err = _run_ps1(REFRESH_PS1, ["-Execute", "-StartAt", "4"], env)
    assert rc == 7
    assert "REFRESH STOPPED at step %d" % step in err
    assert "Refresh complete" not in out
    assert _log_lines(log) == ["python"] * (step - 3), "nothing after the failed step may run"


def test_refresh_runs_the_whole_write_route_when_every_step_passes(tmp_path):
    env, log = _stubs(tmp_path, python=0)
    rc, out, _err = _run_ps1(REFRESH_PS1, ["-Execute", "-StartAt", "4"], env)
    assert rc == 0
    assert "Refresh complete" in out
    assert _log_lines(log) == ["python"] * 5, "steps 4-8"


def test_refresh_execute_without_start_at_runs_all_nine_steps(tmp_path):
    env, log = _stubs(tmp_path, python=0)
    rc, out, _err = _run_ps1(REFRESH_PS1, ["-Execute"], env)
    assert rc == 0
    assert _log_lines(log) == ["python"] * 9
