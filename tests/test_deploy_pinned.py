"""deploy.sh deploys EXACTLY the commit it is given, installs before it checks out, and records the
running revision only once the restarted service answers healthy.

Behavioural: the real deploy.sh runs in a throwaway "server" clone against a bare "origin", with
stand-ins for sudo, systemctl, pip and curl (and, where a case needs it, git) on PATH. Real flock,
setsid, timeout and tail. Nothing here touches a real server.

The orders this pins:
- pip runs before the working tree changes, on the target commit's own requirements files, so a
  failed install leaves the old code under the old process (GS-37);
- the checkout and the restart run as one process of their own, so an interrupted deploy cannot
  stop between them, and a failed or stuck checkout is rolled back without a restart;
- .deployed_revision is written only after /healthz (web/health.py) answers ok, or, for a commit
  from before that route, after `systemctl is-active`.
"""
from __future__ import annotations

import os
import shutil
import signal
import subprocess
import time
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent

pytestmark = pytest.mark.skipif(
    os.name == "nt" or shutil.which("setsid") is None or shutil.which("bash") is None,
    reason="deploy.sh runs on the Linux server: it needs bash, setsid, process groups and signals")

REAL_GIT = shutil.which("git")
SIGINT_BIT = 1 << (signal.SIGINT - 1)

SHIMS = {
    "sudo": '#!/bin/sh\nexec "$@"\n',
    # restart: may fail or hang; reports the SIGINT disposition it was started with.
    "systemctl": r'''#!/bin/sh
echo "$@" >> "$SHIM_LOG"
case "$1" in
  restart)
    grep SigIgn /proc/self/status > "$WORK_LOGS/restart_sigign"
    if [ -n "$RESTART_HANGS" ]; then sleep 1000; fi
    if [ -n "$RESTART_FAILS" ]; then exit 1; fi
    touch "$WORK_LOGS/restarted"; exit 0 ;;
  is-active)
    if [ -e "$WORK_LOGS/inactive" ]; then echo inactive; exit 3; fi
    echo active; exit 0 ;;
  show) echo "$UNIT_ENV"; exit 0 ;;
  status) echo "Active: active (running)"; exit 0 ;;
esac
exit 0
''',
    # Logs the HEAD it ran at and the content of the requirements file it was given.
    "pip": r'''#!/bin/sh
{
  echo "HEAD=$(git rev-parse HEAD)"
  echo "ARGS=$*"
  while [ $# -gt 0 ]; do
    if [ "$1" = "-r" ]; then echo "REQS<<"; cat "$2"; echo ">>"; fi
    shift
  done
} >> "$WORK_LOGS/pip"
if [ -n "$PIP_FAILS" ]; then echo "ERROR: no matching distribution" >&2; exit 1; fi
exit 0
''',
    # Answers from HEALTH_SEQ (comma-separated codes, the last repeats); logs each URL.
    "curl": r'''#!/bin/sh
out=""; url=""
while [ $# -gt 0 ]; do
  case "$1" in
    -o) out="$2"; shift ;;
    -w|--max-time) shift ;;
    -*) ;;
    *) url="$1" ;;
  esac
  shift
done
echo "$url" >> "$WORK_LOGS/curl"
n=$(wc -l < "$WORK_LOGS/curl")
code=$(echo "${HEALTH_SEQ:-200}" | tr ',' '\n' | sed -n "${n}p")
[ -n "$code" ] || code=$(echo "${HEALTH_SEQ:-200}" | tr ',' '\n' | tail -n 1)
case "$code" in
  200) body='{"status":"ok"}' ;;
  000) printf 000; exit 7 ;;
  *) body='{"status":"starting","waiting":["engine"]}' ;;
esac
[ -n "$out" ] && printf '%s' "$body" > "$out"
printf '%s' "$code"
''',
}

# Stand-in git for the checkout cases: RESET_MODE decides what `git reset --hard <target>` does.
GIT_SHIM = r'''#!/bin/bash
real="__REAL_GIT__"
if [ "$1" = "reset" ] && [ "$3" = "$RESET_TARGET^{commit}" ]; then
  case "$RESET_MODE" in
    slow)  touch "$WORK_LOGS/reset_started"; sleep 2 ;;
    hang)  touch "$WORK_LOGS/reset_started"; sleep 1000 ;;
    fail_after_change)
      echo "changed by a reset that failed" >> a.txt
      echo "written by a reset that failed" > b.txt
      exit 1 ;;
    killed)
      "$real" "$@" > /dev/null 2>&1 &
      pid=$!
      while ! { [ -e .git/index.lock ] && [ -e many/f0500.txt ]; }; do
        kill -0 "$pid" 2>/dev/null || break
      done
      kill -KILL "$pid" 2>/dev/null
      wait "$pid" 2>/dev/null
      ls many 2>/dev/null | wc -l > "$WORK_LOGS/files_at_kill"
      [ -e .git/index.lock ] && touch "$WORK_LOGS/index_lock_left"
      exit 137 ;;
  esac
fi
exec "$real" "$@"
'''


def git(cwd, *args):
    env = {**os.environ, "GIT_AUTHOR_NAME": "T", "GIT_AUTHOR_EMAIL": "t@example.org",
           "GIT_COMMITTER_NAME": "T", "GIT_COMMITTER_EMAIL": "t@example.org"}
    return subprocess.run([REAL_GIT, *args], cwd=cwd, capture_output=True, text=True, check=True,
                          env=env).stdout.strip()


def commit(repo: Path, name: str, files=None, remove=()) -> str:
    files = {name: name + "\n", **(files or {})}
    for rel, text in files.items():
        (repo / rel).parent.mkdir(parents=True, exist_ok=True)
        (repo / rel).write_text(text, encoding="utf-8", newline="\n")
    git(repo, "add", *files)
    for rel in remove:
        git(repo, "rm", "-q", rel)
    git(repo, "commit", "-q", "-m", name)
    return git(repo, "rev-parse", "HEAD")


def app_files(tag: str) -> dict:
    """A commit's requirements files and its health route, as deploy.sh looks for them."""
    return {
        "requirements-base.txt": f"base-{tag}==1\n",
        "requirements-web.txt": f"-r requirements-base.txt\nweb-{tag}==1\n",
        "requirements.txt": f"-r requirements-web.txt\nall-{tag}==1\n",
        "requirements-lock.txt": f"lock-{tag}==1\n",
        "web/health.py": "# health\n",
        ".gitignore": "data_dir/\n",
    }


@pytest.fixture
def server(tmp_path):
    origin = tmp_path / "origin.git"
    subprocess.run([REAL_GIT, "init", "-q", "--bare", "-b", "master-main", str(origin)], check=True)
    seed = tmp_path / "seed"
    seed.mkdir()
    git(seed, "init", "-q", "-b", "master-main")
    a = commit(seed, "a.txt", app_files("a"))
    git(seed, "push", "-q", str(origin), "master-main")
    work = tmp_path / "server"
    subprocess.run([REAL_GIT, "clone", "-q", str(origin), str(work)], check=True)
    b = commit(seed, "b.txt", app_files("b"))
    # A commit from before the per-app requirements and /healthz (a rollback target).
    legacy = commit(seed, "legacy.txt", {"requirements.txt": "legacy-all==1\n",
                                         "requirements-lock.txt": "legacy-lock==1\n"},
                    remove=("requirements-web.txt", "requirements-base.txt", "web/health.py"))
    many = commit(seed, "many.txt", {**app_files("many"),
                                     **{f"many/f{i:04d}.txt": f"{i}\n" for i in range(3000)}})
    git(seed, "push", "-q", str(origin), "master-main")
    unpublished = commit(seed, "c.txt")  # exists nowhere the server can fetch
    shutil.copy2(REPO_ROOT / "deploy.sh", work / "deploy.sh")
    (work / "venv" / "bin").mkdir(parents=True)
    (work / "venv" / "bin" / "activate").write_text("", encoding="utf-8")
    (work / "data_dir").mkdir()
    (work / "data_dir" / "server.db").write_text("server data\n", encoding="utf-8")
    shims = tmp_path / "shims"
    shims.mkdir()
    for name, body in SHIMS.items():
        (shims / name).write_text(body, encoding="utf-8", newline="\n")
        (shims / name).chmod(0o755)
    logs = tmp_path / "logs"
    logs.mkdir()
    home = tmp_path / "home"
    home.mkdir()
    tmpdir = tmp_path / "tmp"
    tmpdir.mkdir()
    env = {**os.environ, "PATH": f"{shims}{os.pathsep}{os.environ['PATH']}",
           "SHIM_LOG": str(logs / "systemctl"), "WORK_LOGS": str(logs), "HOME": str(home),
           "TMPDIR": str(tmpdir), "GENIZAH_DEPLOY_HEALTH_INTERVAL": "0.1",
           "GENIZAH_DEPLOY_HEALTH_TIMEOUT": "20", "UNIT_ENV": ""}
    for var in ("GENIZAH_PORT", "RESET_MODE", "HEALTH_SEQ", "PIP_FAILS", "RESTART_FAILS",
                "RESTART_HANGS"):
        env.pop(var, None)
    return {"work": work, "a": a, "b": b, "legacy": legacy, "many": many,
            "unpublished": unpublished, "env": env, "logs": logs, "shims": shims, "home": home,
            "tmpdir": tmpdir}


def with_env(s, **values):
    return {**s, "env": {**s["env"], **values}}


def with_git_shim(s, target, mode):
    body = GIT_SHIM.replace("__REAL_GIT__", REAL_GIT)
    (s["shims"] / "git").write_text(body, encoding="utf-8", newline="\n")
    (s["shims"] / "git").chmod(0o755)
    return with_env(s, RESET_TARGET=target, RESET_MODE=mode)


def deploy(s, *args, timeout=60):
    p = subprocess.run(["bash", "deploy.sh", *args], cwd=s["work"], capture_output=True, text=True,
                       env=s["env"], timeout=timeout)
    return p.returncode, p.stdout + p.stderr


def head(s):
    return git(s["work"], "rev-parse", "HEAD")


def restarted(s):
    return (s["logs"] / "restarted").exists()


def record(s):
    path = s["work"] / ".deployed_revision"
    return path.read_text(encoding="utf-8").strip() if path.exists() else None


def log_text(s, name):
    path = s["logs"] / name
    return path.read_text(encoding="utf-8") if path.exists() else ""


def wait_for(predicate, seconds=20):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if predicate():
            return True
        time.sleep(0.05)
    return predicate()


def clean_status(s):
    """`git status` lists nothing but the stand-ins the fixture put beside the checkout."""
    lines = set(git(s["work"], "status", "--porcelain").splitlines())
    return lines <= {"?? deploy.sh", "?? venv/"}


def lock_free(s):
    p = subprocess.run(["flock", "-n", str(s["home"] / ".genizah-deploy.lock"), "true"])
    return p.returncode == 0


# --- The commit: exactly the given one, and only one on origin ----------------------------------

@pytest.mark.parametrize("args", [(), ("master-main",), ("master-main", "abc"),
                                  ("master-main", "A" * 40), ("master-main", "f" * 39 + "; reboot"),
                                  ("-x", "a" * 40), ("a:b", "a" * 40)])
def test_without_a_valid_id_nothing_changes(server, args):
    before = head(server)
    rc, out = deploy(server, *args)
    assert rc == 2, out
    assert head(server) == before and not restarted(server)


def test_an_unpublished_commit_is_refused(server):
    before = head(server)
    rc, out = deploy(server, "master-main", server["unpublished"])
    assert rc == 1, out
    assert head(server) == before and not restarted(server)


def test_the_given_commit_is_deployed_even_when_the_branch_moved_on(server):
    rc, out = deploy(server, "master-main", server["a"])  # origin/master-main is further on
    assert rc == 0, out
    assert head(server) == server["a"]
    assert record(server) == server["a"]
    assert restarted(server)


def test_the_branch_tip_deploys_when_it_is_the_given_commit(server):
    rc, out = deploy(server, "master-main", server["b"])
    assert rc == 0, out
    assert head(server) == server["b"]


def test_a_local_tag_named_like_the_remote_branch_is_not_trusted(server):
    work = server["work"]
    local = commit(work, "local.txt")  # the server has it, origin does not
    git(work, "reset", "-q", "--hard", "HEAD~1")
    git(work, "tag", "origin/master-main", local)
    before = head(server)
    rc, out = deploy(server, "master-main", local)
    assert rc == 1, out
    assert head(server) == before and not restarted(server)


def test_a_bad_setting_changes_nothing(server):
    before = head(server)
    for env in ({"GENIZAH_DEPLOY_HEALTH_TIMEOUT": "soon"}, {"GENIZAH_PORT": "80; reboot"}):
        rc, out = deploy(with_env(server, **env), "master-main", server["b"])
        assert rc == 2, out
    assert head(server) == before and not restarted(server)


# --- One deploy at a time -----------------------------------------------------------------------

def test_a_second_deploy_while_one_runs_changes_nothing(server):
    holder = subprocess.Popen(["flock", str(server["home"] / ".genizah-deploy.lock"), "sleep", "30"])
    try:
        assert wait_for(lambda: not lock_free(server))
        before = head(server)
        rc, out = deploy(server, "master-main", server["b"])
        assert rc == 3, out
        assert head(server) == before and not restarted(server)
    finally:
        holder.kill()
        holder.wait()


def test_a_second_deploy_waits_on_the_lock_the_running_section_holds(server):
    """The checkout-and-restart process keeps the lock after an interrupted parent has gone."""
    s = with_git_shim(server, server["b"], "slow")
    parent = subprocess.Popen(["bash", "deploy.sh", "master-main", server["b"]], cwd=s["work"],
                              env=s["env"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                              start_new_session=True)
    assert wait_for(lambda: (s["logs"] / "reset_started").exists())
    os.killpg(parent.pid, signal.SIGINT)
    assert parent.wait(timeout=10) == 130
    rc, out = deploy(server, "master-main", server["a"])
    assert rc == 3, out
    assert wait_for(lambda: restarted(s)) and wait_for(lambda: lock_free(s))
    assert head(server) == server["b"]


# --- Install before checkout (GS-37) ------------------------------------------------------------

def test_pip_runs_before_the_checkout_on_the_targets_own_web_requirements(server):
    before = head(server)
    rc, out = deploy(server, "master-main", server["b"])
    assert rc == 0, out
    pip = log_text(server, "pip")
    assert f"HEAD={before}" in pip  # the working tree had not moved yet
    assert "web-b==1" in pip and "web-a==1" not in pip  # the target's file, read with git show
    assert "-c " in pip and "requirements-lock.txt" in pip
    assert "all-b==1" not in pip  # not requirements.txt: the server does not install the desktop


def test_a_failed_install_leaves_the_tree_the_process_and_the_record_alone(server):
    assert deploy(server, "master-main", server["a"])[0] == 0
    (server["logs"] / "restarted").unlink()
    rc, out = deploy(with_env(server, PIP_FAILS="1"), "master-main", server["b"])
    assert rc == 1, out
    assert head(server) == server["a"]
    assert not restarted(server)
    assert record(server) == server["a"]  # still true: the old process still runs
    assert "no matching distribution" in out


def test_the_temporary_files_are_removed(server):
    assert deploy(server, "master-main", server["b"])[0] == 0
    assert deploy(with_env(server, PIP_FAILS="1"), "master-main", server["a"])[0] == 1
    assert list(server["tmpdir"].iterdir()) == []


# --- Rollback to a commit from before the split and /healthz ------------------------------------

def test_a_rollback_to_a_legacy_target_installs_requirements_txt_and_checks_is_active(server):
    assert deploy(server, "master-main", server["b"])[0] == 0
    curl_calls = log_text(server, "curl").count("\n")
    rc, out = deploy(server, "master-main", server["legacy"])
    assert rc == 0, out
    assert head(server) == server["legacy"]
    assert record(server) == server["legacy"]
    pip = log_text(server, "pip")
    assert "legacy-all==1" in pip and "legacy-lock" not in pip.split("REQS<<")[-1]
    assert log_text(server, "curl").count("\n") == curl_calls  # no health route to ask
    assert "is-active" in out


def test_a_legacy_target_whose_unit_is_not_active_gets_no_record(server):
    (server["logs"] / "inactive").touch()
    rc, out = deploy(server, "master-main", server["legacy"])
    assert rc == 4, out
    assert record(server) is None


# --- The checkout fails, is stuck, or is killed: the old commit comes back, no restart ----------

def test_a_reset_that_fails_after_changing_files_is_rolled_back(server):
    before = head(server)
    s = with_git_shim(server, server["b"], "fail_after_change")
    rc, out = deploy(s, "master-main", server["b"])
    assert rc == 1, out
    assert head(server) == before
    assert (server["work"] / "a.txt").read_text(encoding="utf-8") == "a.txt\n"
    assert not (server["work"] / "b.txt").exists()  # added by the target, written by the reset
    assert clean_status(server)
    assert not restarted(server) and record(server) is None


def test_a_reset_that_never_returns_is_stopped_and_rolled_back(server):
    before = head(server)
    s = with_env(with_git_shim(server, server["b"], "hang"), GENIZAH_DEPLOY_RESET_TIMEOUT="2")
    started = time.monotonic()
    rc, out = deploy(s, "master-main", server["b"])
    assert rc == 1, out
    assert time.monotonic() - started < 30
    assert head(server) == before and not restarted(server)


def test_a_killed_reset_leaves_no_target_files_and_keeps_ignored_data(server):
    before = head(server)
    s = with_git_shim(server, server["many"], "killed")
    rc, out = deploy(s, "master-main", server["many"])
    assert rc == 1, out
    # The kill came in the middle: the reset had written target files and left its lock.
    assert 0 < int(log_text(server, "files_at_kill")) < 3000
    assert (server["logs"] / "index_lock_left").exists()
    work = server["work"]
    assert head(server) == before
    assert not (work / "many").exists()
    assert not (work / ".git" / "index.lock").exists()
    assert (work / "data_dir" / "server.db").read_text(encoding="utf-8") == "server data\n"
    assert clean_status(server)
    assert not restarted(server)


# --- The restart ----------------------------------------------------------------------------------

def test_a_failed_restart_leaves_no_running_revision_record(server):
    assert deploy(server, "master-main", server["a"])[0] == 0
    assert record(server) == server["a"]
    rc, out = deploy(with_env(server, RESTART_FAILS="1"), "master-main", server["b"])
    assert rc == 1, out
    assert record(server) is None
    assert "unit state" in out


def test_a_restart_that_never_returns_is_stopped(server):
    s = with_env(server, RESTART_HANGS="1", GENIZAH_DEPLOY_RESTART_TIMEOUT="2")
    started = time.monotonic()
    rc, out = deploy(s, "master-main", server["b"])
    assert rc == 1, out
    assert time.monotonic() - started < 30
    assert record(server) is None


def test_the_restart_does_not_run_with_sigint_ignored(server):
    """bash starts a background job with SIGINT ignored when job control is off."""
    assert deploy(server, "master-main", server["b"])[0] == 0
    sigign = int(log_text(server, "restart_sigign").split()[1], 16)
    assert not sigign & SIGINT_BIT


# --- The health wait -----------------------------------------------------------------------------

def test_the_record_is_written_once_the_service_answers_ok(server):
    rc, out = deploy(with_env(server, HEALTH_SEQ="000,503,503,200"), "master-main", server["b"])
    assert rc == 0, out
    assert record(server) == server["b"]
    assert log_text(server, "curl").count("\n") == 4


def test_a_service_that_never_answers_ok_gets_no_record(server):
    s = with_env(server, HEALTH_SEQ="503", GENIZAH_DEPLOY_HEALTH_TIMEOUT="2")
    rc, out = deploy(s, "master-main", server["b"])
    assert rc == 4, out
    assert head(server) == server["b"] and restarted(server)
    assert record(server) is None
    assert "did not answer ok within 2s" in out


def test_a_unit_that_stops_while_waiting_ends_the_wait_at_once(server):
    (server["logs"] / "inactive").touch()
    s = with_env(server, HEALTH_SEQ="000", GENIZAH_DEPLOY_HEALTH_TIMEOUT="60")
    started = time.monotonic()
    rc, out = deploy(s, "master-main", server["b"])
    assert rc == 4, out
    assert time.monotonic() - started < 20
    assert record(server) is None


@pytest.mark.parametrize("env,port", [({"GENIZAH_PORT": "8123"}, "8123"),
                                      ({"UNIT_ENV": "FOO=1 GENIZAH_PORT=8124 BAR=2"}, "8124"),
                                      ({}, "8081")])
def test_the_port_comes_from_genizah_port_then_the_unit_then_8081(server, env, port):
    rc, out = deploy(with_env(server, **env), "master-main", server["b"])
    assert rc == 0, out
    assert log_text(server, "curl").splitlines()[0] == f"http://127.0.0.1:{port}/healthz"


def test_without_curl_a_health_target_changes_nothing(server, tmp_path):
    bare = tmp_path / "bin-without-curl"
    bare.mkdir()
    for directory in os.environ["PATH"].split(os.pathsep):
        if not os.path.isdir(directory):
            continue
        for name in os.listdir(directory):
            # lexists: a link made for an earlier PATH directory may point nowhere (a dangling link
            # in the runner's /bin), and exists() would call it absent (public CI, 2026-12-09)
            if name != "curl" and not os.path.lexists(bare / name):
                (bare / name).symlink_to(os.path.join(directory, name))
    (server["shims"] / "curl").unlink()
    before = head(server)
    rc, out = deploy(with_env(server, PATH=f"{server['shims']}{os.pathsep}{bare}"),
                     "master-main", server["b"])
    assert rc == 3, out
    assert head(server) == before and not restarted(server)


# --- Interruptions and output ---------------------------------------------------------------------

# Read when the file is imported, before `pytestmark` skips it: Windows has no SIGHUP, and naming
# it there stopped the whole collection (the public CI runs on Windows too).
@pytest.mark.parametrize("sig", [signal.SIGINT, getattr(signal, "SIGHUP", signal.SIGINT)])
def test_an_interrupted_deploy_still_restarts_and_records_nothing(server, sig):
    s = with_git_shim(server, server["b"], "slow")
    parent = subprocess.Popen(["bash", "deploy.sh", "master-main", server["b"]], cwd=s["work"],
                              env=s["env"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                              text=True, start_new_session=True)
    assert wait_for(lambda: (s["logs"] / "reset_started").exists())
    os.killpg(parent.pid, sig)  # the whole foreground group, as a terminal or ssh would
    out, _ = parent.communicate(timeout=15)
    assert parent.returncode == 130, out
    assert "continue in the background" in out
    assert wait_for(lambda: restarted(s)), "the section did not finish the restart"
    assert wait_for(lambda: lock_free(s))
    assert head(server) == server["b"]
    assert record(server) is None


@pytest.mark.parametrize("how", ["closed", "broken pipe"])
def test_the_deploy_completes_when_its_stdout_is_gone(server, how):
    if how == "closed":
        p = subprocess.run(["bash", "-c", f'exec bash deploy.sh master-main {server["b"]} >&- 2>&-'],
                           cwd=server["work"], env=server["env"], timeout=60)
        rc = p.returncode
    else:
        p = subprocess.Popen(["bash", "deploy.sh", "master-main", server["b"]], cwd=server["work"],
                             env=server["env"], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        p.stdout.close()
        p.stderr.close()
        rc = p.wait(timeout=60)
    assert rc == 0
    assert record(server) == server["b"]


def test_the_log_receives_the_sections_output_and_the_deploy_shows_it(server):
    rc, out = deploy(server, "master-main", server["b"])
    assert rc == 0, out
    log = (server["home"] / ".genizah-deploy.log").read_text(encoding="utf-8")
    assert f"checkout and restart of {server['b']}" in log
    assert "[3/5] Checking out the commit" in log and f"Restarted on {server['b']}" in log
    assert f"Restarted on {server['b']}" in out
    # A second deploy shows only its own section, not the log's earlier lines.
    rc, out = deploy(server, "master-main", server["a"])
    assert rc == 0, out
    assert f"Restarted on {server['a']}" in out and f"Restarted on {server['b']}" not in out


def test_the_section_refuses_to_run_without_the_deploy_lock(server):
    p = subprocess.run(["bash", "deploy.sh", "--section", server["b"], head(server)],
                       cwd=server["work"], env=server["env"], capture_output=True, text=True,
                       timeout=30)
    assert p.returncode == 3, p.stdout + p.stderr
    assert head(server) != server["b"] and not restarted(server)
