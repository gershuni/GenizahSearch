# -*- coding: utf-8 -*-
"""The development repository's labelled lanes stay the public CI's lanes.

`.github/workflows/dev-gui-tests.yml` and `dev-render-smoke.yml` copy the steps of
ci.yml's `gui-tests` and `render-smoke-tests`, so a PR labelled `gui-tests` or
`render-smoke` in the development repository runs what the public CI will run. A copy
drifts silently: these tests fail the moment the two differ, and pin the properties the
copies exist for (Linux only, never in the public repository, and ci.yml itself never
started by a label).
"""
from __future__ import annotations

import importlib.util
import os
import re
from types import SimpleNamespace

import pytest
import yaml

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WORKFLOWS = os.path.join(REPO, ".github", "workflows")

# (workflow file, its job, ci.yml's job it copies, the label that starts it)
LANES = [
    ("dev-gui-tests.yml", "gui-tests-labelled", "gui-tests", "gui-tests"),
    ("dev-render-smoke.yml", "render-smoke-labelled", "render-smoke-tests", "render-smoke"),
]
every_lane = pytest.mark.parametrize("name, job, public_job, label", LANES, ids=[lane[3] for lane in LANES])


def _load(name):
    with open(os.path.join(WORKFLOWS, name), encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def _on(workflow):
    # PyYAML reads the bare key `on` as the boolean True.
    return workflow.get("on", workflow.get(True))


_SHARE = re.compile(r" --shard \$\{\{ matrix\.shard \}\}/(\d+)$")


def _as_linux(job):
    """The public job's steps as its Linux matrix entry runs them, all its shares in one: `--shard`
    left out, every `${{ matrix.<key> }}` replaced by that entry's value, everything else kept."""
    matrix = job["strategy"]["matrix"]
    entry = (next(e for e in matrix["include"] if e["os"] == "ubuntu-latest") if "include" in matrix
             else {"os": "ubuntu-latest", "python-version": matrix["python-version"][0]})

    def resolve(value):
        if isinstance(value, dict):
            return {k: resolve(v) for k, v in value.items()}
        if isinstance(value, str):
            value = _SHARE.sub("", value)
            for key, val in entry.items():
                value = value.replace("${{ matrix.%s }}" % key, str(val))
        return value

    return [resolve(step) for step in job["steps"]]


@every_lane
def test_the_labelled_lane_runs_the_public_steps(name, job, public_job, label):
    """Whole steps, inputs (`with:`) included: a checkout depth or a setup-python cache
    added to one job and not the other fails here."""
    public = _load("ci.yml")["jobs"][public_job]
    dev = _load(name)["jobs"][job]
    assert dev["steps"] == _as_linux(public)
    assert dev.get("env") == public.get("env")
    if any(_SHARE.search(step.get("run", "")) for step in public["steps"]):
        assert dev["timeout-minutes"] > public["timeout-minutes"]       # every share in one job
    else:
        assert dev["timeout-minutes"] == public["timeout-minutes"]


def test_the_public_window_lane_runs_every_share_on_both_systems():
    job = _load("ci.yml")["jobs"]["gui-tests"]
    [of] = [found.group(1) for step in job["steps"] if (found := _SHARE.search(step.get("run", "")))]
    matrix = job["strategy"]["matrix"]
    assert matrix["shard"] == list(range(1, int(of) + 1))
    assert sorted(matrix["os"]) == ["ubuntu-latest", "windows-latest"] and set(matrix) == {"os", "python-version", "shard"}


def _gui_runner():
    path = os.path.join(REPO, "scripts", "run_gui_tests.py")
    spec = importlib.util.spec_from_file_location("run_gui_tests_under_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("n", [1, 2, 3, 5])
def test_the_shares_are_the_files_each_once(n):
    files = [f"tests/test_{i:03}.py" for i in range(226)]
    shares = [_gui_runner().share(files, k, n) for k in range(1, n + 1)]
    assert sorted(sum(shares, [])) == files
    assert max(map(len, shares)) - min(map(len, shares)) <= 1


def test_the_window_runner_runs_its_share_alone_and_never_none(monkeypatch, capsys):
    runner = _gui_runner()
    ran = []
    monkeypatch.setattr(runner, "gui_files", lambda: ["tests/a.py", "tests/b.py", "tests/c.py"])
    monkeypatch.setattr(runner.subprocess, "run", lambda args, **_kw: (ran.append(args[3]), SimpleNamespace(returncode=0))[1])
    monkeypatch.setenv("QT_QPA_PLATFORM", "offscreen")
    assert runner.main(["--shard", "2/2"]) == 0 and ran == ["tests/b.py"]
    ran.clear()
    assert runner.main([]) == 0 and ran == ["tests/a.py", "tests/b.py", "tests/c.py"]
    with pytest.raises(SystemExit, match="vacuous"):
        runner.main(["--shard", "4/4"])
    for wrong in ("0/3", "4/3", "x"):
        with pytest.raises(SystemExit):
            runner.main(["--shard", wrong])


@every_lane
def test_a_labelled_pr_never_gets_a_skipped_lane(name, job, public_job, label):
    """A skipped job still leaves a check under its name, and a skipped check counts as
    passing: on a labelled PR it could stand over a failed run on the same commit. So the
    job may skip only for the repository or a missing label, never for the kind of event."""
    cond = " ".join(_load(name)["jobs"][job]["if"].split())
    assert "github.event" not in cond.replace("github.event.pull_request.labels", "")


@every_lane
def test_the_labelled_lane_is_linux_only_and_never_public(name, job, public_job, label):
    dev = _load(name)["jobs"][job]
    assert dev["runs-on"] == "ubuntu-latest"
    cond = " ".join(dev["if"].split())
    assert "github.repository != 'gershuni/GenizahSearch'" in cond
    assert f"contains(github.event.pull_request.labels.*.name, '{label}')" in cond


@every_lane
def test_only_a_label_starts_the_lane(name, job, public_job, label):
    """Not a push: when every push to a labelled PR ran both lanes again, they used 1,344 of
    the free plan's 2,000 monthly minutes by mid-December 2026. A push now leaves the new
    commit with no check under the lane's name; the label, taken off and put back, tests it."""
    on = _on(_load(name))
    assert set(on) == {"pull_request"}
    assert on["pull_request"]["types"] == ["labeled"]


def test_the_lanes_have_names_of_their_own():
    """One name per check, and one concurrency group per workflow (its name is the group's):
    two lanes sharing either would hide or cancel each other."""
    loaded = [_load(name) for name, *_ in LANES]
    names = [w["jobs"][lane[1]]["name"] for w, lane in zip(loaded, LANES)]
    assert names == [f"{lane[3]} (labelled, ubuntu-latest)" for lane in LANES]
    assert len({w["name"] for w in loaded}) == len(LANES)
    assert all("github.workflow" in w["concurrency"]["group"] for w in loaded)


def test_the_render_smoke_lane_runs_its_folder():
    """The lane collects `tests/render_smoke` alone, and tests/conftest.py marks by the folder's
    name: a second folder of that name would be marked and run nowhere."""
    runs = [s.get("run") for s in _load("ci.yml")["jobs"]["render-smoke-tests"]["steps"]]
    assert runs[-1] == "pytest tests/render_smoke -m render_smoke"
    folders = [os.path.relpath(os.path.join(folder, d), REPO).replace(os.sep, "/")
               for folder, dirs, _files in os.walk(os.path.join(REPO, "tests"))
               for d in dirs if d == "render_smoke"]
    assert folders == ["tests/render_smoke"]


class _Item:
    """What tests/conftest.py's collection hook reads of a collected test."""

    def __init__(self, path, *markers):
        self.fspath = os.path.join(REPO, *path.split("/"))
        self.nodeid = path + "::test_x"
        self.keywords = {}
        self.markers = list(markers)

    def get_closest_marker(self, name):
        return next((m for m in self.markers if m == name), None)

    def add_marker(self, marker):
        self.markers.append(marker if isinstance(marker, str) else marker.name)


def test_a_render_smoke_test_outside_its_folder_stops_the_run(request):
    """A test marked render_smoke anywhere else would run nowhere (the other lanes deselect the
    marker), so collecting it is an error. The marker itself is read, however it was put there."""
    conftest = os.path.join(REPO, "tests", "conftest.py")
    [hook] = [p.pytest_collection_modifyitems for p in request.config.pluginmanager.get_plugins()
              if os.path.normcase(getattr(p, "__file__", None) or "") == os.path.normcase(conftest)]
    inside = _Item("tests/render_smoke/test_a.py")
    plain = _Item("tests/test_b.py")
    hook(request.config, [inside, plain])
    assert "render_smoke" in inside.markers and "render_smoke" not in plain.markers

    with pytest.raises(pytest.UsageError, match="tests/test_c.py::test_x"):
        hook(request.config, [inside, plain, _Item("tests/test_c.py", "render_smoke")])


def test_ci_yml_is_never_started_by_a_label():
    """A ci.yml run started by a label would leave its skipped jobs behind under real
    check names, and a skipped `tests` counts as passing."""
    types = (_on(_load("ci.yml")).get("pull_request") or {}).get("types")
    assert types is None or "labeled" not in types


def _setup_python(job):
    return next(s for s in job["steps"] if str(s.get("uses", "")).startswith("actions/setup-python@"))


def _installs_lock(job):
    return any("pip install" in str(s.get("run", "")) and "requirements-lock.txt" in str(s.get("run", ""))
               for s in job["steps"])


def _lock_jobs():
    for name in sorted(os.listdir(WORKFLOWS)):
        if name.endswith(".yml"):
            for job_name, job in _load(name)["jobs"].items():
                if "steps" in job and _installs_lock(job):
                    yield name, job_name, job


def test_every_job_that_installs_the_lock_caches_pip_downloads_keyed_on_it():
    """`cache: pip` keeps the downloaded wheels between runs; what is installed is unchanged."""
    jobs = list(_lock_jobs())
    assert len(jobs) >= 8, [j[:2] for j in jobs]
    for name, job_name, job in jobs:
        given = _setup_python(job).get("with") or {}
        assert given.get("cache") == "pip", (name, job_name)
        keys = str(given.get("cache-dependency-path", "")).split()
        assert "requirements-lock.txt" in keys, (name, job_name)
        for step in job["steps"]:
            for word in str(step.get("run", "")).split():
                if word.startswith("requirements") and word.endswith(".txt"):
                    assert word in keys, (name, job_name, word)


def test_the_web_requirements_job_builds_the_servers_environment_and_checks_it():
    """What deploy.sh installs on the server, and nothing else: the web app must import and its
    completeness test pass there, and the desktop stack must be absent."""
    workflow = _load("ci.yml")["jobs"]
    job = workflow["web-requirements"]
    assert job["if"] == workflow["tests"]["if"]
    runs = [str(s.get("run", "")) for s in job["steps"]]
    assert "pip install -r requirements-web.txt -c requirements-lock.txt" in runs
    assert not any("pip install -r requirements-lock.txt" in r for r in runs)
    assert any("find_spec('PyQt6') is not None" in r for r in runs)
    assert any("import web.main" in r for r in runs)
    assert any("tests/test_web_requirements_complete.py" in r and "tests/test_health_endpoint.py" in r
               for r in runs)
