# -*- coding: utf-8 -*-
"""The publisher's data scripts run as documented: ``python scripts/<name>.py`` from the
repository root (and from any other folder), with no PYTHONPATH set."""
import os
import subprocess
import sys

import pytest

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCRIPTS = ('data_signing_keygen', 'sign_data_manifest', 'build_data_manifest', 'build_index_package',
           'publish_data_release', 'verify_data_release')


def run(script, cwd):
    env = {k: v for k, v in os.environ.items() if k != 'PYTHONPATH'}
    return subprocess.run([sys.executable, os.path.join(REPO, 'scripts', f'{script}.py'), '--help'],
                          cwd=cwd, env=env, capture_output=True, text=True, timeout=120)


@pytest.mark.parametrize('script', SCRIPTS)
def test_the_script_runs_from_the_repository_root(script):
    out = run(script, REPO)
    assert out.returncode == 0, out.stderr[-2000:]
    assert 'usage' in out.stdout.lower()


@pytest.mark.parametrize('script', SCRIPTS)
def test_the_script_runs_from_another_folder(script, tmp_path):
    out = run(script, str(tmp_path))
    assert out.returncode == 0, out.stderr[-2000:]
