# -*- coding: utf-8 -*-
"""Asks a script of the website's for its numbers, to hold a Python module that does the same sums to them."""
from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path
from typing import Any, Sequence

import pytest

ROOT = Path(__file__).resolve().parents[1]


def answers(script: str, asked: Sequence[tuple[str, Sequence[Any]]]) -> list[Any]:
    """What the functions of ``web/static/js/<script>`` answer to ``(name, arguments)``, in order."""
    node = shutil.which("node")
    if not node:
        pytest.skip("node is not installed")
    done = subprocess.run([node, str(ROOT / "tests/js/call.js"), str(ROOT / "web/static/js" / script)],
                          input=json.dumps(list(asked)), capture_output=True, text=True, encoding="utf-8", timeout=60)
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)
