"""Configuration helpers for the cairo-genizah-research skill.

Base URL precedence: the GENIZAH_API_BASE environment variable, then the
--base-url flag, then the default. The variable points every script at another
server (a local development server, say) without changing each invocation.
"""
from __future__ import annotations
import os
import sys
from pathlib import Path

DEFAULT_BASE_URL = "https://genizahsearch.com"

# Sent as the User-Agent of every request the scripts make, so the server can count the
# skill's use apart from other scripts (the default would be python-requests). Raise the
# version when the scripts change what they send.
SKILL_VERSION = "1.0"
USER_AGENT = f"genizah-research-skill/{SKILL_VERSION}"


def request_headers() -> dict:
    """The headers every request carries: a new dict each call."""
    return {"User-Agent": USER_AGENT}


def utf8_output() -> None:
    """Write stdout and stderr as UTF-8 whatever the console's code page. On Windows a
    redirected stream takes the locale's code page (cp1255, cp1252), which cannot encode the
    transliterations (ḥ, ṭ) and Arabic that results carry: the script stopped with
    UnicodeEncodeError after the request had been made."""
    for stream in (sys.stdout, sys.stderr):
        try:
            # The stream's own error policy is kept (stderr's backslashreplace among them).
            stream.reconfigure(encoding="utf-8", errors=getattr(stream, "errors", None) or "strict")
        except (AttributeError, ValueError):
            pass


def resolve_base_url(cli_arg: str | None) -> str:
    """Return the effective base URL.

    Precedence order (highest first):
    1. GENIZAH_API_BASE environment variable
    2. cli_arg (from --base-url flag)
    3. DEFAULT_BASE_URL constant
    """
    env = os.environ.get("GENIZAH_API_BASE")
    if env:
        return env.rstrip("/")
    if cli_arg:
        return cli_arg.rstrip("/")
    return DEFAULT_BASE_URL


def _state_dir() -> Path:
    override = os.environ.get("CAIRO_GENIZAH_STATE_DIR")
    if override:
        return Path(override)
    # Skill-relative: state/ sibling of scripts/
    return Path(__file__).resolve().parent.parent / "state"


# Resolved at import time; tests that monkeypatch the env var must reload the module.
STATE_DIR = _state_dir()


def state_path(filename: str) -> Path:
    """Return the full path for a state file, creating the directory if needed.

    Re-resolves CAIRO_GENIZAH_STATE_DIR on every call so tests can monkeypatch
    the env var without reloading the module.
    """
    d = _state_dir()
    d.mkdir(parents=True, exist_ok=True)
    return d / filename


def get_rpm() -> int:
    """Effective requests-per-minute per bucket.

    Default 96 — leaves 24 rpm headroom under the server's 120 rpm ceiling.
    Override via GENIZAH_SKILL_REQ_PER_MIN env var.
    """
    return int(os.environ.get("GENIZAH_SKILL_REQ_PER_MIN", "96"))


def get_burst() -> int:
    """Maximum burst tokens for the token-bucket throttle.

    Default 5. Override via GENIZAH_SKILL_BURST env var.
    """
    return int(os.environ.get("GENIZAH_SKILL_BURST", "5"))
