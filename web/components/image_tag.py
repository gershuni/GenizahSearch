# -*- coding: utf-8 -*-
"""A tag on a manuscript's image: a gap's number (``gap_tool.py``) and what was measured (``image_scale.py``,
``line_measure.py``). It stands where it hides the least writing, is dragged elsewhere, and is closed with a cross;
what it says is in the row under the image too, with a button that brings it back.

Where it stands: ``web/static/js/image_tag.js``. Each tool brings the script and the look with its own.
"""
from __future__ import annotations

import hashlib
import logging
from html import escape
from pathlib import Path

logger = logging.getLogger(__name__)

_JS_PATH = Path(__file__).resolve().parents[1] / 'static' / 'js' / 'image_tag.js'

HIDE, SHOW = 'Hide the number on the image', 'Show the number on the image'

_STYLE = '''<style>
    .image-tag {
        position: absolute; box-sizing: border-box; display: flex; align-items: center; gap: 4px; max-width: calc(100% - 8px); width: max-content;
        padding: 2px 4px; padding-inline-start: 8px; border-radius: 4px; background: rgba(0, 0, 0, 0.78); color: #fff;
        font-size: 0.8125rem; line-height: 1.3; font-variant-numeric: tabular-nums; pointer-events: auto; cursor: move;
        touch-action: none; user-select: none; -webkit-user-select: none;
    }
    .image-tag[hidden] { display: none !important; }
    .image-tag > span { text-align: center; }
    .image-tag b { font-weight: inherit; white-space: nowrap; }
    .image-tag.is-apart b { display: block; }           /* its parts under one another, without the dots between them */
    .image-tag.is-apart i.is-dot { display: none; }
    .image-tag i.is-dot { font-style: normal; }
    .image-tag button {
        position: relative; flex: none; display: inline-flex; align-items: center; justify-content: center; width: 18px; height: 18px; min-height: 0;
        padding: 0; border: 0; border-radius: 3px; background: transparent; color: #fff; opacity: 0.8; cursor: pointer; touch-action: manipulation;
    }
    .image-tag.is-apart button { align-self: flex-start; }
    .image-tag button:hover { background: rgba(255, 255, 255, 0.25); opacity: 1; }
    .image-tag button:focus-visible { outline: 2px solid #fff; outline-offset: 2px; }
    .image-tag .material-icons { font-size: 14px; }
    @media (pointer: coarse) { .image-tag button::after { content: ''; position: absolute; inset: -11px; } }     /* room for a finger */
</style>
'''


def head_html() -> str:
    try:
        version = hashlib.sha256(_JS_PATH.read_bytes()).hexdigest()[:10]
    except OSError:
        logger.warning('image_tag: %s is missing', _JS_PATH)
        return ''
    return f'{_STYLE}<script src="/static/js/image_tag.js?v={version}" defer></script>\n'


def close_html(attribute: str, name: str) -> str:
    """The button that closes a tag, in a template of the tool's row. *attribute*: what the tool's script knows it by;
    *name*: ``HIDE`` in the page's language."""
    text = escape(name, quote=True)
    return (f'<template class="image-tag-hide"><button type="button" {attribute} title="{text}" aria-label="{text}">'
            '<i class="material-icons" aria-hidden="true">close</i></button></template>')
