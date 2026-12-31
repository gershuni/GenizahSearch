# -*- coding: utf-8 -*-
"""A box in which Enter does something names its key for a phone's keyboard (``enterkeyhint``).

The site's boxes are in no <form>. Chrome on Android gives such a box, while another box follows it on the page, a
"Next" key: it goes to that box and sends no Enter. From the top box a search went to Browse's box and nothing was
searched. A box that names its key sends Enter.
"""
from __future__ import annotations

import ast
import re
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
BOXES = {'input', 'number', 'textarea'}
HINT = re.compile(r'enterkeyhint=(search|go|done|send|next)\b')
#: Rows of boxes for one search: "Next" goes from word to word, and a button searches.
SEVERAL = {('web/components/joins_builder.py', 'box'), ('web/pages/joins_fill.py', 'box'), ('web/pages/search.py', 'inp')}


def _files() -> list[str]:
    return subprocess.run(['git', 'ls-files', 'web/*.py'], cwd=ROOT, capture_output=True, text=True, check=True).stdout.split()


def _makes_a_box(node: ast.AST) -> bool:
    return any(isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr in BOXES
               and isinstance(n.func.value, ast.Name) and n.func.value.id == 'ui' for n in ast.walk(node))


def _chain(node: ast.AST) -> ast.AST:
    """What a chain of calls begins with: ``box`` of ``box.on(...).props(...)``."""
    while isinstance(node, (ast.Call, ast.Attribute)) and not (isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name)
                                                              and node.value.id in ('self', 'ui')):
        node = node.func if isinstance(node, ast.Call) else node.value
    return node


def boxes(source: str):
    """(name, line, whether its key is named) of each box of *source* in which Enter does something."""
    tree = ast.parse(source)
    parents = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
    made = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign) and _makes_a_box(node.value):
            made.update({ast.unparse(target): node for target in node.targets})
        elif isinstance(node, ast.withitem) and node.optional_vars is not None and _makes_a_box(node.context_expr):
            made[ast.unparse(node.optional_vars)] = node
    for node in ast.walk(tree):                             # for box in (one, another): box.on(...)
        if isinstance(node, ast.For) and any(ast.unparse(n) in made for n in ast.walk(node.iter)):
            made.setdefault(ast.unparse(node.target), node.target)
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == 'on' and node.args
                and isinstance(node.args[0], ast.Constant) and str(node.args[0].value).startswith('keydown.enter')):
            continue
        begins, statement = _chain(node), node
        while not isinstance(statement, ast.stmt):
            statement = parents[statement]
        name = ast.unparse(begins)
        if name not in made and not (name in {f'ui.{kind}' for kind in BOXES}):
            continue                                        # a row or a tile that Enter opens
        said = ast.unparse(statement) + (ast.unparse(made[name]) if name in made else '')
        if isinstance(statement, ast.Assign):
            name = ast.unparse(statement.targets[0])
        yield name, node.lineno, bool(HINT.search(said))


def test_every_box_where_enter_does_something_names_its_key():
    found = [(path, *box) for path in _files() for box in boxes((ROOT / path).read_text(encoding='utf-8'))]
    assert len(found) > 15                                  # the search reads the boxes, not nothing
    assert ('web/main.py', 'header_box') in {(path, name) for path, name, _line, _hint in found}
    unnamed = [f'{path}:{line} {name}' for path, name, line, hint in found if not hint and (path, name) not in SEVERAL]
    assert not unnamed, 'Give each .props("enterkeyhint=search") (or go, done): ' + ', '.join(unnamed)


@pytest.mark.parametrize('source, named', [
    ("b = ui.input()\nb.on('keydown.enter', f)", [False]), ("b = ui.input()\nb.on('keydown.enter', f).props('enterkeyhint=go')", [True]),
    ("b = ui.input().props('enterkeyhint=search')\nb.on('keydown.enter', f)", [True]), ("b = ui.input().on('keydown.enter', f)", [False]),
    ("with ui.input() as b:\n    pass\nb.on('keydown.enter', f)", [False]), ("row = ui.row()\nrow.on('keydown.enter', f)", []),
    ("a = ui.input()\nfor b in (a, c):\n    b.on('keydown.enter', f)", [False]), ("self.b = ui.number()\nself.b.on('keydown.enter', f)", [False])])
def test_the_reading_of_the_source(source, named):
    assert [hint for _name, _line, hint in boxes(source)] == named


def test_the_boxes_of_the_measuring_row_name_theirs():
    made = re.findall(r'<input type="text"[^>]*', (ROOT / 'web/components/image_scale.py').read_text(encoding='utf-8'))
    assert len(made) == 2 and all('enterkeyhint="done"' in one for one in made), made
