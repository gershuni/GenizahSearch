"""What one app's requirements file installs, and what that app's code imports.

Shared by tests/test_web_requirements_complete.py and tests/test_desktop_requirements_complete.py.

- ``install_set(file)``: the distributions ``pip install -r <file>`` puts in an environment: the
  file's requirements (``-r`` includes followed, ``-c`` and other options skipped), closed over each
  installed distribution's own requirements, markers evaluated for this platform, extras followed
  only where asked for. Reads installed metadata, so it runs where those distributions are
  installed: the web-only CI job for the web file, any full-lock environment for either.
- ``reachable_imports(roots)``: every third-party import of the given files and directories and of
  every first-party module they import, transitively. Every import site counts, function-local
  ones included (an unguarded lazy import of a missing package is a 500 at call time); a site
  inside ``try``/``except ImportError`` or under ``TYPE_CHECKING`` is marked optional.
"""
from __future__ import annotations

import ast
import os
import sys
from importlib import metadata

from packaging.markers import default_environment
from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

FIRST_PARTY_PACKAGES = frozenset({'shared', 'web', 'desktop', 'tests', 'scripts', 'integrations'})


def requirement_lines(name: str, _seen=None) -> list:
    """Requirements of a requirements file, ``-r`` includes followed (relative to the file)."""
    seen = set() if _seen is None else _seen
    path = os.path.normpath(os.path.join(ROOT, name))
    if path in seen:
        return []
    seen.add(path)
    out = []
    with open(path, encoding='utf-8') as fh:
        for raw in fh:
            line = raw.split('#', 1)[0].strip()
            if not line:
                continue
            if line.startswith(('-r ', '--requirement ')):
                include = line.split(None, 1)[1].strip()
                out += requirement_lines(os.path.relpath(
                    os.path.join(os.path.dirname(path), include), ROOT), seen)
                continue
            if line.startswith('-'):
                continue
            out.append(Requirement(line))
    return out


def _applies(req: Requirement, extras=()) -> bool:
    if req.marker is None:
        return True
    env = default_environment()
    return any(req.marker.evaluate({**env, 'extra': extra}) for extra in (tuple(extras) or ('',)))


def install_set(name: str) -> set:
    """Canonical names of the distributions installing ``name`` brings in."""
    found = set()
    queue = [(req, ()) for req in requirement_lines(name)]
    while queue:
        req, parent_extras = queue.pop()
        if not _applies(req, parent_extras):
            continue
        dist_name = canonicalize_name(req.name)
        key = (dist_name, tuple(sorted(req.extras)))
        if key in found:
            continue
        found.add(key)
        try:
            dist = metadata.distribution(req.name)
        except metadata.PackageNotFoundError:
            raise AssertionError(
                f'{req.name} (required through {name}) is not installed here, so what {name} '
                f'installs cannot be computed. Run this test in an environment built from it.')
        for spec in dist.requires or []:
            queue.append((Requirement(spec), tuple(req.extras)))
    return {dist for dist, _extras in found}


def _root_modules() -> set:
    return {f[:-3] for f in os.listdir(ROOT) if f.endswith('.py')}


def _module_file(module: str):
    base = os.path.join(ROOT, *module.split('.'))
    if os.path.isfile(base + '.py'):
        return base + '.py'
    init = os.path.join(base, '__init__.py')
    return init if os.path.isfile(init) else None


def _module_name(path: str) -> str:
    rel = os.path.relpath(path, ROOT)[:-3].replace(os.sep, '.').replace('/', '.')
    return rel[:-len('.__init__')] if rel.endswith('.__init__') else rel


def _optional(ancestors) -> bool:
    for node in ancestors:
        if isinstance(node, ast.Try):
            for handler in node.handlers:
                exc = handler.type
                if exc is None:
                    return True
                names = ([exc.id] if isinstance(exc, ast.Name) else
                         [e.id for e in getattr(exc, 'elts', []) if isinstance(e, ast.Name)])
                if {'ImportError', 'ModuleNotFoundError', 'Exception', 'BaseException'} & set(names):
                    return True
        if isinstance(node, ast.If) and 'TYPE_CHECKING' in ast.dump(node.test):
            return True
    return False


def reachable_imports(roots) -> tuple:
    """-> ({(top-level module, optional, importing module)}, {first-party modules scanned}).

    ``roots``: repository-relative directories (every .py under them) and files.
    """
    first_party = FIRST_PARTY_PACKAGES | _root_modules()
    pending = []
    for root in roots:
        path = os.path.join(ROOT, root)
        if os.path.isdir(path):
            for dirpath, _dirs, files in os.walk(path):
                pending += [_module_name(os.path.join(dirpath, f)) for f in files if f.endswith('.py')]
        else:
            pending.append(_module_name(path))
    scanned, found = set(), set()
    while pending:
        module = pending.pop()
        if module in scanned:
            continue
        path = _module_file(module)
        if path is None:
            continue
        scanned.add(module)
        with open(path, encoding='utf-8') as fh:
            tree = ast.parse(fh.read(), path)
        package = module if path.endswith('__init__.py') else module.rpartition('.')[0]

        def visit(node, ancestors):
            for child in ast.iter_child_nodes(node):
                names = []
                if isinstance(child, ast.Import):
                    names = [alias.name for alias in child.names]
                elif isinstance(child, ast.ImportFrom):
                    if child.level:
                        parts = package.split('.')
                        base = '.'.join(parts[:len(parts) - (child.level - 1)])
                        prefix = f'{base}.{child.module}' if child.module else base
                    else:
                        prefix = child.module or ''
                    names = [prefix] + [f'{prefix}.{alias.name}' for alias in child.names]
                for name in names:
                    top = name.split('.')[0]
                    if not top or top == '__future__' or top in sys.stdlib_module_names:
                        continue
                    if top in first_party:
                        if _module_file(name):
                            pending.append(name)
                    else:
                        found.add((top, _optional(ancestors), module))
                visit(child, ancestors + [child])

        visit(tree, [])
    return found, scanned


def missing_from(install: set, imports, optional_ok=frozenset()) -> dict:
    """{problem: importing modules} for imports that resolve to no distribution in ``install``.

    ``optional_ok``: import names that may be absent where every site importing them is optional.
    """
    providers = metadata.packages_distributions()
    problems = {}
    for top, optional, importer in sorted(imports):
        if optional and top in optional_ok:
            continue
        dists = {canonicalize_name(d) for d in providers.get(top, ())}
        if not dists:
            problems.setdefault(f'{top} (no installed distribution provides it)', set()).add(importer)
        elif not dists & install:
            problems.setdefault(f'{top} (from {"/".join(sorted(dists))}, not installed by it)',
                                set()).add(importer)
    return problems


def report(name: str, problems: dict) -> str:
    return (f'imported but not installed by {name}:\n'
            + '\n'.join(f'  {key}\n      imported by: {", ".join(sorted(v)[:5])}'
                        for key, v in sorted(problems.items())))
