# -*- coding: utf-8 -*-
"""Where in Help a thing is told: the address of a section or a topic, and Help for the page one is on."""
from __future__ import annotations

from shared import help_source

HELP = '/help'
#: A tool's page, and what of Help tells of it (a section or a topic).
_PAGES = {
    '/search': 'search', '/parallels': 'parallels', '/browse': 'browse', '/joins-lab': 'joins-lab',
    '/puzzle': 'puzzle', '/catalog-browse': 'catalog-browse', '/computed-identifications': 'computed-identifications',
    '/atlas': 'visual-atlas', '/discoveries': 'community', '/lists': 'lists', '/corrections': 'community-mine',
    '/ai': 'api', '/start': 'start',
}


def topic_url(slug: str) -> str:
    return f'{HELP}/{slug}'


def help_url(name: str) -> str:
    """The address of the section or the topic *name*; Help itself when there is none."""
    slug = help_source.where('web').get(name)
    if slug is None:
        return HELP
    return topic_url(slug) if name == slug else f'{topic_url(slug)}#help-{name}'


def page_help(route: str) -> str:
    """Help for the page at *route* (``/search``)."""
    name = _PAGES.get('/' + (route or '').strip('/').split('/')[0].split('?')[0])
    return help_url(name) if name else HELP


def old_addresses_js() -> str:
    """Before the page is drawn: ``/help#help-<section>``, as links had it when Help was one page, goes to the
    section's own page."""
    import json
    named = json.dumps({name: slug for name, slug in help_source.where('web').items()})
    return f'''<script>(() => {{
    const name = location.hash.startsWith('#help-') ? location.hash.slice(6) : '';
    const topic = {named}[name] || (name.startsWith('confidence-') ? 'catalog' : '');
    if (topic) location.replace('{HELP}/' + topic + location.search + location.hash);
}})();</script>\n'''
