# -*- coding: utf-8 -*-
"""The information pages in a real browser, read by both kinds of reader (web/site_head.py).

- **A client that runs no scripts** (link previews, most AI fetchers, some crawlers) reads the
  response as it comes: the ``<noscript>`` plain block gives it one ``<h1>`` and plain links to the
  main pages.
- **A crawler that renders the page** runs the scripts, and in that DOM a ``<noscript>`` block is
  inert: what counts is what the page itself draws. Each information page draws exactly one
  ``<h1>``, worded as the block's, and the side menu and footer are real ``<a href>`` links to the
  same pages. So the block says nothing a visitor does not see.

Starts the web app on a free port and drives Chromium through node's Playwright; skipped without
them. Slow (the app's start): ``pytest -m slow tests/test_info_pages_in_a_browser.py``.
"""
from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import pytest

pytestmark = pytest.mark.slow

REPO = Path(__file__).resolve().parents[1]
PAGES = ('/', '/start', '/about', '/help')
MAIN = {'/', '/start', '/search', '/browse', '/catalog-browse', '/discoveries', '/about', '/help', '/privacy'}

_SCRIPT = r"""
const { chromium } = require('playwright');
(async () => {
  const base = process.argv[2];
  const paths = JSON.parse(process.argv[3]);
  const browser = await chromium.launch();
  const out = {};
  for (const lang of ['en', 'he']) {
    for (const js of [true, false]) {
      const ctx = await browser.newContext({
        javaScriptEnabled: js,
        extraHTTPHeaders: { 'Accept-Language': lang === 'he' ? 'he-IL,he;q=0.9' : 'en-US,en;q=0.9' } });
      for (const path of paths) {
        const page = await ctx.newPage();
        await page.goto(base + path, { waitUntil: 'load' });
        if (js) { await page.waitForSelector('h1', { timeout: 30000 }); await page.waitForTimeout(1000); }
        out[`${lang}|${js ? 'js' : 'nojs'}|${path}`] = await page.evaluate(() => ({
          lang: document.documentElement.lang,
          h1: Array.from(document.querySelectorAll('h1')).map(e => e.textContent.trim()),
          hrefs: Array.from(document.querySelectorAll('a[href]')).map(a => a.getAttribute('href')),
        }));
        await page.close();
      }
      await ctx.close();
    }
  }
  await browser.close();
  console.log(JSON.stringify(out));
})();
"""


def _node_with_playwright():
    node = shutil.which('node')
    if node is None:
        return None
    check = subprocess.run([node, '-e', "require('playwright')"], capture_output=True, timeout=60)
    return node if check.returncode == 0 else None


def _free_port():
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]


@pytest.fixture(scope='module')
def site(tmp_path_factory):
    port = _free_port()
    # Not pytest's own variables: NiceGUI would take the app for one of its screen tests
    env = {name: value for name, value in os.environ.items() if not name.startswith(('PYTEST', 'NICEGUI_SCREEN'))}
    env.update(GENIZAH_PORT=str(port), GENIZAH_STORAGE_SECRET='b' * 40, NICEGUI_RELOAD='false',
               NICEGUI_SHOW='false', QT_QPA_PLATFORM='offscreen')
    log = tmp_path_factory.mktemp('site') / 'server.log'
    with open(log, 'wb') as out:
        server = subprocess.Popen([sys.executable, '-m', 'web.main'], cwd=REPO, env=env, stdout=out,
                                  stderr=subprocess.STDOUT)
    base = f'http://127.0.0.1:{port}'
    try:
        deadline = time.monotonic() + 180
        while True:
            try:
                with urllib.request.urlopen(base + '/robots.txt', timeout=5) as answer:
                    if answer.status == 200:
                        break
            except OSError:
                pass
            if server.poll() is not None or time.monotonic() > deadline:
                pytest.fail('the web app did not start:\n' + log.read_text(errors='replace')[-3000:])
            time.sleep(1)
        yield base
    finally:
        server.terminate()
        try:
            server.wait(timeout=30)
        except subprocess.TimeoutExpired:
            server.kill()


def test_both_readers_get_one_heading_and_the_main_links(site, tmp_path):
    node = _node_with_playwright()
    if node is None:
        pytest.skip('node with playwright is not installed')
    from web.site_head import info_heading
    script = tmp_path / 'dom.js'
    script.write_text(_SCRIPT, encoding='utf-8')
    run = subprocess.run([node, str(script), site, json.dumps(PAGES)], capture_output=True, text=True,
                         timeout=600)
    assert run.returncode == 0, run.stderr
    seen = json.loads(run.stdout)
    for lang in ('en', 'he'):
        for path in PAGES:
            rendered, plain = seen[f'{lang}|js|{path}'], seen[f'{lang}|nojs|{path}']
            heading = info_heading(path, lang)
            # Rendered: the page's own heading, once, and every main page as a real link
            assert rendered['h1'] == [heading], (lang, path, rendered['h1'])
            assert MAIN <= set(rendered['hrefs']), (lang, path, MAIN - set(rendered['hrefs']))
            # No scripts: the plain block's heading (the same words) and the other main pages
            assert plain['h1'] == [heading], (lang, path, plain['h1'])
            assert MAIN - {path} <= set(plain['hrefs']), (lang, path)
            assert rendered['lang'] == plain['lang'] == lang


def test_the_download_page_is_titled_in_the_readers_language(site):
    from web.site_head import titled, tr_in
    titles = {}
    for lang in ('en', 'he'):
        asked = urllib.request.Request(site + '/download', headers={'Accept-Language': lang})
        with urllib.request.urlopen(asked, timeout=60) as answer:
            head = answer.read().decode('utf-8').split('</head>')[0]
        titles[lang] = titled(lang, tr_in(lang, 'Download Desktop App'))
        assert f'<title>{titles[lang]}</title>' in head, lang
        assert f'<meta property="og:title" content="{titles[lang]}">' in head, lang
        assert tr_in(lang, 'The desktop app for Windows: the same Genizah, searched on your own computer.') in head, lang
    assert titles['he'] != titles['en']
