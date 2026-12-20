"""No image on /about is a multi-megabyte original (web/pages/about.py).

The page showed the Schechter photo as Wikimedia's 3.6 MB, 5665x5000 original in a figure at most
728 CSS px wide. It now serves copies resized from it under web/static/about/, and the browser picks
one with srcset. These tests render both language versions with a stand-in for NiceGUI's ``ui``,
collect every <img> the page writes, and check each one: a /static file must exist, be small, carry
its own content hash and the width its srcset descriptor claims; a remote image must be one whose
size was measured and recorded here. Since 2026-12 there is none: the banner's photograph from
Wikimedia Commons went with the banner, and the Schechter figure is the page's one image.
"""

import hashlib
import re
from pathlib import Path

import pytest
from PIL import Image

import web.pages.about as about

ROOT = Path(__file__).resolve().parent.parent
STATIC_DIR = ROOT / 'web' / 'static'

# No image the page loads may be larger than this. The resized Schechter copies are 101 KB and
# 357 KB; the original was 3,628,141 bytes.
MAX_IMAGE_BYTES = 500_000

# Remote images the page may load, with their size in bytes as measured (HTTP Content-Length,
# 2026-12-13). A new remote image fails test_every_image_is_small until its size is measured here.
REMOTE_IMAGE_BYTES: dict[str, int] = {}

# The figure is at most 728 CSS px wide (.about-figure: the 720 px body less its padding, plus the
# figure's -20 px margins); a copy for 2x screens is twice that.
FIGURE_CSS_WIDTH = 728


class _Element:
    """Any NiceGUI element: every method returns it, and it is a context manager that lets
    exceptions through (a MagicMock's __exit__ would swallow them)."""

    def __getattr__(self, name):
        return lambda *args, **kwargs: self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class _FakeUI:
    """NiceGUI's ``ui`` as the page uses it: raw HTML and head HTML are kept, the rest is inert."""

    def __init__(self):
        self.parts = []
        self.head = []

    def __getattr__(self, name):
        return lambda *args, **kwargs: _Element()

    def html(self, content, *args, **kwargs):
        self.parts.append(content)
        return _Element()

    def add_head_html(self, content, *args, **kwargs):
        self.head.append(content)


def _render(monkeypatch, lang):
    import web.components.info_page as info_page
    import web.components.tool_card as tool_card
    fake = _FakeUI()
    monkeypatch.setattr(about, 'ui', fake)
    monkeypatch.setattr(about, 'h2', lambda *args, **kwargs: None)
    # The information pages' look and the tool cards draw through their own modules' ``ui``.
    for module in (info_page, tool_card):
        monkeypatch.setattr(module, 'ui', fake)
    for name in ('h1', 'h2'):
        monkeypatch.setattr(info_page, name, lambda *args, **kwargs: _Element())
    monkeypatch.setattr(tool_card, 'h3', lambda *args, **kwargs: _Element())
    monkeypatch.setattr(about, 'get_language', lambda: lang)
    monkeypatch.setattr(about, 'discovery_available', lambda: False)
    monkeypatch.setattr(about, 'atlas_preview_available', lambda: False)
    about.create_about_page()
    return ''.join(fake.head), ''.join(fake.parts)


def _attr(tag, name):
    match = re.search(rf'\s{name}="([^"]*)"', tag)
    return match.group(1) if match else None


def _images(body):
    """Every <img> the page writes, as (tag, [(url, srcset width or None), ...])."""
    found = []
    for tag in re.findall(r'<img\b[^>]*>', body):
        urls = [(_attr(tag, 'src'), None)]
        srcset = _attr(tag, 'srcset')
        if srcset:
            for candidate in srcset.split(','):
                url, descriptor = candidate.split()
                assert descriptor.endswith('w'), tag
                urls.append((url, int(descriptor[:-1])))
        found.append((tag, urls))
    return found


def _static_file(url):
    path, _, query = url.partition('?')
    assert path.startswith('/static/'), url
    return STATIC_DIR / path[len('/static/'):], query


@pytest.fixture(params=['en', 'he'])
def page(request, monkeypatch):
    return _render(monkeypatch, request.param)


def test_the_page_writes_one_image_and_loads_none_from_another_site(page):
    _head, body = page
    tags = [tag for tag, _urls in _images(body)]
    assert len(tags) == 1 and 'srcset=' in tags[0], tags
    assert not hasattr(about, 'HERO_IMAGE')
    assert not REMOTE_IMAGE_BYTES
    assert 'upload.wikimedia.org' not in (ROOT / 'web' / 'pages' / 'about.py').read_text(encoding='utf-8')


def test_every_image_is_small(page):
    _head, body = page
    for tag, urls in _images(body):
        for url, _width in urls:
            if url.startswith('/static/'):
                path, _query = _static_file(url)
                assert path.is_file(), (url, path)
                size = path.stat().st_size
            else:
                assert url in REMOTE_IMAGE_BYTES, f'remote image with no measured size: {url}'
                size = REMOTE_IMAGE_BYTES[url]
            assert size <= MAX_IMAGE_BYTES, (url, size)


def test_static_images_carry_their_content_hash(page):
    # The /static middleware lets a ?v=<content hash> answer be kept for a year
    # (web/framework_patches.py::versioned_static_cache_control): the hash must be the file's.
    _head, body = page
    static = [url for _tag, urls in _images(body) for url, _w in urls if url.startswith('/static/')]
    assert static
    for url in static:
        path, query = _static_file(url)
        assert query == 'v=' + hashlib.md5(path.read_bytes()).hexdigest()[:10], url


def test_srcset_widths_are_the_files_widths(page):
    _head, body = page
    described = [(url, width) for _tag, urls in _images(body) for url, width in urls if width]
    assert sorted(width for _url, width in described) == [FIGURE_CSS_WIDTH, 2 * FIGURE_CSS_WIDTH]
    for url, width in described:
        path, _query = _static_file(url)
        with Image.open(path) as image:
            assert image.width == width, (url, image.size)


def test_the_schechter_figure_keeps_its_shape_and_caption(page, request):
    head, body = page
    tag = next(tag for tag, _urls in _images(body) if 'srcset=' in tag)
    path, _query = _static_file(_attr(tag, 'src'))
    with Image.open(path) as small, Image.open(STATIC_DIR / about.SCHECHTER_FILES[1456]) as large:
        # Whole and uncropped: both copies keep the original's 5665x5000 shape.
        for image in (small, large):
            assert abs(image.width / image.height - 5665 / 5000) < 0.005, image.size
        assert (_attr(tag, 'width'), _attr(tag, 'height')) == (str(large.width), str(large.height))
    # The width and height attributes give the box its shape; the CSS must let the height follow
    # the width, or the image would be drawn 1285 px tall.
    figure_css = re.search(r'\.about-figure img \{([^}]*)\}', head).group(1)
    assert 'width: 100%' in figure_css and 'height: auto' in figure_css, figure_css
    caption = {
        'en': 'Solomon Schechter studying Genizah fragments at Cambridge, c. 1898',
        'he': "שלמה שכטר בוחן קטעי גניזה בספריית קמברידג', סביבות 1898",
    }[request.node.callspec.params['page']]
    assert f'<figcaption>{caption}</figcaption>' in body


def test_the_wikimedia_original_is_gone():
    source = (ROOT / 'web' / 'pages' / 'about.py').read_text(encoding='utf-8')
    assert 'upload.wikimedia.org/wikipedia/commons/9/9e/' not in source
