## [Unreleased] -- Hebrew pages a search engine can find (web, branch `claude/seo-hebrew-pages`)

Each public page now has a Hebrew address of its own, so a search engine (which sends no language
preference, and so only ever saw the English pages) can reach and index the Hebrew version
(`web/language_address.py`).

- **The address.** `?lang=he` renders a page in Hebrew and `?lang=en` in English, whatever the
  browser or the stored choice says. Without it a page follows the visitor, as before. Pages:
  `/`, `/start`, `/about`, `/help`, `/browse` and its manuscript pages (`/browse?sys_id=`).
  The plain `/manuscript` pages are written in English only and are unchanged.
- **What the head says.** Each version names its own address as canonical (the bare address is
  the English one), with `hreflang` alternates `he`, `en` and `x-default` and
  `og:locale:alternate`; a manuscript the catalogue does not have names no alternates. The
  structured data is in the page's language: the home page's WebSite and Dataset, the About
  page's AboutPage, a manuscript's breadcrumbs and address.
- **The sitemaps.** `/sitemap-static.xml` and the manuscript sitemaps list both versions, each
  entry with the `xhtml:link` alternates. A manuscript sitemap now holds 20,000 manuscripts
  (40,000 entries, under the protocol's 50,000), so there are about twice as many files.
- **Links.** From a page reached in Hebrew by its address, the menu and the plain block's links to
  these pages keep `?lang=he`.
- **The address keeps its language.** A page reached with `lang` keeps it in every address it later
  writes (Browse after each manuscript load and its next / previous, Search, Catalog browse), so a
  reload or a copied address stays in that language; a page reached without it gains none.
- **The language switch** stores the choice as before, then opens the page at its other-language
  address (the rest of the address kept). Arriving at a language address fills a visitor's
  missing stored choice and never overwrites one.
- **The cache.** With `lang` in the address the page depends on the address alone; a page
  without it says `Vary: Accept-Language`.
- **The size of the Genizah.** The site says "over 350,000" fragments everywhere: `llms.txt` said
  about 400,000, and Home, About and the FAQ said "hundreds of thousands". The site's own
  catalogue (255,000) is unchanged.
