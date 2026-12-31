# -*- coding: utf-8 -*-
"""Startup tips: one tip each time the program starts, in a
thin strip under the top bars, for the features people miss.

Each tip is in English, and its Hebrew is that text's TRANSLATIONS
entry. The order: the newest tools first, then the strongest, a tip
at every start, the strip rather than a window, and tips that need the
letter-level index or an account shown to everyone as invitations (their
button then builds the index or opens the login).

**bold** in a tip is a name on screen (a button, tab or menu item): Hebrew has
no capitals to mark one.

What is kept, in config.pkl: the tips already shown, in their order (each is shown once a
round; when all have been, a new round starts, pick_tip; Settings > Show all
tips again starts a round of every tip, show_all_again; Previous tip goes back along them, also to
those of earlier starts), the tips this user's program has known (a version with new ones starts the
round again, from them: record_start), the features already used (a tip whose feature is in use is skipped: see
mark_used and GenizahGUI._tip_features_in_use), the number of starts
(the first start shows no tip), the closes in a row (after
CLOSES_BEFORE_OFF the tips turn themselves off) and the off switch
(Settings, or "Don't show tips").
"""
from __future__ import annotations

import html
import re
from dataclasses import dataclass

from PyQt6.QtCore import Qt, pyqtSignal
from PyQt6.QtWidgets import QPushButton

from desktop import theme
from desktop.widgets.info_bar import InfoBar
from genizah_core import load_app_config, save_app_config, tr

TIPS_OFF_KEY = 'tips_off'
TIPS_SEEN_KEY = 'tips_seen'
TIPS_STARTS_KEY = 'tips_starts'
TIPS_CLOSED_KEY = 'tips_closed_in_row'
FEATURES_USED_KEY = 'features_used'
TIPS_ALL_KEY = 'tips_all_round'   # this round shows every tip, in use or not (show_all_again)
TIPS_KNOWN_KEY = 'tips_known'     # the keys of TIPS when the program last started
CLOSES_BEFORE_OFF = 5


@dataclass(frozen=True)
class Tip:
    key: str
    text: str                 # English; its TRANSLATIONS entry is the Hebrew
    show: str | None = None   # what Show me does (GenizahGUI._tip_show_me)
    # The feature whose use makes the tip unnecessary; a control's name: one that new_controls marked.
    used: str | None = None
    needs: str | None = None  # 'letter_index' / 'account': unmet, the button invites
    requires: str = ''        # checks of What's New (whats_new.is_ready): shown only where all of them are met


# The newest first, then the strongest five, then the rest in the review sheet's order. A release's new
# tips go at the top: its first start begins the tips again from there (record_start).
TIPS = (
    # The improved transcriptions, the measuring tools and the rebuilt Joins Lab.
    Tip('new_results',
        "The improved transcriptions, MiDRASH-Dicta, are searched too. **Matched in / What's new**, beside the count of results, can show only what was found in them and not in the earlier version, which is useful for running past searches again.",
        show='search:matched_in_combo', used='matched_in_combo', requires='readings'),
    Tip('word_places',
        "Point at a word of the text to see its place on the image, or at the image to find the word in the text. In the menu of **Words on image** you can also have the word enlarged, where it stands or in a corner. On some images so far.",
        show='browse:btn_b_word_places', used='btn_b_word_places', requires='word_positions'),
    Tip('measure',
        "The ruler among the image's tools, **Measure**, shows sizes in centimetres: drag between two points, or press a line of writing for its length, the height of its letters and the distance to the next line. On some images so far.",
        show='browse:btn_b_measure', used='btn_b_measure', requires='image_scale word_positions'),
    Tip('gap',
        "What stood in the hole? **What fits in a gap**, among the image's tools, says about how many letters are missing, and whether the words you type would fit there in this scribe's hand. You can also lay copies of words from the page over the hole.",
        show='browse:btn_b_gap', used='btn_b_gap', requires='gap_tool'),
    Tip('joins_fill',
        "Can you guess what stood at the tear? In the **Joins Lab**, **Fill in the missing words** finds pages that have your words at that place. Two words beside each of three or four lines work best.",
        show='joins_lab', used=None),
    Tip('joins_compare',
        "In the **Joins Lab**, **Compare** shows a result beside your fragment, and the arrow keys go to the next one. **Rotation** turns either image by any angle, to set the lines of the two against each other.",
        show='joins_lab', used=None),
    Tip('joins_scale',
        "Do two pieces fit together? In the **Joins Lab**, press **Compare**: **Same scale** shows both at their true sizes, and **Extend the lines** draws the lines of writing of each on into the other, to see which of them meet.",
        show='joins_lab', used='btn_compare_lines', requires='image_scale word_positions'),
    Tip('joins_spacing',
        "Pieces of one manuscript usually have the same line spacing. Each result in the **Joins Lab** says whether its line spacing is like your fragment's, and **Hide a different line spacing**, above the results, leaves out those that differ.",
        show='joins_lab', used=None, requires='image_scale'),
    Tip('puzzle_scale',
        "In the **Fragment Puzzle**, measured fragments come in at their true sizes. While **Same scale** is on, resizing one fragment resizes them all; **Extend the lines** shows which lines of writing meet.",
        show='window:corner_puzzle_btn', used='btn_same_scale', requires='image_scale word_positions'),
    Tip('identification_list',
        "**Browse by Identification** can show its list as **Images** or as a **Table** too. Select several manuscripts to open them together, add them to a list or to the Puzzle, or export them.",
        show='catalog:_catalog_views', used='_catalog_views'),
    Tip('print_page',
        "**Print**, on the Browse tab, prints the page's image and text together, either of them alone, or the text of the whole manuscript, with how to cite it. A preview opens first.",
        show='browse:btn_b_print', used=None),
    # The strongest five.
    Tip('go_to',
        "Ctrl+G opens any manuscript from anywhere: type a shelfmark or system number, or pick one of the last ten you opened.",
        show='go_to', used='go_to'),
    Tip('saved_searches',
        "The arrow at the end of the query box reruns a recent search; ☆ keeps it at the top of the list for good.",
        show='history', used='saved_search'),
    Tip('letter_level',
        "**Letter-level search** finds parallels much faster than chunk search, with fewer unrelated results. Its index is built once, from **Settings**.",
        show='composition:comp_method_combo', used='letter_level', needs='letter_index'),
    Tip('witnesses',
        "Have several textual witnesses of the work you are looking for? Add each one in the **Witnesses** window: each copy is searched separately and the results are merged, which finds more than any single copy.",
        show='composition:btn_comp_witnesses', used='witness', needs='letter_index'),
    Tip('responsa_star',
        "In **Advanced** search, * stands for any letters inside a word: כהנ* גדו* finds both כהן גדול and כהנים גדולים.",
        show='responsa', used='responsa_search'),
    # The catalogue search and Title's Fuzzy search. The catalogue's two only where the catalogue search is offered.
    Tip('catalog_search',
        "**Catalog** mode searches what the catalogues say about each manuscript: the FJMS catalogue, PGP's descriptions and the library titles, in Hebrew and English. Type % and a space to switch to it.",
        show='catalog_mode', used='catalog_search', requires='catalogue'),
    Tip('catalog_found',
        "Opened a manuscript from a **Catalog** search? **Info** opens at the catalogue record your words were found in, with the words marked.",
        show='catalog_mode', used='catalog_found', requires='catalogue'),
    Tip('title_fuzzy',
        "In **Title** search, **Fuzzy search** finds each word anywhere in the title, in any order, and in plene or defective spelling.",
        show='title_fuzzy', used='title_fuzzy'),
    # The Manuscript features. Applying a feature in either place retires all three.
    Tip('features_search',
        '**Focus Search** > **Manuscript features** searches only manuscripts of the kind you choose: script, region, period of copy, number of lines, size, material and more.',
        show='search:btn_pre_search_filters', used='features'),
    Tip('features_browse',
        '**Manuscript features** on the **Browse by Identification** tab lists the manuscripts that have the features you choose, with how many manuscripts have each value; **Not recorded** finds those the catalogue says nothing about.',
        show='catalog:_catalog_criteria_btn', used='features'),
    Tip('features_joins',
        'Hunting joins? **Focus Search** > **Manuscript features** can keep only manuscripts in the same script, with about the same number of lines and line height as your fragment.',
        show='search:btn_pre_search_filters', used='features'),
    Tip('mode_signs',
        "Type a sign followed by a space to pick the search mode: ? שלום for **Variants**, ~ for **Fuzzy** (in Variants), $ for titles, % for the catalogues, # for shelfmarks, and & for **Advanced** search.",
        show='query', used='mode_sign'),
    Tip('responsa_affixes',
        "#שלום# finds the word with every prefix and suffix (600 forms), and %שלום finds it with and without ו and י.",
        show='help:responsa', used='responsa_affixes'),
    Tip('tabular_search',
        "Not sure of the **Advanced** search syntax? **Tabular Search** builds the query from boxes, with a live preview.",
        show='responsa:btn_query_builder', used='tabular'),
    Tip('position_list',
        "The position list beside the query box (**Anywhere**, **Start of text**, **End of text**, **Line starts**, **Line ends**) limits the search to the start or end of a text or of a line, which helps when hunting joins.",
        show='search:text_position_combo', used='position'),
    Tip('focus_search',
        "**Focus Search** narrows a search before it runs: by subject, author, work, date, or printed versus handwritten.",
        show='search:btn_pre_search_filters', used='filters'),
    Tip('search_within',
        "After a search, **Search within the results** searches again only in the shelfmarks it found.",
        show='search:search_within_btn', used='search_within'),
    Tip('column_filter',
        "Click the filter mark in a column heading to filter the results by text; tick **Exclude matches** to hide the matching results instead.",
        show='search:results_table', used='column_filter'),
    Tip('result_menu',
        "Right-click a result to hide that manuscript, copy its shelfmark, or send a correction or a comment.",
        show='search:results_table', used='result_menu'),
    Tip('promote_results',
        "Tick results and press **Search with these too**: the pages that matched become more witnesses for the next round.",
        show='witness_dialog', used='promote', needs='letter_index'),
    Tip('quoted_texts',
        "If your text contains verses or other quoted sources, you can filter them out with **Filter texts** > **Quoted texts**.",
        show='composition:btn_comp_filter_texts', used='quoted'),
    Tip('quoting_texts',
        "**Filter texts** > **Quoting texts** > **Load from Sefaria**: choose the passage of a work that quotes yours (the Rif on Berakhot, say), and that work's pages move out of the results.",
        show='composition:btn_comp_filter_texts', used='quoting', needs='letter_index'),
    Tip('add_condition',
        "**Filter texts** > **Add condition** shows only pages where another known text also appears: on the same image, on an adjacent one, or anywhere in the manuscript.",
        show='composition:btn_comp_filter_texts', used='condition', needs='letter_index'),
    Tip('exclude_known',
        "Already know some witnesses? List them in **Exclude Shelfmarks**: they move to the **Excluded** group and the new finds stand out.",
        show='composition:btn_comp_exclude', used='exclude'),
    Tip('flexible_shelfmark',
        "Shelfmarks needn't be exact: TS NS 13 15 finds T-S NS 13.15.",
        show='browse:browse_go_box', used=None),
    Tip('browse_find',
        "**Find** on the Browse tab marks a word as you type it; **All pages** puts every page of the manuscript in one scroll.",
        show='browse:browse_finder', used='browse_find'),
    Tip('parallels',
        "🔍 **Search for parallels**, on the Browse tab and in the viewer, sends the page you are reading to Parallels Search to find other copies of it.",
        show='browse:btn_find_parallels', used='parallels'),
    Tip('reading_desk',
        "The **Reading Desk** shows several manuscripts side by side with their images: **Reading Desk** on the Browse tab opens it with the one on screen, and there you add others by shelfmark, from those you viewed recently, from the shelf or from a list.",
        show='browse:btn_b_desk', used='reading_desk'),
    Tip('cite_page',
        "**Cite this page** copies a ready citation for the manuscript on screen.",
        show='browse:btn_b_cite', used='cite'),
    Tip('open_website',
        "**Open on the website** and **Copy link** lead to the same page on genizahsearch.com, handy for sharing with others.",
        show='browse:btn_b_open_web', used='website'),
    Tip('pgp_tags',
        "Click a PGP tag on the Browse tab (a letter, a contract) to list every manuscript with that topic, or choose **PGP Tags** as the search mode.",
        show='pgp_tags', used='pgp_tags'),
    Tip('browse_identification',
        "**Browse by Identification** lists manuscripts by subject, author, work and date; **Search in these** then searches only them.",
        show='tab:catalog_browse_tab', used='catalog_tab'),
    Tip('list_star',
        "The ☆ on each search result adds it to a personal list; signed in, your lists sync with genizahsearch.com.",
        show='search:results_table', used='list_items', needs='account'),
    Tip('list_projects',
        "Group your lists into projects, give items tags and notes, and save a list to Excel or Word with **Export List**.",
        show='tab:lists_tab', used='projects'),
    Tip('copy_info',
        "📋 **Copy Info** on a list item copies its details (short, detailed or with a link), ready to paste into an article.",
        show='tab:lists_tab', used='copy_info'),
    Tip('joins_lab',
        "The **Joins Lab** helps you find the missing piece of a fragment, in three ways: **Visual similarity**, **Fill in the missing words** and **Search the texts**.",
        show='joins_lab', used='joins_lab'),
    Tip('visual_similarity',
        "In the **Joins Lab**, **Visual similarity** suggests fragments that a computer algorithm finds similar to yours. It covers only about half of the Genizah, so its suggestions add matches but never rule one out.",
        show='joins_lab', used=None),
    Tip('puzzle',
        "Want to join fragments to each other physically? 🧩 **Puzzle** on the Browse tab puts the fragment on a canvas: remove the background, rotate and fit the pieces together, then export the result as one image.",
        show='browse:btn_b_add_to_puzzle', used='puzzle'),
    Tip('community',
        "In the **Community** tab, **Ask a question** or **Share a finding** about a manuscript, and other researchers can reply.",
        show='tab:community_tab', used=None, needs='account'),
    Tip('my_library',
        "You can search your own files! **My Library** indexes your Word, PDF, text and Excel files, so **Search** and **Parallels Search** search them too when you choose **My Library** or **Genizah and My Library**.",
        show='tab:my_library_tab', used='my_library'),
    Tip('help_f1',
        "F1 opens Help at the section you are in; the orange **?** buttons do the same.",
        show='help', used='help'),
    Tip('section_keys',
        "Ctrl+1 to Ctrl+7 jump between the sections, and Ctrl+F puts the cursor in the section's own search box.",
        show=None, used='section_key'),
    Tip('text_size',
        "Ctrl+= and Ctrl+- make the program's text larger or smaller, and Ctrl+0 returns to normal; the **A−** and **A+** beside **Find** size the transcription.",
        show='settings', used='text_size'),
    Tip('side_menu',
        "Prefer a menu down the side of the window? ☰ > **Move the menu to the side**.",
        show='menu', used='side_menu'),
    # 'result_keys', not the old 'space_scroll': Space ticks
    # now; a user who read the paging tip is shown this one.
    Tip('result_keys',
        "In the search results, Space ticks a result, Enter opens it, and Ctrl+Enter or Ctrl+B opens it in **Browse by Shelfmark**.",
        show=None, used=None),
    Tip('xlsx_export',
        "The **XLSX** button exports a research workbook: the results, the manuscripts, a bibliography and credits, with a link to each image. Tick rows first to export only those.",
        show='search:btn_exp_xlsx', used='export'),
    Tip('pause_search',
        "Is a search taking a long time? ⏸ pauses it and ▶ resumes it from the same point; **Stop** keeps everything found so far.",
        show='search:btn_search', used='pause'),
    Tip('custom_pairs',
        "You can add your own variant pairs, such as מ=נו, on the **Search** tab of Settings (⚙).",
        show='search_settings', used='custom_pairs'),
    Tip('flex_spacing',
        "The automatic transcription sometimes splits or joins words. To get past this, choose **Advanced** search and tick **Flex Spacing**.",
        show='responsa:chk_responsa_flex', used='flex'),
    Tip('judeo_arabic',
        "Searching Judeo-Arabic? In **Advanced** search, tick **Judeo-Arabic** to add the article אל- to every word.",
        show='responsa:chk_responsa_ja', used='judeo_arabic'),
    Tip('responsa_or_gap',
        "In **Advanced** search, (שלום/שלומות) finds either word, and שלום [3] עולם allows up to three words between the two.",
        show='help:responsa', used='responsa_or_gap'),
    Tip('bidirectional',
        "Not sure which word comes first? In **Advanced** search, tick **Bidirectional** to find the words in either order.",
        show='responsa:chk_bidirectional', used='bidirectional'),
    Tip('cross_paragraph',
        "If you are looking for a work in several paragraphs, such as the Amidah or a piyyut, try **Cross-paragraph only**: the program looks only for phrases that link the paragraphs, which filters out quotations of a single paragraph.",
        show='composition:boundary_mode_combo', used='cross_paragraph'),
    Tip('witness_files',
        "Many textual witnesses in one file? In the **Witnesses** window, tick **Split each file on blank lines** and press **Load from files** to add them all at once.",
        show='witness_dialog', used='witness_files', needs='letter_index'),
    Tip('next_manuscript',
        "In the viewer opened from Parallels Search, **Next Manuscript ▶▶** skips the remaining pages of the fragment you are reading.",
        show=None, used='next_ms'),
    Tip('ktiv',
        "**Ktiv**, on the Browse tab, opens the manuscript in the National Library of Israel's catalogue.",
        show='browse:btn_b_catalog', used='ktiv'),
    Tip('recently_viewed',
        "Can't find a manuscript you saw yesterday? **Personal Lists** keeps a **Recently Viewed** list with the last 50 you opened.",
        show='recent_list', used='recent_list'),
    Tip('edit_comment',
        "You can edit the transcription or post comments with the matching buttons on the Browse tab or in the results viewer.",
        show='browse:btn_b_edit', used='edit_comment'),
    Tip('other_side',
        "Can you guess what the missing piece says on both of its sides? In the **Joins Lab**, tick **The other side of the leaf too** and describe both.",
        show='joins_lab', used=None),
    Tip('browse_from_result',
        "📖 on a search result opens the whole manuscript on the Browse tab; a double-click opens the viewer at that page.",
        show='search:results_table', used='browse_from_result'),
)


TIPS_BY_KEY = {t.key: t for t in TIPS}


def offered(ready):
    """The tips to show: one that requires something only where ``ready`` of it is true."""
    there = {gate: bool(ready(gate)) for gate in {gate for t in TIPS for gate in t.requires.split()}}
    return tuple(t for t in TIPS if all(there[gate] for gate in t.requires.split()))


def tip_html(tip: Tip, lang: str | None = None) -> str:
    """The tip in the interface language, **bold** as <b>, the rest escaped.

    It starts with the language's direction mark: a Hebrew tip that opens with
    a key ("Ctrl+G ...") or an English one that opens with a Hebrew example
    ("#שלום# finds ...") would otherwise take its direction from that first
    word and lay the sentence out backwards."""
    if lang is None:
        import genizah_core
        lang = genizah_core.CURRENT_LANG
    text = html.escape(tr(tip.text), quote=False)
    mark = "\u200f" if lang == 'he' else "\u200e"
    return mark + re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", text)


def next_tip(seen, used, tips=TIPS):
    """The first tip not shown yet whose feature is not in use, or None."""
    seen, used = set(seen or ()), set(used or ())
    for tip in tips:
        if tip.key in seen or (tip.used and tip.used in used):
            continue
        return tip
    return None


def pick_tip(seen, used, current=None, tips=TIPS):
    """(tip, new_round): the next tip not shown yet whose feature is not in use.
    Once every such tip has been shown, a new round starts (
    the tips used to stop for good): the shown ones may come again, the one on
    the strip (*current*, a key) last. (None, False) when no tip is left at all."""
    tip = next_tip(seen, used, tips)
    if tip is not None:
        return tip, False
    tip = next_tip([current] if current else [], used, tips) or next_tip([], used, tips)
    return tip, tip is not None


def shown_beside(seen, current, back: bool, tips=TIPS):
    """The tip that was shown just before *current* (a key) in this round, or with ``back`` false the one
    just after it, which is there once Previous tip was pressed. None where there is none."""
    seen = list(seen or ())
    if current not in seen:
        return None
    at, there = seen.index(current), {t.key: t for t in tips}
    keys = reversed(seen[:at]) if back else seen[at + 1:]
    return next((there[key] for key in keys if key in there), None)


def has_other_tip(tip, used, tips=TIPS) -> bool:
    """Whether Next tip has anything to show after *tip*, in this round or the next."""
    used = set(used or ())
    return any(t.key != tip.key and not (t.used and t.used in used) for t in tips)


_used_cache: set | None = None


def features_used() -> set:
    global _used_cache
    if _used_cache is None:
        _used_cache = set(load_app_config().get(FEATURES_USED_KEY) or ())
    return set(_used_cache)


def mark_used(feature: str) -> None:
    """A feature was used: its tip is no longer needed. Written once per feature."""
    global _used_cache
    if not feature:
        return
    current = features_used()
    if feature in current:
        return
    current.add(feature)
    _used_cache = current
    save_app_config({FEATURES_USED_KEY: sorted(current)})


def record_start() -> int:
    """Count this start of the program; returns the count (1 = the first start). At the first start of a
    version with new tips the round begins again, from them. Tips that were turned off stay off."""
    cfg = load_app_config()
    starts = int(cfg.get(TIPS_STARTS_KEY) or 0) + 1
    kept = {TIPS_STARTS_KEY: starts}
    if set(TIPS_BY_KEY) - set(cfg.get(TIPS_KNOWN_KEY) or ()):
        kept.update({TIPS_KNOWN_KEY: list(TIPS_BY_KEY), TIPS_SEEN_KEY: [], TIPS_CLOSED_KEY: 0})
    save_app_config(kept)
    return starts


def start_round() -> None:
    """Every tip has been shown: forget which, so they can come again. A new
    round skips the features in use again, after a round of every tip too."""
    save_app_config({TIPS_SEEN_KEY: [], TIPS_ALL_KEY: False})


def show_all_again() -> None:
    """Settings > Show all tips again: one round of every
    tip from the first, those for features already in use too, with the tips on."""
    save_app_config({TIPS_SEEN_KEY: [], TIPS_ALL_KEY: True, TIPS_OFF_KEY: False, TIPS_CLOSED_KEY: 0})


def all_round() -> bool:
    return bool(load_app_config().get(TIPS_ALL_KEY, False))


def mark_seen(tip: Tip) -> None:
    seen = list(load_app_config().get(TIPS_SEEN_KEY) or [])
    if tip.key not in seen:
        seen.append(tip.key)
        save_app_config({TIPS_SEEN_KEY: seen})


def tips_off() -> bool:
    return bool(load_app_config().get(TIPS_OFF_KEY, False))


def set_tips_off(off: bool) -> None:
    save_app_config({TIPS_OFF_KEY: bool(off), TIPS_CLOSED_KEY: 0})


def note_closed() -> bool:
    """x on the strip. Returns True when this close turned the tips off
    (CLOSES_BEFORE_OFF in a row, with no Show me or Next tip between)."""
    closed = int(load_app_config().get(TIPS_CLOSED_KEY) or 0) + 1
    if closed >= CLOSES_BEFORE_OFF:
        set_tips_off(True)
        return True
    save_app_config({TIPS_CLOSED_KEY: closed})
    return False


def note_engaged() -> None:
    """Show me or Next tip: the closes in a row start again."""
    if load_app_config().get(TIPS_CLOSED_KEY):
        save_app_config({TIPS_CLOSED_KEY: 0})


class TipStrip(InfoBar):
    """The strip (desktop/widgets/info_bar.py: info, its message wrapped): the tip, Show me (or
    the invitation), Previous tip, Next tip, Don't show tips and x. It holds the tip; the window
    decides what the buttons do."""

    show_me = pyqtSignal(object)
    previous_requested = pyqtSignal()
    next_requested = pyqtSignal()
    closed = pyqtSignal()
    turned_off = pyqtSignal()

    def __init__(self, parent=None):
        super().__init__(theme.INFO_KIND, parent, wrap=True)
        self.tip = None
        self.label = self.lbl_msg
        self.label.setTextFormat(Qt.TextFormat.RichText)
        self.btn_show = QPushButton(tr("Show me"))
        theme.set_role(self.btn_show, theme.PRIMARY_ROLE)
        self.add_button(self.btn_show)
        self.btn_previous = QPushButton(tr("Previous tip"))
        theme.set_role(self.btn_previous, theme.QUIET_ROLE)
        self.add_button(self.btn_previous)
        self.btn_next = QPushButton(tr("Next tip"))
        theme.set_role(self.btn_next, theme.QUIET_ROLE)
        self.add_button(self.btn_next)
        self.btn_off = self.add_link(tr("Don't show tips"))
        self.btn_close = self.add_close(tr("Close"))
        self.btn_show.clicked.connect(lambda: self.show_me.emit(self.tip))
        self.btn_previous.clicked.connect(self.previous_requested.emit)
        self.btn_next.clicked.connect(self.next_requested.emit)
        self.btn_off.clicked.connect(self.turned_off.emit)
        self.btn_close.clicked.connect(self.closed.emit)

    def set_tip(self, tip: Tip, action_label: str | None = None, has_next: bool = True,
                has_previous: bool = False):
        """Show *tip*. *action_label* names the main button (an invitation's
        "Build the index" / "Login"); None hides it, for a tip with nothing
        to point at."""
        self.tip = tip
        self.label.setText(tip_html(tip))
        self.btn_show.setVisible(action_label is not None)
        if action_label is not None:
            self.btn_show.setText(action_label)
        self.btn_previous.setVisible(has_next or has_previous)
        self.btn_previous.setEnabled(has_previous)
        self.btn_next.setVisible(has_next)
        self.show()

    def step(self, tips, in_use, label, back: bool = False):
        """Show the next of *tips*: after Previous tip, the one that was shown after this one; otherwise
        one not shown yet whose feature is not in use (*in_use* says which are). It counts as shown at
        once. When all have been shown a new round starts (pick_tip). After Settings > Show all tips
        again the round shows the tips for features in use too, and the next skips them again.
        With *back*, the one that was shown before this one. *label* says what the tip's button says.
        None, and the strip hidden, when no tip is left."""
        seen, every_tip = list(load_app_config().get(TIPS_SEEN_KEY) or []), all_round()
        used = set() if every_tip else in_use()
        current = getattr(self.tip, 'key', None)
        tip, new_round = shown_beside(seen, current, back, tips), False
        if tip is None and back:
            return self.tip
        if tip is None:
            tip, new_round = pick_tip(seen, used, current, tips=tips)
            if new_round and every_tip:
                used = in_use()
                tip, _ = pick_tip([t.key for t in tips], used, current, tips=tips)
        if tip is None:
            self.hide()
            return None
        if new_round:
            start_round()
        mark_seen(tip)
        seen = load_app_config().get(TIPS_SEEN_KEY)
        later, earlier = (shown_beside(seen, tip.key, way, tips) for way in (False, True))
        self.set_tip(tip, label(tip), has_next=later is not None or has_other_tip(tip, used, tips=tips),
                     has_previous=earlier is not None)
        return tip
