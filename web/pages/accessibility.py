# -*- coding: utf-8 -*-
"""
Accessibility Statement Page

Required for Israeli Standard 5568 compliance. In the site's information-page look
(``web/components/info_page.py``): the statement's words are unchanged; its sections were cards
with headings in the theme's green, in no other page's style.
"""

from nicegui import ui
from web.translations import tr, is_rtl
from web.components.info_page import info_h2, info_hero, info_note, info_page


def create_accessibility_page():
    """Create the Accessibility Statement page."""

    with info_page('accessibility-page'):

        hero = info_hero(tr('Accessibility Statement'))
        with hero:
            ui.markdown(f'''
**{tr('Dicta Genizah Search is committed to ensuring digital accessibility for people with disabilities.')}**
{tr('We are continually improving the user experience for everyone, and applying the relevant accessibility standards.')}
''').classes('gs-info-lead gs-info-text')

        # Conformance Status
        info_h2(tr('Conformance Status'))
        ui.markdown(f'''
{tr('The Web Content Accessibility Guidelines (WCAG) defines requirements for designers and developers to improve accessibility for people with disabilities. It defines three levels of conformance: Level A, Level AA, and Level AAA.')}

**{tr('Dicta Genizah Search is partially conformant with WCAG 2.0 Level AA and Israeli Standard 5568.')}**

{tr('"Partially conformant" means that some parts of the content do not fully conform to the accessibility standard, primarily due to the nature of historical manuscript images.')}
''').classes('gs-info-text')

        # Measures Taken
        info_h2(tr('Measures to Support Accessibility'))
        ui.markdown(f'''
{tr('We have taken the following measures to ensure accessibility:')}

*   **{tr('Keyboard Navigation')}**: {tr('Most of the site can be navigated using a keyboard, and we continue to expand keyboard support.')}
*   **{tr('Focus Visibility')}**: {tr('Focus indicators are visible on interactive elements.')}
*   **{tr('Text Alternatives')}**: {tr('Controls and images are given alternative text or labels where applicable.')}
*   **{tr('Contrast')}**: {tr('Colors have been chosen to meet contrast requirements.')}
*   **{tr('Zoom Support')}**: {tr('The site supports standard browser zoom up to 200% without loss of functionality.')}
*   **{tr('Semantic Structure')}**: {tr('We use semantic HTML headings and landmarks to aid screen reader navigation.')}
''').classes('gs-info-text')

        # Limitations
        info_h2(tr('Known Limitations'))
        ui.markdown(f'''
{tr('Despite our best efforts, there may be some limitations:')}

1.  **{tr('Manuscript Images')}**: {tr('Scanned historical manuscripts are images of text and cannot be read directly by screen readers. We provide machine-generated transcriptions where available to assist with access.')}
2.  **{tr('Generated Transcriptions')}**: {tr('The OCR (Optical Character Recognition) text may contain errors and might not perfectly reflect the manuscript content.')}
''').classes('gs-info-text')

        # Feedback & Contact: the one thing a reader with a barrier needs, so a note.
        info_note('o_mail', tr('Feedback and Contact'), [
            tr('We welcome your feedback on the accessibility of Dicta Genizah Search. Please let us know if you encounter accessibility barriers:'),
            f'<strong>{tr("Email")}</strong>: <code>gershuni [at] gmail [dot] com</code>',
            tr('We try to respond to feedback within 5 business days.'),
        ])

        # The date the statement was last reviewed, not the date of this page's look.
        ui.label(f"{tr('Last Updated')}: {'יוני 2026' if is_rtl() else 'June 2026'}").classes('gs-info-small')
