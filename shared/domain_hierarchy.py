"""Canonical, database-free FJMS domain hierarchy shared by UI surfaces."""

FJMS_PARENT_ORDER = [
    "Bible: Texts and Translations",
    "Biblical Exegesis",
    "Rabbinic Literature",
    "Halakhic Literature and Talmudic Commentaries",
    "Derashot and Later Midrashim",
    "Philosophy, Theology, Ethical literature",
    "Kabbalah",
    "Polemics",
    "Historiography and geographical descriptions",
    "Occult Sciences",
    "Sciences",
    "Liturgy and Brakhot",
    "Piyut and its Interpretation",
    "Secular Poetry",
    "Stories and Belles Lettres",
    "Philology",
    "Documentary",
    "Ritual Objects",
    "Other Religions",
    "Teaching Aids,Pen Trials,Writing Exercises,Scribblings,Jotting",
    "Ancillaries to the Main Work",
    "Unspecified (Nature of text unclear after initial inspection)",
    "Unspecified Domain",
]
FJMS_PARENT_IDX = {name: i for i, name in enumerate(FJMS_PARENT_ORDER)}

FJMS_CHILD_ORDER = {
    "Bible: Texts and Translations": [
        "Bible: Texts", "Aramaic Targumim", "Arabic Tafsir",
        "Translations into other Languages", "Apocryphal Literature",
        "Massorah", "Lists of Parshiyyot and Haftarot", "Haftarot",
    ],
    "Biblical Exegesis": [
        "Biblical Exegesis- Rabbanite", "Biblical Exegesis- Karaite",
    ],
    "Rabbinic Literature": [
        "Mishnah: Texts and Translations", "Tosefta",
        "Talmud Bavli: Texts and Anthologies", "Minor Tractates",
        "Talmud Yerushalmi", "Midrash",
    ],
    "Halakhic Literature and Talmudic Commentaries": [
        "Mishnaic Commentaries", "Talmud Bavli Commentaries",
        "Talmud Yerushalmi Commentaries", "Talmudic Commentaries",
        "Halakhic", "Sifrei Mitzvot (Rabbinical)",
        "Responsa and Halakhic Decisions", "Minhagim",
        "Talmud – Introductions and Rules",
    ],
    "Derashot and Later Midrashim": ["Derashot", "Eulogies", "Later Midrashim"],
    "Philosophy, Theology, Ethical literature": [
        "Kalam", "Philosophy", "Logic", "Ethical Literature",
        "Mystical Literature (not Kabbalah)", "Sufi Literature",
        "Hermetic Literature", "Wisdom Literature",
        "Apocalyptic Literature", "Theology",
    ],
    "Kabbalah": [
        "Heikhalot", "Zohar literature",
        "Spanish and Provencal Kabbalah", "Lurianic Kabbalah",
    ],
    "Polemics": [
        "Polemics Karaite-Rabbanite", "Polemics Jewish-Christian",
        "Polemics Jewish-Muslim", "Polemics Rabbinical",
    ],
    "Occult Sciences": [
        "Theoretical Works", "Astrology", "Alchemy", "Magic Recipes",
        "Amulets", "Shimmush Tehillim", "Predicting the Future",
        "Revealing Treasures",
    ],
    "Sciences": ["Astronomy", "Mathematics", "Medicine", "Meteorology", "Physics"],
    "Liturgy and Brakhot": [
        "Common Prayers", "Brakhot", "Prayer Commentaries",
        "Karaite Prayers", "Occasional prayer", "Liturgical additions",
        "Baqqashot and Personal Prayers", "Passover Haggadah",
    ],
    "Piyut and its Interpretation": [
        "Piyyut", "Liturgical commentary", "Piyyut Commentaries",
    ],
    "Secular Poetry": ["Dirges"],
    "Philology": ["Grammar", "Dictionaries", "Glossaries", "Cantillation notes"],
    "Documentary": [
        "Letters", "Personal Status Documents and Legal documents",
        "Business Documents", "Lists", "Communal Documents", "Court Documents",
        "Governmental Documents", "Notes/Records", "Accounts",
    ],
    "Ritual Objects": ["Mezuzot", "Tefillin", "Torah scroll", "Esther Scroll"],
    "Other Religions": ["Christian", "Muslim"],
    "Ancillaries to the Main Work": [
        "Colophons", "Title Pages", "Table of contents", "Indices",
        "Calendars", "Teaching Aids",
    ],
    "Unspecified Domain": [
        "Blank", "Illegible", "Missing",
        "Cannot be determined from the catalogue", "Unidentified",
    ],
}
FJMS_CHILD_IDX = {
    parent: {name: i for i, name in enumerate(children)}
    for parent, children in FJMS_CHILD_ORDER.items()
}

FJMS_SUBCHILD_ORDER = {
    "Massorah": [
        "Masorah that follows the text order", "Cumulative or Comparative Masorah",
        "Masorah in Arabic", "Masorah Variants",
        "Diqduqe ha-Te'amim and Qunterese ha-Masorah", "Lists and Counts",
    ],
    "Mishnah: Texts and Translations": ["Mishnah: Texts", "Mishnah: Translations"],
    "Talmud Bavli: Texts and Anthologies": [
        "Talmud Bavli", "Talmud Bavli: Anthologies",
    ],
    "Midrash": ["Halakhic Midrashim", "Aggadic Midrashim"],
    "Halakhic": [
        "Halakhic - Saadia Gaon", "Halakhic - Shmuel ben Hofni Gaon",
        "Halakhot ha-Rif and its Commentaries", "Halakhic- Gaonim",
        "Mishneh Torah and its Commentaries", "Halakhic- Rishonim and Aharonim",
        "Halakhic- Karaite",
    ],
    "Responsa and Halakhic Decisions": [
        "Responsa- Gaonim", "Responsa- Rishonim and Aharonim", "Responsa- Karaite",
    ],
    "Kalam": ["Jewish Kalam", "Muslim Kalam"],
    "Philosophy": ["Aristotelian Philosophy", "Neoplatonic Philosophy"],
    "Theology": ["Legal theory"],
    "Predicting the Future": [
        "Dream interpretation", "Goralot (Lots)", "Goralot (Lots) in Sand",
        "Predictions by Thunder", "Palmistry", "Predictions by Ticks",
        "Physiognomy", "Hemorology/Horology",
    ],
    "Astronomy": ["Calendar"],
    "Medicine": ["Medical Works", "Medical Prescriptions", "Pharmacology"],
    "Glossaries": [
        "Biblical Glossary", "Mishnaic Glossary", "Talmudic Glossary",
        "Glossary for Piyyut",
    ],
    "Personal Status Documents and Legal documents": [
        "Get Halitzah", "Ketubbot", "Legal documents",
    ],
    "Business Documents": ["Monetary Issues", "Contracts"],
    "Lists": [
        "Book lists", "Shopping lists", "Charity Lists", "Genealogical Records",
        "Property Lists", "Lists of People", "Lists of Debts", "Responsa lists",
    ],
    "Communal Documents": [
        "Communal Registers", "Writs of Appointment", "Bans and Excommunications",
    ],
    "Court Documents": ["Court Records", "Court Registers"],
}
FJMS_SUBCHILD_IDX = {
    parent: {name: i for i, name in enumerate(children)}
    for parent, children in FJMS_SUBCHILD_ORDER.items()
}


def _parent_map() -> dict:
    parent_of: dict = {}
    for parent, children in FJMS_CHILD_ORDER.items():
        for child in children:
            parent_of.setdefault(child, parent)
    for child, subchildren in FJMS_SUBCHILD_ORDER.items():
        for sub in subchildren:
            parent_of.setdefault(sub, child)
    return parent_of


# Each listed domain's canonical parent, one level up (a top-level domain has none).
FJMS_PARENT_OF = _parent_map()


def names_under(domain: str, parts: dict, shared=frozenset()) -> set:
    """*domain* and every domain under it, at any depth of *parts* ``{domain: the domains right
    under it}``, but none of the *shared* names: one that stands under several domains ("Other")
    is another domain under each, and is found by its parent."""
    found, waiting = set(), [domain]
    while waiting:
        name = waiting.pop()
        if name not in found:
            found.add(name)
            waiting.extend(part for part in parts.get(name, ()) if part not in shared)
    return found


def domain_tree(parts: dict, hebrew: dict, number) -> dict:
    """The catalogue's domains, ``{name: Hebrew name}``, as ``FjmsService.get_domain_hierarchy``
    gives them: under each its *parts*, in the canonical order, with ``number(domain, parent)``."""
    order = [FJMS_CHILD_IDX, FJMS_SUBCHILD_IDX]

    def under(domain, level, above):
        rows = []
        for part in parts.get(domain, ()):
            if part not in above:
                row = {'domain': part, 'domain_heb': hebrew.get(part), 'count': number(part, domain)}
                if deeper := under(part, level + 1, {*above, part}):
                    row['children'] = deeper
                rows.append(row)
        places = order[level].get(domain, {}) if level < len(order) else {}
        return sorted(rows, key=lambda row: (places.get(row['domain'], 9999), -row['count'], row['domain']))

    parented = {part for below in parts.values() for part in below}
    tops = [(name, number(name, None)) for name in hebrew if name not in parented]
    tops.sort(key=lambda top: (FJMS_PARENT_IDX.get(top[0], 9999), -top[1], top[0]))
    return {name: {'parent_domain_heb': hebrew.get(name), 'count': count, 'children': under(name, 0, {name})}
            for name, count in tops}


def domain_sort_key(value: str) -> tuple:
    """Return a domain's canonical ``/catalog-browse`` hierarchy position."""
    text = str(value or "").strip()
    parts = [part.strip() for part in text.split(" / ") if part.strip()]
    node = parts[-1] if parts else ""
    fallback = 9999

    if node in FJMS_PARENT_IDX:
        return (FJMS_PARENT_IDX[node], -1, -1, text.casefold())

    for parent, children in FJMS_CHILD_IDX.items():
        if node in children:
            return (FJMS_PARENT_IDX.get(parent, fallback), children[node], -1, text.casefold())

    for child, subchildren in FJMS_SUBCHILD_IDX.items():
        if node not in subchildren:
            continue
        for parent, children in FJMS_CHILD_IDX.items():
            if child in children:
                return (
                    FJMS_PARENT_IDX.get(parent, fallback),
                    children[child],
                    subchildren[node],
                    text.casefold(),
                )

    if len(parts) > 1:
        parent_key = domain_sort_key(parts[0])
        if parent_key[0] != fallback:
            return (parent_key[0], parent_key[1], fallback, text.casefold())
    return (fallback, fallback, fallback, text.casefold())
