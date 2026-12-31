# -*- coding: utf-8 -*-
"""Rebuild shared/bibliography_names.csv: the names of the Friedberg bibliography that lost letters, or that the
same list also has in the other language.

    python scripts/build_bibliography_names.py --fjms <fjms_enrichment.db> --fist <FIST.db>            # writes it
    python scripts/build_bibliography_names.py --fjms <fjms_enrichment.db> --fist <FIST.db> --check    # compares

``name``   A "?" stands in the list where a letter with a dot, a line or an accent was ("Hama?ranut", "hebr?isch").
           The letters are from the same name where FIST has it whole, or from ``WORDS``, which was made by hand.
           A name with a "?" that neither settles is left as it is, and is printed.
``other``  The article's name in the other language, where the list has the article by both: one journal or book
           with a Hebrew name, one author, the same first page, and the same last page or volume. Of several, the
           one most rows have. Not a name that two authors have ("Review"), nor one with hardly a letter ("-").

Rebuild after a new FJMS export.
"""
from __future__ import annotations

import argparse
import csv
import io
import re
import sqlite3
import sys
import unicodedata
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from shared.bibliography_names import HEADER, squeezed  # noqa: E402
from shared.manuscript_bibliography import _volume  # noqa: E402

OUT = ROOT / "shared" / "bibliography_names.csv"
#: The other fields of the list with such names.
FIELDS = ("RunningTitle", "TitleAcronym", "ArticleAuthorEng")

#: Before the first letter of a word, or inside it: not a question's end.
LOST = re.compile(r"\?(?=[^\W\d_])|(?<=[^\W\d_])\?(?=[\u2019'\- ]+[a-z]|[\"\u201d]?[-,:)]|\?)")
_HEBREW = re.compile("[\u05d0-\u05ea]")

#: "as in the list = with its letters", the longer ones first. Names that are questions and lost only the place of
#: their question mark ("?Toledo or Burgos") are in QUESTIONS.
WORDS = """
XIe si?cle ? la lumi?re=XIe siècle à la lumière
Note annexe ? l'article=Note annexe à l'article
contribution ? l’histoire=contribution à l’histoire
Contribution ? la lexicographie=Contribution à la lexicographie
juridique ? l'histoire=juridique à l'histoire
h?bra?que ? une meilleure=hébraïque à une meilleure
en prose ? la lumi?re=en prose à la lumière
ant?rieures ? la=antérieures à la
m?di?val ? la basse-?poque=médiéval à la basse-époque
pr?liminaire ? une=préliminaire à une
hapax ou ? faibles=hapax ou à faibles
Commentaire d'Habacuc," ? propos=Commentaire d'Habacuc," à propos
fut-il mis ? Mort?=fut-il mis à Mort?
(?ספר המספיק=(ספר המספיק
הרמב״ם? by=הרמב״ם by
?ליץ?='ליץ'
?לאתנשאה?='לאתנשאה'
?כתאב אלכלף?='כתאב אלכלף'
?אמלה?='אמלה'
?ע?='ע'
אוי''ה?and=אוי''ה and
????l?t ?at?q?t b?Tana=šəʾēlōt ʿatīqōt bəTana
?a'al?t ?at?q?t=Ša'alōt ʿatīqōt
midra? ???eret Haddibb?rot=midraš ʿAśeret Haddibberot
H??al hammi?qalim=Hēḵal hammišqalim
Hid?yat Al-Q?ri=Hidāyat Al-Qāri
Taqw?m al-Abd?n=Taqwīm al-Abdān
Kif?yat al-??bid?n=Kifāyat al-ʿĀbidīn
al-?abidin=al-ʿabidin
Tafs?r sab '?n laf?a=Tafsīr sab 'īn lafẓa
Sab'?n Laf?ah=Sab'īn Lafẓah
Mob?rak’s Kit?b al-Tays?rin=Mobārak’s Kitāb al-Taysīr in
Kit?b Na?u Al-'Ibr?ni=Kitāb Naḥu Al-'Ibrāni
Al-Mu?awwit?t=Al-Muṣawwitāt
Ben A??r=Ben Ašēr
Diqd?q? ham-Miqr?’=Diqdūqē ham-Miqrā’
?unayn b. Is??q=Ḥunayn b. Isḥāq
al-K?fi f? al-Luga l-'Ibr?niyya by 'Ab? al-Faraj Har?n=al-Kāfi fī al-Luga l-'Ibrāniyya by 'Abū al-Faraj Harūn
al-Aqr?b?dh?n al-?agh?r=al-Aqrābādhīn al-ṣaghīr
Al-Aqr?b?d?n al-Sagh?r=Al-Aqrābādīn al-Saghīr
S?b?r=Sābūr
Bikl?rish's=Biklārish's
al-Musta‘?n?,=al-Musta‘īnī,
Qar?q??=Qarāqūš
P?siq?a deRav Kah?na=Pəsiqṯa deRav Kahāna
Ka?an? Yusuf’un End?l?s’e=Kağanı Yusuf’un Endülüs’e
Kal?la wa-Dimna=Kalīla wa-Dimna
al-Kit?b al-K?mil=al-Kitāb al-Kāmil
al-T?hert?=al-Tāhertī
'A?iqayn='Ašiqayn
bi-?l-=bi-ʾl-
Mu?ammad’s ?ij?z=Muḥammad’s Ḥijāz
(Ab? Sa??d)=(Abū Saʿīd)
Ya??sh al-Raqq?=Yaʿīsh al-Raqqī
Rib? of Ars?f=Ribāṭ of Arsūf
al-Tustar?'s Kit?b al-?m?'=al-Tustarī's Kitāb al-Īmā'
Mutakallim?n in the Writings of Y?suf Al-Bas?r=Mutakallimūn in the Writings of Yūsuf Al-Basīr
Kit?b Al Tarj?=Kitāb Al Tarjīḥ
Ibn Bu?l?n's=Ibn Buṭlān's
in Fus???=in Fusṭāṭ
Leqa? ?ov=Leqaḥ Ṭov
Samaw?al al-Maghrib?=Samawʾal al-Maghribī
al-?Alfaz al-sa?ba=al-ʾAlfaz al-saʿba
E?ad Mi=Eḥad Mi
Nefesh A?at=Nefesh Aḥat
“fr?her” und “sp?ter”=“früher” und “später”
hj?rtas ?lskade=hjärtas älskade
'gu?niza' ?gyptienne='guéniza' égyptienne
?ltesten j?dischen Jerusalem-F?hrers=ältesten jüdischen Jerusalem-Führers
Akad?miai Kiad?=Akadémiai Kiadó
an?nimos magreb?es=anónimos magrebíes
?tude historique=étude historique
?tudes sur le Juda?sme M?di?val=Études sur le Judaïsme Médiéval
interpr?tations du t?tragramme chez Eus?be de C?sar?e=interprétations du tétragramme chez Eusèbe de Césarée
Schreib?bung und Schrift?bungszettel=Schreibübung und Schriftübungszettel
D?mon des Daches. ?ber=Dämon des Daches. Über
Kar?er ?ber=Karäer über
Brief ?ber=Brief über
?ber die=Über die
?ber Verse=Über Verse
dar?ber=darüber
?berlieferung=Überlieferung
Yo?erot=Yoṣerot
qame?"=qameṣ"
"?olam=" ḥolam
muwa??ah.s=muwaššaḥs
Muwa??a?=Muwaššaḥ
?elomo=Šelomo
She?i?a=Sheḥiṭa
Dage?=Dageš
?alfon=Ḥalfon
T?bit=Tābit
Me?ilta=Meḵilta
?Aggadot=ʾAggadot
Misha?el=Mishaʾel
Ya?qub=Yaʿqub
H?alfon=Ḥalfon
H?ananel=Ḥananel
H?ushiel=Ḥushiel
Tanh?um=Tanḥum
Tarbi?"=Tarbiẓ"
Dayy?n=Dayyān
Yeshu?ah=Yeshuʿah
Jum?a=Jumʿa
?aru?ta=ʿaruḇta
?tyqwt=ʿtyqwt
Qumis?an=Qumisīan
Shu?ya=Shuʿya
Shevu?ot=Shevuʿot
Gi??in=Giṭṭin
Sa'ady?h=Sa'adyāh
Saady?h=Saadyāh
Sa?adya=Saʿadya
Sa?adiah=Saʿadiah
S?‘a?ya=Sāʿaḏya
Ghiyyat?s=Ghiyyat’s
Ne?emiah=Neḥemiah
Na?im=Naʿim
Piyyu?im=Piyyuṭim
Ma?asim=Maʿasim
?arba=Ḥarba
Al-Manz?m=Al-Manzūm
Bal?am=Balʿam
?ayyim=Ḥayyim
Mi?na=Mišna
Peti?ta=Petiḥta
Shi?ur=Shiʿur
Qin?t=Qinōt
K?sh (=Kīsh (
Te?uda=Teʿuda
Iq??'=Iqṭā'
b. ?Allan=b. ʿAllan
?Aydh?b=ʿAydhāb
D?sa=Dōsa
Ben ?Ata=Ben ʿAta
?ayy?j's=Ḥayyūj's
?Aqnin=ʿAqnin
Mu?tazilism=Muʿtazilism
Maml?k=Mamlūk
Bahr?z=Bahrīz
Yi??aq=Yiṣḥaq
Yij?=Yijū
Ye?irah=Yeṣirah
Kairou?n=Kairouān
Madm?n b. ?asan=Madmūn b. Ḥasan
Jana?'s=Janaḥ's
A?arey=Aḥarey
F?timid=Fātimid
?adoq=Ṣadoq
?Onqelos=ʾOnqelos
?Terem=‘Terem
Mukhta?ar=Mukhtaṣar
Kit?b=Kitāb
Tafs?r=Tafsīr
tafs?r=tafsīr
Maghrib?=Maghribī
Gheniz?=Ghenizà
Quzm?n of C?rdoba=Quzmān of Córdoba
Tajn?s=Tajnīs
Ge?onim=Geʾonim
ha-?Arvi=ha-ʿArvi
?ibbur=Ḥibbur
?yd?w=Żydów
Shemu?el=Shemuʾel
T?ebager=Ṭebager
Guill?n=Guillén
Gu?zel, Hasan Cela?l=Güzel, Hasan Celâl
Einfl?sse=Einflüsse
Moyen ?ge=Moyen Âge
b?sicos=básicos
lit?rgico=litúrgico
ling??stico=lingüístico
yemen?=yemení
abil?nic=abilónic
prof?ticos=proféticos
voc?licos=vocálicos
dici?n=dición
traducci?n=traducción
recensi?n=recensión
Miscel?nea=Miscelánea
moz?rbes=mozárbes
Religi?n=Religión
neoplant?nico=neoplantónico
G?nesis=Génesis
Jes?s de=Jesús de
Farm?cia=Farmácia
hebr?ri=hebräi
hebr?i=hebräi
Hebr?i=Hebräi
H?ng=Häng
h?ng=häng
textualit?t=textualität
j?disch=jüdisch
J?disch=Jüdisch
Anf?nge=Anfänge
Sch?fer=Schäfer
vorl?ufig=vorläufig
Vorl?ufig=Vorläufig
vorl?fig=vorläufig
pal?stin=palästin
Pal?stin=Palästin
k?nig=könig
K?nig=König
wei?t=weißt
au?er=außer
b?cher=bücher
B?cher=Bücher
unh?flich=unhöflich
Bl?tter=Blätter
st?ckes=stückes
Beitr?ge=Beiträge
F?rderung=Förderung
sp?t=spät
?ltest=ältest
f?rs=fürs
Sch?yen=Schøyen
P?nktation=Punktation
antikar?isch=antikaräisch
F?nfte=Fünfte
Gle?mer=Gleßmer
m?ndlich=mündlich
T?bingen=Tübingen
J?rgen=Jürgen
Torahf?lschung=Torahfälschung
fr?n=från
massor?tique=massorétique
Massor?tique=Massorétique
tib?rienne=tibérienne
quantifi?es=quantifiées
ant?rieures=antérieures
m?thod=méthod
si?cle=siècle
jud?o=judéo
juda?sme=judaïsme
Eccl?siast=Ecclésiast
interpr?t?=interprété
fianc?e=fiancée
r?cent=récent
dur?e=durée
mat?ri=matéri
ex?g?se=exégèse
Ex?g?se=Exégèse
Trait?=Traité
alphab?tique=alphabétique
hebra?que=hebraïque
h?bra?que=hébraïque
h?breu=hébreu
pal?ographie=paléographie
th?olog=théolog
th?orie=théorie
d'apr?s=d'après
L'?tat=L'état
intitul?=intitulé
Ben M?ir=Ben Méir
pr?alable=préalable
Kara?te=Karaïte
r?v?lation=révélation
pi?tiste=piétiste
r?plique=réplique
attest?e=attestée
Ma?tre=Maître
M?diterran?e=Méditerranée
m?di?val=médiéval
Gen?se=Genèse
in?dits=inédits
fran?aise=française
Pri?res=Prières
?dition=édition
?dit?s=édités
universalit?=universalité
aram?en=araméen
pr?serv?e=préservée
compr?hension=compréhension
po?sie=poésie
europ?enne=européenne
Re?ection=Reflection
"""

#: Questions whose mark was moved from the end to the beginning.
QUESTIONS = ("Yusuf ibn Nuh and", "What Made", "How Many Refutations", "The Minimum Mohar", 'Are "Judaeo-Arabic"', "R. Abraham Ibn Ezra a-t-il",
             "Toledo or Burgos", "The oldest dated document", "Is the Masora Circule", "E'davvero Yehudah", "A Hidden Hoard", "A Remnant of an Eleventh",
             "Was ist ein Text")


def plain(text: str) -> str:
    return "".join(one for one in unicodedata.normalize("NFKD", text) if not unicodedata.combining(one)).casefold()


def by_hand(name: str) -> str:
    if name.startswith("?") and name[1:].startswith(QUESTIONS):
        return name[1:] + "?"
    if name == "(?Some fragments of Judaeo-Arabic poetry (Munajat Musa":
        return "Some fragments of Judaeo-Arabic poetry (Munajat Musa?)"
    for line in WORDS.strip().splitlines():
        listed, _, whole = line.partition("=")
        name = name.replace(listed, whole)
    return name


class Whole:
    """The names of FIST with all their letters, to find one by what is left of it."""

    def __init__(self, names: Counter):
        self.names = names
        self.by_length = defaultdict(list)
        for name in names:
            if not LOST.search(name):
                self.by_length[len(plain(name))].append(name)

    def find(self, name: str) -> str:
        left = plain(name)
        pattern = re.compile("".join(".?" if one == "?" else re.escape(one) for one in left))
        fits = [one for length in range(len(left) - left.count("?"), len(left) + 1) for one in self.by_length[length]
                if pattern.fullmatch(plain(one))]
        # The one with the most marked letters, and of those the most usual. One with a Hebrew letter among Latin
        # ones ("Yo\u05d6erot") was damaged in another way.
        fits = [one for one in fits if not re.search("[A-Za-z][\u05d0-\u05ea]|[\u05d0-\u05ea][A-Za-z]", one)]
        return max(fits, key=lambda one: (sum(ord(x) > 127 for x in unicodedata.normalize("NFC", one)), self.names[one], one), default="")


def pairs(rows) -> dict:
    """{a name: the same article's in the other language}."""
    groups = defaultdict(lambda: (Counter(), Counter()))
    authors = defaultdict(lambda: (set(), set()))       # a name's authors, by their Hebrew surnames and by the others
    for article, title, first, last, volume, he, en in rows:
        article, title = squeezed(article), squeezed(title)
        surname = re.split("[,&;]", he or en or "")[0].strip().casefold()
        if not surname:
            continue
        authors[article][0 if he else 1].add(surname)
        first, last, volume = (_volume(one)[0] for one in (first, last, volume))        # "כ" is 20
        if first is None or not _HEBREW.search(title) or len(re.findall(r"[^\W\d_]", article)) < 5:
            continue
        for more in (("to", last), ("in", volume)):
            if more[1] is not None:
                groups[(title, surname, first, *more)][0 if _HEBREW.search(article) else 1][article] += 1
    found = defaultdict(Counter)
    for hebrew, latin in groups.values():
        if hebrew and latin:
            for these, others in ((hebrew, latin), (latin, hebrew)):
                best = max(others, key=lambda one: (others[one], -len(LOST.findall(one)), len(one), one))
                for one, times in these.items():
                    found[one][best] += times
    return {name: max(others, key=lambda one: (others[one], one)) for name, others in found.items()
            if len(authors[name][0]) == 1 or not authors[name][0] and len(authors[name][1]) == 1}


def build(fjms: sqlite3.Connection, fist: sqlite3.Connection) -> tuple:
    whole = Whole(Counter(squeezed(name) for (name,) in fist.execute(
        "SELECT ArticleName FROM dbo_UnitBibliographyReference WHERE ArticleName IS NOT NULL")))
    articles = {squeezed(name) for (name,) in fjms.execute("SELECT DISTINCT ArticleName FROM bibliography WHERE ArticleName IS NOT NULL")}
    names = articles | {squeezed(name) for field in FIELDS for (name,) in fjms.execute(
        f"SELECT DISTINCT {field} FROM bibliography WHERE {field} LIKE '%?%'")}
    letters, left = {}, []
    for name in sorted(names):
        if not LOST.search(name):
            continue
        found = (whole.find(name) if name in articles else "") or by_hand(name)
        if found != name:
            letters[name] = found
        if LOST.search(found):
            left.append(found)
    others = pairs(fjms.execute("SELECT ArticleName, RunningTitleHeb, FromPage, ToPage, Volume, ArticleAuthorHeb, "
                                "ArticleAuthorEng FROM bibliography WHERE ArticleName IS NOT NULL"))
    others = {name: letters.get(other, other) for name, other in others.items()}
    return [(name, letters.get(name, ""), others.get(name, "")) for name in sorted({*letters, *others})], left


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--fjms", required=True, type=Path)
    ap.add_argument("--fist", required=True, type=Path)
    ap.add_argument("--check", action="store_true", help="compare with the file, write nothing")
    args = ap.parse_args(argv)
    opened = [sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True) for path in (args.fjms, args.fist)]
    try:
        rows, left = build(*opened)
    finally:
        for one in opened:
            one.close()
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(HEADER)
    writer.writerows(rows)
    for name in left:
        print("left:", name)
    print(f"{len(rows)} names; letters given back to {sum(1 for row in rows if row[1])}, {sum(1 for row in rows if row[2])} "
          f"with a name in the other language; {len(left)} still with a lost letter")
    if args.check:
        same = OUT.exists() and OUT.read_text(encoding="utf-8") == out.getvalue()
        print("the file is up to date" if same else "the file differs")
        return 0 if same else 1
    OUT.write_text(out.getvalue(), encoding="utf-8", newline="\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
