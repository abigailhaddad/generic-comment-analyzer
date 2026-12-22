#!/usr/bin/env python3
"""
Best guess at the number of co-signers on one public comment.

Prints a single integer: 0 for a single-author (or unsigned) comment, otherwise the total number
of signatories (people, or organizations on a coalition letter). Note that the pipeline's
`cosigner_count` field uses 1, not 0, for a single author.

Usage:
    python count_cosigners.py letter.pdf
    python count_cosigners.py letter.docx --model gpt-5.4-mini
    python count_cosigners.py - < comment.txt

Optionally, input can be handled the way the pipeline and verify_stances.py handle it:
    python count_cosigners.py --pipeline --body comment.txt attachment_1.pdf attachment_2.docx
    python count_cosigners.py --parquet full_run.parquet --config analyzer_config.yaml --output counted.parquet

From Python:
    from count_cosigners import count_cosigners
    n = count_cosigners(text)

    from count_cosigners import annotate_comments
    annotate_comments(comments, config)  # config: the regulation's `second_pass` section

Needs litellm, tenacity, pydantic, pymupdf (PDF), python-docx (Word) and an API key for the chosen model
(OPENAI_API_KEY by default, read from the environment or .env).

The model lists the signatories; this script checks each name against the document, merges
repeats and does the counting. Nothing else in the repository is imported, except that
--pipeline reads files with attachment_utils.py so they are extracted exactly as the pipeline does.
"""

import argparse
import base64
import json
import logging
import os
import re
import sys
import unicodedata
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import List, Literal

from pydantic import BaseModel

logger = logging.getLogger("count_cosigners")

DEFAULT_MODEL = "gpt-5.4-mini"

# A document up to SINGLE_PASS_CHARS is read in one call; longer ones in overlapping parts, so
# that a long roster is never cut off and each reply stays short enough to be complete.
SINGLE_PASS_CHARS = 30_000
CHUNK_CHARS = 16_000
OVERLAP_CHARS = 800
OPENING_CHARS = 2_000
MIN_SPLIT_CHARS = 2_000
MAX_OCR_PAGES = 30
MAX_REVIEWED = 60  # the most names given a second look

PROMPT = """You identify who signed a public comment on a proposed government rule. You are given the whole document, or one part of a long one. List every signatory of THIS comment that appears in the text you are asked to read.

A signatory is a person or organization the document presents as signing, joining or endorsing the comment itself: in a signature block, a sign-on or "undersigned" list, a petition roster, or an opening that says who is submitting it (for example "A, B and C submit these comments").

Not signatories: anyone merely mentioned, quoted, thanked or cited; authors in footnotes, bibliographies or attached reports and articles; addressees and cc lines; agency officials the comment is addressed to; signers of other letters reproduced as exhibits; an organization's members, partners or clients who are not listed as signing.

A citation to somebody else's comment, brief or report ("See A, B and Other Organizations, Comment on ...", "Brief of C et al. as Amici Curiae") names its authors, not signatories of this one.

A comment may carry attachments ("--- ATTACHMENT ---" separates files). Court filings, orders, declarations, prior testimony, reports and other exhibits supplied as supporting material have their own parties, attorneys and authors. None of them signed this comment.

One entry per signatory:
- Job title, department, employer, address, credentials and contact lines belong to the person above or beside them. They are never separate entries.
- On a coalition letter signed by organizations, each organization is one entry (kind "organization"); put the person signing for it in "representative", not in an entry of their own.
- When several people sign for one and the same organization, list each person (kind "person") and do not list the organization.
- One person signing for one organization is one entry, never two.
- "Jane and John Doe" is two people, "Jane Doe" and "John Doe": give each the shared surname.
- A description of the group is not a signatory: "12 professors and researchers", "the undersigned organizations", "Attorneys General of Ohio, Iowa and Utah". List the individual names instead, and put any number in "stated_total".
- An official signing for a state, city, agency or office is one entry, the official (kind "person", with that body as affiliation). Do not also list the body.
- Someone submitting on behalf of one of the listed organizations is that organization's "representative", not an extra entry.
- An abbreviation and the full name ("NWA", "National Widget Alliance") are one signatory. List it once, under the full name.
- "/s/", signature lines and underscores are not names.
- A single author is still one entry. An anonymous or unsigned comment has none.
- In a long list, include every single name. Never summarize, sample or stop early.

Copy names exactly as written. "affiliation" is everything given under or beside the name to say who they are (title, organization, institution, state or place), as written, or empty.

"stated_total" is the number of signatories only if the document itself says how many signed THIS comment (for example "the undersigned 42 organizations", "and 1,200 others"). Membership sizes and counts of people represented are not signatory counts. Otherwise 0. "stated_total_quote" is the exact sentence or phrase containing that number, or empty.

"list_continues" is true only if the text ends in the middle of a list of signatories."""


class Signer(BaseModel):
    name: str
    kind: Literal["person", "organization"]
    affiliation: str
    representative: str


class Extraction(BaseModel):
    signers: List[Signer]
    stated_total: int
    stated_total_quote: str
    list_continues: bool


# --- Text extraction ---------------------------------------------------------------------------

def _is_unreadable(text: str) -> bool:
    """A PDF font without a usable character map extracts as control bytes, not words."""
    if not text.strip():
        return True
    control = sum(1 for c in text if (ord(c) < 32 and c not in "\t\n\r") or ord(c) == 127)
    return control / len(text) > 0.02


def _complete(model: str, messages: list, **kwargs):
    import litellm
    litellm.drop_params = True  # some models reject temperature
    litellm.suppress_debug_info = True  # keep stdout to the one number
    return litellm.completion(model=model, messages=messages, temperature=0.0, num_retries=4, **kwargs)


def _ocr_page(page, model: str) -> str:
    image = base64.b64encode(page.get_pixmap(dpi=200).tobytes("png")).decode()
    reply = _complete(model, [{"role": "user", "content": [
        {"type": "text", "text": "Transcribe all text on this page, including typed names under signatures and "
                                 "names shown in logos. Return only the text. Return nothing if there is none."},
        {"type": "image_url", "image_url": {"url": f"data:image/png;base64,{image}"}},
    ]}])
    return (reply.choices[0].message.content or "").strip()


def _read_pdf(path: str, model: str) -> str:
    import fitz

    with fitz.open(path) as doc:
        pages = [page.get_text() for page in doc]
        # Scanned signature pages have ink but no text, and are exactly the pages that matter here.
        scanned = [
            i for i, page in enumerate(doc)
            if (len(pages[i].strip()) < 100 or _is_unreadable(pages[i]))
            and (page.get_image_info() or page.get_drawings())
        ]
        if len(scanned) > MAX_OCR_PAGES:
            logger.warning("%d scanned pages; reading the first 5 and last %d only",
                           len(scanned), MAX_OCR_PAGES - 5)
            scanned = scanned[:5] + scanned[-(MAX_OCR_PAGES - 5):]
        for i in scanned:
            text = _ocr_page(doc[i], model)
            if text or _is_unreadable(pages[i]):
                pages[i] = text
    return "\n".join(pages)


def _read_docx(path: str) -> str:
    """Body text in document order, including tables and text boxes, where signatures often sit."""
    import docx
    from docx.oxml.ns import qn

    paragraph, table, row, cell = qn("w:p"), qn("w:tbl"), qn("w:tr"), qn("w:tc")
    text_tag, tab, breaks = qn("w:t"), qn("w:tab"), (qn("w:br"), qn("w:cr"))
    fallback = "{http://schemas.openxmlformats.org/markup-compatibility/2006}Fallback"

    def inline(element, nested):
        out = []
        for child in element:
            if child.tag == fallback:  # a second copy of a text box for old Word versions
                continue
            if child.tag == text_tag:
                out.append(child.text or "")
            elif child.tag == tab:
                out.append("\t")
            elif child.tag in breaks:
                out.append("\n")
            elif child.tag in (paragraph, table):  # inside a text box
                nested.extend(block(child))
            else:
                out.append(inline(child, nested))
        return "".join(out)

    def block(element):
        if element.tag == fallback:
            return []
        if element.tag == paragraph:
            nested = []
            return [inline(element, nested)] + nested
        if element.tag == table:
            lines = []
            for tr in element.iter(row):
                cells = []
                for tc in tr.findall(cell):
                    cells.append("\n".join(line for child in tc for line in block(child)).strip())
                lines.append(" | ".join(c for c in cells if c))
            return lines
        return [line for child in element for line in block(child)]

    return "\n".join(block(docx.Document(path).element.body))


def _decode(data: bytes) -> str:
    if data.startswith((b"\xff\xfe", b"\xfe\xff")):
        return data.decode("utf-16")
    try:
        return data.decode("utf-8-sig")
    except UnicodeDecodeError:
        return data.decode("cp1252", errors="replace")


def extract_text(path: str, model: str = DEFAULT_MODEL) -> str:
    """Text of a .pdf, .docx or plain-text file ('-' reads standard input)."""
    if path == "-":
        return _decode(sys.stdin.buffer.read())
    extension = os.path.splitext(path)[1].lower()
    if extension == ".pdf":
        return _read_pdf(path, model)
    if extension == ".docx":
        return _read_docx(path)
    if extension == ".doc":
        raise ValueError("legacy .doc is not supported; save it as .docx or PDF")
    with open(path, "rb") as handle:
        data = handle.read()
    if b"\x00" in data and not data.startswith((b"\xff\xfe", b"\xfe\xff")):
        raise ValueError(f"{path} looks like a binary file, not text")
    return _decode(data)


# --- Signatory extraction ----------------------------------------------------------------------

def _split(text: str, size: int, overlap: int) -> List[str]:
    """Parts of at most `size` characters, broken at line ends, each repeating the previous tail."""
    parts, start = [], 0
    while True:
        end = start + size
        if end >= len(text):
            parts.append(text[start:])
            return parts
        newline = text.rfind("\n", start + size // 2, end)
        if newline != -1:
            end = newline + 1
        parts.append(text[start:end])
        start = end - overlap
        newline = text.find("\n", start, end)
        if newline != -1 and newline + 1 < end:
            start = newline + 1


def _ask(part: str, context: str, model: str) -> List[Extraction]:
    """One model call; a part whose reply is cut off is halved and asked again."""
    reply = _complete(
        model,
        [{"role": "system", "content": PROMPT},
         {"role": "user", "content": f"{context}Text to read:\n<document>\n{part}\n</document>"}],
        response_format=Extraction,
    )
    choice = reply.choices[0]
    if choice.finish_reason == "length":
        if len(part) < MIN_SPLIT_CHARS:
            raise RuntimeError("model reply was cut off; try a model with a larger output limit")
        halves = _split(part, len(part) * 3 // 5, len(part) // 20)
        return [result for half in halves for result in _ask(half, context, model)]
    return [Extraction.model_validate(json.loads(choice.message.content))]


def _extract(text: str, model: str, note: str = "") -> List[Extraction]:
    if len(text) <= SINGLE_PASS_CHARS:
        return _ask(text, note, model)
    results = []
    for number, part in enumerate(_split(text, CHUNK_CHARS, OVERLAP_CHARS)):
        context = ""
        if number:
            context = ("This is a later part of a long document. Its opening is shown for context only; "
                       f"do not list names from it.\n<opening>\n{text[:OPENING_CHARS]}\n</opening>\n")
            if results[-1].list_continues:
                context += "The previous part ended in the middle of a list of signatories.\n"
            context += "\n"
        results += _ask(part, note + context, model)
    return results


REVIEW_PROMPT = """A long public comment on a proposed government rule was read in parts, which can pick up names from attached exhibits. You are given the comment's opening and numbered candidate signatories, each with the text around it.

Give every candidate one role:
- "signatory": signed or joined this comment. Anyone named in its opening, signature block or sign-on list is a signatory.
- "exhibit": appears only in attached supporting material (a party, attorney, judge or agency in a court filing; a declarant; an author of a report).
- "mentioned": only cited, quoted, discussed or addressed, including anyone named only in a footnote or citation as an author of a brief, report or comment.
When in doubt, "signatory"."""


class Role(BaseModel):
    number: int
    role: Literal["signatory", "exhibit", "mentioned"]


class Review(BaseModel):
    roles: List[Role]


def _review(signers: List[Signer], text: str, model: str) -> List[Signer]:
    """Second look for long documents, where a part read alone may not reveal it is an exhibit."""
    entries = []
    for number, signer in enumerate(signers, 1):
        pattern = r"\s+".join(map(re.escape, signer.name.split()))
        found = [m.start() for m in re.finditer(pattern, text)]
        around = [f"[{at * 100 // len(text)}% through] {text[max(0, at - 300):at + 200]}"
                  for at in sorted(set(found[:1] + found[-1:]))]
        entries.append(f"### {number}. {signer.name}\n" + "\n...\n".join(around))
    reply = _complete(
        model,
        [{"role": "system", "content": REVIEW_PROMPT},
         {"role": "user", "content": f"<opening>\n{text[:4000]}\n</opening>\n\n" + "\n\n".join(entries)}],
        response_format=Review,
    )
    roles = Review.model_validate(json.loads(reply.choices[0].message.content)).roles
    rejected = {r.number for r in roles if r.role != "signatory"}
    return [s for number, s in enumerate(signers, 1) if number not in rejected]


# --- Checking and counting ---------------------------------------------------------------------

_HONORIFICS = re.compile(
    r"\b(?:dr|mr|mrs|ms|mx|prof|professor|rev|hon|honorable|the honorable|sen|senator|rep|representative|"
    r"ph\.?\s?d|j\.?\s?d|m\.?\s?d|esq|esquire|mph|mpp|mpa|mba|ll\.?m)\b\.?"
)


def _normalize(value: str) -> str:
    value = unicodedata.normalize("NFKC", value).lower()
    value = value.replace("’", "'").replace("&", " and ")
    return " ".join(re.sub(r"[^\w']+", " ", value).split())


# "12 professors and researchers" or "the undersigned States" describes the signers; it is not
# one of them. Names such as "1000 Friends of Oregon" have no such group noun after the number.
_GROUP_DESCRIPTION = re.compile(
    r"\bundersigned\b|^(?:the )?\d[\d ]* (?:[\w']+ ){0,6}?"
    r"(?:scholars|analysts|scientists|economists|professors|researchers|organizations|organisations|"
    r"signatories|individuals|members|states|attorneys|firms|groups|investors)\b"
    r"|^(?:and )?(?:other|additional) (?:[\w']+ ){0,4}?(?:organizations|organisations|groups|signatories)$"
)


_OFFICE_TITLE = re.compile(r"^(?:the )?(?:office of the )?attorneys? general(?: (?:of|for)\b|$)")

_STATES = {name.lower(): code for code, name in (pair.split(":") for pair in (
    "AL:Alabama,AK:Alaska,AZ:Arizona,AR:Arkansas,CA:California,CO:Colorado,CT:Connecticut,DE:Delaware,"
    "DC:District of Columbia,FL:Florida,GA:Georgia,HI:Hawaii,ID:Idaho,IL:Illinois,IN:Indiana,IA:Iowa,KS:Kansas,"
    "KY:Kentucky,LA:Louisiana,ME:Maine,MD:Maryland,MA:Massachusetts,MI:Michigan,MN:Minnesota,MS:Mississippi,"
    "MO:Missouri,MT:Montana,NE:Nebraska,NV:Nevada,NH:New Hampshire,NJ:New Jersey,NM:New Mexico,NY:New York,"
    "NC:North Carolina,ND:North Dakota,OH:Ohio,OK:Oklahoma,OR:Oregon,PA:Pennsylvania,PR:Puerto Rico,"
    "RI:Rhode Island,SC:South Carolina,SD:South Dakota,TN:Tennessee,TX:Texas,UT:Utah,VT:Vermont,VA:Virginia,"
    "WA:Washington,WV:West Virginia,WI:Wisconsin,WY:Wyoming").split(","))}
_LOCAL_GOVERNMENT = re.compile(r"\b(?:city|county|town|township|village|borough) of\b")


def _name_key(signer: Signer) -> str:
    name = unicodedata.normalize("NFKC", signer.name).lower()
    if signer.kind == "person":
        name = _HONORIFICS.sub(" ", name)
    else:
        name = re.sub(r"\([^)]*\)", " ", name)  # "Center for Widget Policy (CWP)"
        name = re.sub(r",? (?:inc|llc|llp|ltd|incorporated)\b\.?\s*$", "", name.strip())
    key = _normalize(name)
    return key[4:] if key.startswith("the ") else key


def _state(value: str) -> str:
    """"IL" for "Illinois" or "IL", else empty."""
    value = value.strip(" .")
    return value if value in _STATES.values() else _STATES.get(value.lower(), "")


def _split_state(signer: Signer) -> tuple:
    """("city of chicago", "IL") for "City of Chicago, Illinois", or for "City of Chicago" with that affiliation."""
    name, comma, last = signer.name.rpartition(",")
    if comma and _state(last):
        return _name_key(signer.model_copy(update={"name": name})), _state(last)
    return _name_key(signer), _state(signer.affiliation)


def _merge_places(signers: List[Signer]) -> List[Signer]:
    """Drop repeats of an organization written with and without its state."""
    split = [_split_state(s) if s.kind == "organization" else ("", "") for s in signers]
    kept, seen = [], set()
    for signer, (name, state) in zip(signers, split):
        if name and not state and _LOCAL_GOVERNMENT.search(name):
            # "City of Chicago" is "City of Chicago, Illinois" if that is the only Chicago listed.
            states = {other for same, other in split if same == name and other}
            state = states.pop() if len(states) == 1 else ""
        if name and state:
            if (name, state) in seen:
                continue
            seen.add((name, state))
        kept.append(signer)
    return kept


def _middle_initials(key: str):
    """("jane doe", {"q"}) for "jane q doe", so the initial's absence can be ignored."""
    words = key.split()
    middle = {w for w in words[1:-1] if len(w) == 1}
    return " ".join(w for i, w in enumerate(words) if not (0 < i < len(words) - 1 and len(w) == 1)), middle


def _acronym(key: str) -> str:
    return "".join(w[0] for w in key.split() if w not in {"of", "the", "and", "for", "on", "in"})


def _complete_shared_surnames(signers: List[Signer], text: str) -> List[Signer]:
    """"Jane and John Doe" sometimes comes back as "John" alone."""
    out = []
    for signer in signers:
        first = signer.name.strip()
        if signer.kind == "person" and re.fullmatch(r"[^\W\d_]+", first):
            match = re.search(rf"(?:\band|&)\s+{re.escape(first)}\s+([A-Z][\w'’-]+)", text)
            if match:
                signer = signer.model_copy(update={"name": f"{first} {match[1]}"})
        out.append(signer)
    return out


def _drop_headings(signers: List[Signer]) -> List[Signer]:
    """Remove group descriptions, and headings that run several signers' names together."""
    keys = [_name_key(s) for s in signers]
    kept = []
    for signer, key in zip(signers, keys):
        if _GROUP_DESCRIPTION.search(key):
            continue
        # "Attorney General of Ohio" is a title; drop it when the officials themselves are named.
        if _OFFICE_TITLE.search(key) and sum(not _OFFICE_TITLE.search(k) for k in keys) >= 2:
            continue
        named_inside = {other for other in keys if other and other != key and f" {other} " in f" {key} "}
        if len(named_inside) >= 3:
            continue
        kept.append(signer)
    return kept


def _appears(name: str, haystack: str, words: set) -> bool:
    """True if the name is in the document, allowing for columns that split it across lines."""
    normalized = _normalize(name)
    if not normalized:
        return False
    if normalized in haystack:
        return True
    significant = [w for w in normalized.split() if len(w) > 1]
    return bool(significant) and all(w in words for w in significant)


def _merge(signers: List[Signer]) -> List[Signer]:
    """Drop repeats: overlapping parts, a list reprinted in an appendix, a representative listed twice."""
    by_name = {}
    merged = []
    for signer in signers:
        key = _name_key(signer)
        if not key:
            continue
        place = set(_normalize(signer.affiliation).split()) - {"of", "the", "and", "for"}
        base, initials = _middle_initials(key) if signer.kind == "person" else (key, set())
        # The same name at two unrelated places is two people (common in petitions).
        matches = by_name.setdefault((signer.kind, base), [])
        if any((not place or not other or place & other) and (not initials or not theirs or initials == theirs)
               for other, theirs in matches):
            continue
        matches.append((place, initials))
        merged.append(signer)

    # A list that gives "National Widget Alliance" and a heading that says "NWA" name one signer.
    spelled_out = {_acronym(_name_key(s)) for s in merged if s.kind == "organization" and " " in _name_key(s)}
    merged = [
        s for s in merged
        if not (s.kind == "organization" and s.name.strip().isupper() and _name_key(s) in spelled_out)
    ]

    return _resolve_organizations(_merge_places(merged))


def _person(name: str, affiliation: str = "") -> Signer:
    return Signer(name=name, kind="person", affiliation=affiliation, representative="")


def _base_name(signer: Signer) -> str:
    return _middle_initials(_name_key(signer))[0]


def _signs_for(person: Signer, organization: Signer) -> bool:
    representative = organization.representative.split(",")[0]
    if representative.strip() and _base_name(person) == _base_name(_person(representative)):
        return True
    return f" {_name_key(organization)} " in f" {_normalize(person.affiliation)} "


def _resolve_organizations(signers: List[Signer]) -> List[Signer]:
    """A person signing for a listed organization is the same signature, counted once.

    The exception is a lone organization signed by two or more of its own people: they are the
    signatories and the organization is their letterhead.
    """
    organizations = [s for s in signers if s.kind == "organization"]
    if len(organizations) == 1:
        organization = organizations[0]
        staff = [s for s in signers if s.kind == "person" and _signs_for(s, organization)]
        representative = organization.representative.split(",")[0].strip()
        if staff and representative and _base_name(_person(representative)) not in map(_base_name, staff):
            staff.append(_person(representative, organization.name))
            signers = signers + staff[-1:]
        if len(staff) >= 2:
            return [s for s in signers if s is not organization]
    return [
        s for s in signers
        if s.kind == "organization" or not any(_signs_for(s, o) for o in organizations)
    ]


_SMALL_NUMBERS = {word: value for value, word in enumerate(
    "zero one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen "
    "sixteen seventeen eighteen nineteen".split())}
_TENS = {word: value * 10 for value, word in enumerate(
    "twenty thirty forty fifty sixty seventy eighty ninety".split(), 2)}


def _numbers(text: str) -> List[tuple]:
    """(value, the two words after it) for each number: "42", "1,200", "forty-two", "one hundred and six"."""
    words = re.findall(r"\d+(?:,\d{3})+(?!\d)|\w+", text.lower())
    found, i = [], 0
    while i < len(words):
        if words[i][0].isdigit():
            digits = words[i].replace(",", "")
            i += 1
            if digits.isdecimal():
                found.append((int(digits), words[i:i + 2]))
            continue
        value, start = 0, i
        while i < len(words):
            if words[i] in _SMALL_NUMBERS:
                value += _SMALL_NUMBERS[words[i]]
            elif words[i] in _TENS:
                value += _TENS[words[i]]
            elif words[i] == "hundred" and value:
                value *= 100
            elif not (words[i] == "and" and words[i - 1] == "hundred" and i > start
                      and words[i + 1:i + 2] and (words[i + 1] in _SMALL_NUMBERS or words[i + 1] in _TENS)):
                break
            i += 1
        if i > start:
            found.append((value, words[i:i + 2]))
        else:
            i += 1
    return found


def _stated_total(results: List[Extraction], haystack: str, signers: List[Signer]) -> int:
    """The largest total the letter states about itself, ignoring any the text does not support."""
    totals = [0]
    for result in results:
        quote = _normalize(result.stated_total_quote)
        if result.stated_total <= 1 or not quote or quote not in haystack:
            continue
        following = [after for value, after in _numbers(result.stated_total_quote) if value == result.stated_total]
        if not following:
            continue
        total = result.stated_total
        if any({"other", "others", "additional"} & set(after) for after in following):
            # "A, B and 40 others" is 42: the number leaves out the names beside it.
            total += sum(f" {_normalize(s.name)} " in f" {quote} " for s in signers)
        totals.append(total)
    return max(totals)


def find_signers(text: str, model: str = DEFAULT_MODEL, submitter: str = "", organization: str = ""):
    """(count, signatories): the count as printed, and the signatories it was based on."""
    if not text or not text.strip():
        raise ValueError("no text to read")
    # Context for the model, not part of the document: a name appearing only here is not counted.
    fields = [f"{label}: {value}" for label, value in
              (("Submitter", submitter), ("Organization", organization)) if isinstance(value, str) and value.strip()]
    note = ("Who uploaded it, from the submission form. Others may have signed too:\n"
            + "\n".join(fields) + "\n\n") if fields else ""
    results = _extract(text, model, note)
    haystack = _normalize(text)
    words = set(haystack.split())
    found = [s for result in results for s in result.signers]
    grounded = [s for s in found if _appears(s.name, haystack, words)]
    for signer in found:
        if signer not in grounded:
            logger.info("ignored a name that is not in the document: %s", signer.name)
    signers = _merge(_drop_headings(_complete_shared_surnames(grounded, text)))
    if len(text) > SINGLE_PASS_CHARS and len(signers) >= 2:
        doubtful = signers
        if len(signers) > MAX_REVIEWED:
            # In a long roster, only the odd kind out (say, a few organizations among scholars).
            persons = [s for s in signers if s.kind == "person"]
            others = [s for s in signers if s.kind == "organization"]
            doubtful = min(persons, others, key=len)
        if 0 < len(doubtful) <= MAX_REVIEWED:
            kept = _review(doubtful, text, model)
            signers = [s for s in signers if s not in doubtful or s in kept]
    # A letter can state more signers than it prints (the list is elsewhere, or "and 500 others").
    total = max(len(signers), _stated_total(results, haystack, signers))
    return (total if total >= 2 else 0), signers


def count_cosigners(text: str, model: str = DEFAULT_MODEL) -> int:
    """0 for a single-author or unsigned comment, else the number of signatories."""
    return find_signers(text, model)[0]


# --- Handling input as the pipeline and verify_stances.py do ------------------------------------

# verify_stances.py shows its model only the start and end of very long comments.
_PIPELINE_HEAD_CHARS = 15_000
_PIPELINE_TAIL_CHARS = 45_000


def truncate_like_pipeline(text: str) -> str:
    if len(text) <= _PIPELINE_HEAD_CHARS + _PIPELINE_TAIL_CHARS:
        return text
    return (text[:_PIPELINE_HEAD_CHARS] + "\n\n[...TRUNCATED FOR LENGTH...]\n\n"
            + text[-_PIPELINE_TAIL_CHARS:])


def pipeline_text(body: str = "", attachments=()) -> str:
    """One comment's `text` as pipeline.py assembles it, from its body and local attachment files.

    Uses the repository's attachment_utils.py: one format per document (.docx before .pdf), and
    Word tables after the paragraphs.
    """
    from attachment_utils import extract_text_from_file, group_attachments

    parts = []
    for group in group_attachments([(path, os.path.basename(path)) for path in attachments]):
        for path, _ in group:
            is_image = os.path.splitext(path)[1].lower() in {".png", ".jpg", ".jpeg", ".gif", ".webp"}
            text = extract_text_from_file(path, use_gemini=is_image)
            if text and text.strip():
                parts.append(text.strip())
                break
        else:
            logger.warning("no text from %s", ", ".join(name for _, name in group))
    attached = "\n\n--- ATTACHMENT ---\n\n".join(parts)
    body = body.strip()
    if body and attached:
        return f"{body}\n\n--- ATTACHMENT CONTENT ---\n{attached}"
    return body or attached


def _passes_screen(text: str, patterns: list) -> bool:
    """verify_stances.py's screen: a configured phrase, or a short line that appears twice."""
    if any(pattern.search(text) for pattern in patterns):
        return True
    lines = [re.sub(r"[ \t]+", " ", line).strip().lower() for line in text.splitlines()]
    counts = Counter(line for line in lines if 4 <= len(line) <= 60 and not line.isdigit())
    return any(count >= 2 for count in counts.values())


def annotate_comments(comments: list, config: dict = None, model: str = None, max_workers: int = None,
                      full_text: bool = False, form_fields: bool = False) -> list:
    """Count co-signers for pipeline comment records, in place, in place of verify_stances.py's step.

    `config` is the `second_pass` section of analyzer_config.yaml. As there, only comments passing
    the screen are checked, and nothing happens if it has no `cosigner_span`. Without a config every
    comment is checked. Each checked record's `analysis` gets the same fields, where
    `cosigner_count` is 1 for a single author. `full_text` reads long comments whole instead of
    truncating them. Unlike verify_stances.py, a comment whose call fails is left unchecked, and the
    submitter and organization fields are sent only with `form_fields`: on the hand-coded letters they
    led the model to miss a co-author.
    """
    settings = config or {}
    patterns = None
    if config is not None:
        span = config.get("cosigner_span")
        if span is None:
            return comments
        patterns = [re.compile(p, re.IGNORECASE) for p in span.get("trigger_patterns", [])]
    model = model or settings.get("model") or DEFAULT_MODEL

    pending = []
    for comment in comments:
        analysis = comment.get("analysis")
        if not isinstance(analysis, dict) or not analysis or analysis.get("cosigner_checked"):
            continue
        text = comment.get("text")
        if not isinstance(text, str) or not text.strip():
            continue
        if patterns is None or _passes_screen(text, patterns):
            pending.append(comment)

    def check(comment):
        text = comment["text"] if full_text else truncate_like_pipeline(comment["text"])
        if not form_fields:
            return find_signers(text, model)
        return find_signers(text, model, comment.get("submitter"), comment.get("organization"))

    with ThreadPoolExecutor(max_workers or settings.get("max_workers", 8)) as pool:
        futures = {pool.submit(check, comment): comment for comment in pending}
        for future in as_completed(futures):
            comment = futures[future]
            try:
                count, signers = future.result()
            except Exception as error:
                logger.warning("%s: not counted: %s", comment.get("id"), error)
                continue
            comment["analysis"].update(
                cosigner_checked=True,
                cosigner_has_flag=count >= 2,
                cosigner_names=[s.name for s in signers] if count >= 2 else [],
                cosigner_count=max(count, 1),
                cosigner_reasoning=f"count_cosigners.py listed {len(signers)} signatories",
            )
    logger.info("checked %d comments for co-signers", len(pending))
    return comments


def _annotate_parquet(args, model) -> None:
    import pandas as pd
    import yaml

    with open(args.config, encoding="utf-8") as handle:
        config = (yaml.safe_load(handle) or {}).get("second_pass", {})
    comments = pd.read_parquet(args.parquet).to_dict("records")
    annotate_comments(comments, config, model=model, full_text=args.full_text, form_fields=args.form_fields)
    pd.DataFrame(comments).to_parquet(args.output, index=False)


def main() -> int:
    parser = argparse.ArgumentParser(description="Print the best guess at a comment's number of co-signers.")
    parser.add_argument("paths", nargs="*", metavar="path",
                        help="a .pdf, .docx or text file, or - for standard input; "
                             "with --pipeline, one comment's attachment files")
    parser.add_argument("--model", help=f"any LiteLLM model name (default: $COSIGNER_MODEL or {DEFAULT_MODEL})")
    group = parser.add_argument_group("pipeline-compatible input (optional)")
    group.add_argument("--pipeline", action="store_true",
                       help="assemble and truncate the text as pipeline.py and verify_stances.py do")
    group.add_argument("--body", help="with --pipeline: a text file holding the comment body")
    group.add_argument("--submitter", default="", help="with --pipeline: the submitter field")
    group.add_argument("--organization", default="", help="with --pipeline: the organization field")
    group.add_argument("--parquet", help="count the comments in a pipeline parquet file; needs --config and --output")
    group.add_argument("--config", help="with --parquet: the regulation's analyzer_config.yaml")
    group.add_argument("--output", help="with --parquet: where to write the annotated parquet")
    group.add_argument("--full-text", action="store_true", help="do not truncate long comments")
    group.add_argument("--form-fields", action="store_true",
                       help="with --parquet: also show the model the submitter and organization fields")
    args = parser.parse_args()

    if args.parquet:
        if args.paths or not (args.config and args.output):
            parser.error("--parquet needs --config and --output, and no file paths")
    elif args.pipeline:
        if not (args.paths or args.body):
            parser.error("--pipeline needs attachment files, --body, or both")
    elif len(args.paths) != 1:
        parser.error("give exactly one file, or - for standard input")

    logging.basicConfig(level=logging.WARNING, format="%(levelname)s: %(message)s", stream=sys.stderr)
    try:
        from dotenv import load_dotenv
        load_dotenv()
    except ImportError:
        pass
    model = args.model or os.getenv("COSIGNER_MODEL") or DEFAULT_MODEL

    try:
        if args.parquet:
            _annotate_parquet(args, model)
        elif args.pipeline:
            body = extract_text(args.body, model) if args.body else ""
            text = pipeline_text(body, args.paths)
            if not args.full_text:
                text = truncate_like_pipeline(text)
            print(find_signers(text, model, args.submitter, args.organization)[0])
        else:
            print(count_cosigners(extract_text(args.paths[0], model), model))
    except Exception as error:  # nothing on stdout, so a failure is never mistaken for a count
        print(f"error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
