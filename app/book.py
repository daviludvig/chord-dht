"""The book as paragraphs, and each paragraph as search terms."""

import hashlib
import re
import unicodedata

HEADING = re.compile(r"(Letter|Chapter) \d+")
NOT_WORD = re.compile(r"[^a-z0-9]+")
MIN_PARAGRAPH_CHARS = 81
MIN_TERM_CHARS = 3

STOP_WORDS = frozenset("""
    about above after again against all also although among and any are
    because been before being below between both but can could did does
    doing down during each even ever every few for from further had has have
    having her here hers herself him himself his how however into its itself
    just may might more most much must myself never nor not now off once only
    other ought our ours ourselves out over own same shall she should since
    some still such than that the their theirs them themselves then there
    these they this those though through thus too under until upon very was
    were what when where whether which while who whom whose why will with
    within without would yet you your yours yourself yourselves
""".split())


def paragraphs(text: str) -> list[dict]:
    """Every paragraph of the book longer than 80 characters, with its section."""
    lines = text.splitlines()
    start = next(i for i, line in enumerate(lines) if line.startswith("*** START"))
    end = next(i for i, line in enumerate(lines) if line.startswith("*** END"))

    result = []
    section = None  # None until the first heading: skips the title and the contents
    number = 0
    block = []

    def close_block():
        nonlocal number
        if section is not None and block:
            joined = " ".join(block)
            if len(joined) >= MIN_PARAGRAPH_CHARS:
                number += 1
                result.append({"section": section, "paragraph": number, "text": joined})
        block.clear()

    for line in lines[start + 1:end]:
        if HEADING.fullmatch(line):  # the contents lists the headings indented, so they never match
            close_block()
            section = line
            number = 0
        elif line.strip():
            block.append(line.strip())
        else:
            close_block()
    close_block()
    return result


def doc_id(text: str) -> str:
    return hashlib.sha1(text.encode("utf-8")).hexdigest()[:12]


def terms(text: str) -> set[str]:
    decomposed = unicodedata.normalize("NFKD", text)
    plain = "".join(c for c in decomposed if not unicodedata.combining(c)).lower()
    return {w for w in NOT_WORD.split(plain) if len(w) >= MIN_TERM_CHARS and w not in STOP_WORDS}
