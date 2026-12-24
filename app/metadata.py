"""ISBN/barcode normalization and book metadata lookup.

Metadata comes from two sources, merged:
  - Google Books: rich title/author/description/cover data.
  - Open Library: the *work* key, which groups every edition of a book
    (hardcover, paperback, special edition, ...) under one identity.

When Open Library has no work key we fall back to a normalized
title+author key (norm_key) so editions still cluster together.
"""

import functools
import re

import requests

from . import config

GOOGLE_VOLUMES_URL = "https://www.googleapis.com/books/v1/volumes"
OPENLIBRARY_ISBN_URL = "https://openlibrary.org/isbn/{isbn}.json"
OPENLIBRARY_SEARCH_URL = "https://openlibrary.org/search.json"
OPENLIBRARY_BASE = "https://openlibrary.org"

FORMATS = ["hardcover", "paperback", "mass market", "special edition", "ebook", "audiobook", "other"]

# canonical shelf genres for the virtual bookshelf. An edition's genre is
# free text in the store, but everything we derive from external metadata
# collapses into one of these.
GENRES = [
    "fantasy", "science fiction", "horror", "mystery", "thriller", "romance",
    "historical fiction", "literary fiction", "classics", "young adult",
    "children's", "comics", "poetry", "biography", "history", "science",
    "nature", "philosophy", "religion", "self-help", "business", "cooking",
    "art", "travel", "humor", "true crime", "essays", "nonfiction", "fiction",
]

# regex → genre. One tag is one vote, for the first of these it matches, so
# specific genres come before the generic words they contain ("science
# fiction" before "science", "historical fiction" before "history", ...).
_GENRE_RULES = [
    (r"science.fiction|science.fantasy|sci-?\s?fi\b|litrpg|space opera|cyberpunk|dystopia|alien invasion|extraterrestrial",
     "science fiction"),
    (r"historical fiction|^historical$", "historical fiction"),
    (r"true crime", "true crime"),
    (r"graphic novel|comic|manga", "comics"),
    (r"young.adult|\bya\b|teen(age)? fiction", "young adult"),
    (r"juvenile (?!del|just|det)|children'?s\b|^children:", "children's"),
    (r"romantasy|fantasy|magic(?!al realism)|dragon|wizard|fairy tale", "fantasy"),
    (r"horror|ghost stories|vampire|zombie|occult", "horror"),
    (r"detective|mystery|\bcrime\b|whodunit|noir", "mystery"),
    (r"thriller|suspense|espionage|spy stories", "thriller"),
    (r"romance|love stories|erotica", "romance"),
    (r"\bliterary\b(?! collections)|bildungsroman|magical realism", "literary fiction"),
    (r"\bclassics?\b", "classics"),
    (r"poetry|poems", "poetry"),
    (r"biograph|memoir", "biography"),
    (r"self-help|self help|self improvement|personal growth", "self-help"),
    (r"cook", "cooking"),
    (r"humor|humour|comedy|jokes", "humor"),
    (r"essay|literary collections", "essays"),
    (r"nature|natural history|environment|wildlife", "nature"),
    (r"philosoph", "philosophy"),
    (r"religio|spiritual|theology|bible", "religion"),
    (r"business|econom|entrepreneur|management|finance", "business"),
    (r"\barts?\b|painting|photograph|architecture", "art"),
    (r"(?<!time )travel", "travel"),
    (r"history", "history"),
    (r"science|mathematics|physics|astronomy", "science"),
]

_GENRE_PATTERNS = [(re.compile(pattern), genre) for pattern, genre in _GENRE_RULES]

# says nothing a shelf could use: only kept when no catalog knows better
VAGUE_GENRES = ("fiction", "nonfiction")

_FICTION = {"science fiction", "historical fiction", "comics", "young adult", "children's", "fantasy", "horror",
            "mystery", "thriller", "romance", "literary fiction", "classics", "humor"}
# bookkeeping some Open Library tags carry, not what a book is about
_NOT_A_GENRE = re.compile(r"^(series|serie|award|universe|form|nyt:(?!young)|reading level)\b|award winner|in fiction$")


def _tag_genre(tag: str) -> str | None:
    """The genre one tag votes for. "Fiction / Romance / Fantasy" and
    "Fiction, romance, fantasy" both name the genre first and its flavour
    after, so the first part that means anything decides."""
    tag = tag.lower().strip().removeprefix("genre:")
    if _NOT_A_GENRE.search(tag):
        return None
    shelved = re.match(r"fiction\s*[/,]\s*(.+)", tag)
    parts = re.split(r"\s*[/,]\s*", shelved[1]) if shelved else re.split(r"\s*/\s*", tag)
    for part in parts:
        if shelved and part.startswith("historical"):
            return "historical fiction"
        for pattern, genre in _GENRE_PATTERNS:
            if pattern.search(part):
                return genre
    return None


def normalize_genre(tags: list[str] | None) -> str | None:
    """Collapse the categories or subjects a catalog lists into one genre.

    Each tag votes; in a tie a classic is a classic, else the genre that
    comes first in the rules wins. Who a book is for beats what it is about
    when a good share of the tags say so: a children's fantasy is a
    children's book, a classic with one school edition is not. Libraries
    call young adult books juvenile too, so a few young adult tags
    settle which of the two it is. A novel's subjects ("History", "Art") don't
    make it nonfiction. Falls back to plain fiction/nonfiction, else None
    (= this catalog doesn't know)."""
    tags = [str(t) for t in tags or [] if t]
    votes = [g for t in tags if (g := _tag_genre(t))]
    joined = " ".join(tags).lower()
    nonfiction = bool(re.search(r"non-?\s?fiction", joined))
    fiction = "fiction" in re.sub(r"non-?\s?fiction", "", joined)
    if fiction:
        votes = [g for g in votes if g in _FICTION] or votes
    adults, children = votes.count("young adult"), votes.count("children's")
    if max(adults, children) >= 2 and adults + children >= len(votes) / 4:
        return "young adult" if adults * 5 >= children else "children's"
    if votes:
        return max((genre for _, genre in _GENRE_RULES), key=lambda g: (votes.count(g), g == "classics"))
    return "nonfiction" if nonfiction else "fiction" if fiction else None


# --------------------------------------------------------------------------
# barcode / ISBN handling
# --------------------------------------------------------------------------

def _digits(code: str) -> str:
    return re.sub(r"[^0-9Xx]", "", code or "").upper()


def _isbn10_valid(code: str) -> bool:
    if not re.fullmatch(r"\d{9}[\dX]", code):
        return False
    total = sum((10 - i) * (10 if c == "X" else int(c)) for i, c in enumerate(code))
    return total % 11 == 0


def _ean13_check_digit(first12: str) -> str:
    total = sum(int(c) * (1 if i % 2 == 0 else 3) for i, c in enumerate(first12))
    return str((10 - total % 10) % 10)


def _isbn13_valid(code: str) -> bool:
    return bool(re.fullmatch(r"\d{13}", code)) and _ean13_check_digit(code[:12]) == code[12]


def _upc_valid(code: str) -> bool:
    # UPC-A is EAN-13 with an implied leading zero, so the same check applies
    return bool(re.fullmatch(r"\d{12}", code)) and _ean13_check_digit("0" + code[:11]) == code[11]


def isbn10_to_isbn13(isbn10: str) -> str:
    core = "978" + isbn10[:9]
    return core + _ean13_check_digit(core)


def isbn13_to_isbn10(isbn13: str) -> str | None:
    if not isbn13.startswith("978"):
        return None
    core = isbn13[3:12]
    total = sum((10 - i) * int(c) for i, c in enumerate(core))
    check = (11 - total % 11) % 11
    return core + ("X" if check == 10 else str(check))


def normalize_code(raw: str) -> dict:
    """Turn a scanned barcode or typed code into an ISBN-13 or a UPC-A.

    Book barcodes are "Bookland" EAN-13 (prefix 978/979) — the ISBN-13
    itself. Older US mass-market paperbacks carry a 12-digit UPC-A that
    does NOT encode the ISBN; those come back as {"upc": ...} and get
    resolved against the catalogs' identifier indexes (lookup_upc).
    """
    code = _digits(raw)
    if len(code) == 13 and code.startswith(("978", "979")):
        if _isbn13_valid(code):
            return {"ok": True, "isbn13": code}
        return {"ok": False,
                "reason": "that looks like an isbn-13 but the check digit is wrong — re-scan or re-type it"}
    if len(code) == 10 and _isbn10_valid(code):
        return {"ok": True, "isbn13": isbn10_to_isbn13(code)}
    if len(code) == 13 and code.startswith("0"):
        # a UPC-A decoded as EAN-13 arrives with a leading zero
        code = code[1:]
    if len(code) == 12:
        if _upc_valid(code):
            return {"ok": True, "upc": code}
        return {"ok": False,
                "reason": "that looks like a upc but the check digit is wrong — re-scan or re-type it"}
    if len(code) == 13:
        return {"ok": False,
                "reason": "that barcode isn't a book isbn (books start 978 or 979) — "
                          "try the barcode on the back cover or inside flap"}
    return {"ok": False, "reason": "couldn't read an isbn or upc from that — expected 10, 12 or 13 digits"}


# --------------------------------------------------------------------------
# work grouping key
# --------------------------------------------------------------------------

_ARTICLES = {"the", "a", "an"}


# "Dune: A Novel" is the story "Dune"
_PLAIN_SUBTITLE = re.compile(
    r"((an?\s+)(?!graphic\b)([\w'&-]+\s+){0,4}|the\s+)?(novel|novella|memoir|story|stories|poems|thriller|romance|mystery)", re.I)


def story_title(title: str | None) -> str:
    """The title without its series in brackets, "(Saga Book 2)", and without
    a subtitle that only says what kind of book it is.

    Anything else after a colon is part of the name: "Saga: First Light" and
    "Saga: Last Light" are two books."""
    title = re.sub(r"\s*\([^()]*(#|\bbook )\s*\d+\)$", "", (title or "").strip(), flags=re.I)
    head, colon, tail = title.rpartition(":")
    tail = re.sub(r"\([^()]*\)", " ", tail).strip()
    if colon and (len(tail) < 3 or _PLAIN_SUBTITLE.fullmatch(tail)):
        return head.strip()
    return title


def other_volume(title: str | None, other: str | None) -> bool:
    """Whether two titles are different volumes named after their series.
    Open Library now and then files such volumes as one work."""
    (series, _, volume), (other_series, _, other_one) = (story_title(t).rpartition(":") for t in (title, other))
    if not series or _title_words(series) != _title_words(other_series):
        return False
    volume, other_one = _title_words(volume), _title_words(other_one)
    return not (volume.startswith(other_one) or other_one.startswith(volume))


def norm_key(title: str, authors: list[str] | None) -> str:
    t = re.sub(r"[^a-z0-9 ]", " ", story_title(title).lower())
    words = [w for w in t.split() if w not in _ARTICLES]
    a = (authors[0] if authors else "").lower()
    a = re.sub(r"[^a-z0-9 ]", " ", a)
    return " ".join(words) + "|" + " ".join(a.split())


# --------------------------------------------------------------------------
# external lookups
# --------------------------------------------------------------------------

def _google_volume_to_meta(item: dict) -> dict:
    info = item.get("volumeInfo", {})
    isbn13 = isbn10 = None
    for ident in info.get("industryIdentifiers", []):
        if ident.get("type") == "ISBN_13":
            isbn13 = ident.get("identifier")
        elif ident.get("type") == "ISBN_10":
            isbn10 = ident.get("identifier")
    if not isbn13 and isbn10 and _isbn10_valid(_digits(isbn10)):
        isbn13 = isbn10_to_isbn13(_digits(isbn10))
    cover = (info.get("imageLinks") or {}).get("thumbnail")
    if cover:
        cover = cover.replace("http://", "https://")
    elif isbn13:
        cover = f"https://covers.openlibrary.org/b/isbn/{isbn13}-M.jpg"
    authors = info.get("authors") or []
    # search results cut categories down to their first word, mostly "Fiction";
    # that is left for find_genre, which asks better sources
    genre = normalize_genre(info.get("categories"))
    return {
        "isbn13": isbn13,
        "isbn10": isbn10,
        "title": info.get("title") or "",
        "subtitle": info.get("subtitle"),
        "authors": authors,
        "publisher": info.get("publisher"),
        "published_date": info.get("publishedDate"),
        "description": info.get("description"),
        "page_count": info.get("pageCount"),
        "language": info.get("language"),
        "google_volume_id": item.get("id"),
        "cover_url": cover,
        "ol_edition_key": None,
        "ol_work_key": None,
        "format": None,
        "genre": None if genre in VAGUE_GENRES else genre,
        "norm_key": norm_key(info.get("title") or "", authors),
    }


_google_creds = None


def _google_auth_headers() -> dict:
    """Bearer token from the service account (Books API enabled on its
    project). Anonymous calls hit a zero per-IP quota, so this is what
    keeps Google Books usable; failures degrade to anonymous."""
    global _google_creds
    if not config.GOOGLE_SERVICE_ACCOUNT_INFO:
        return {}
    try:
        if _google_creds is None:
            from google.oauth2 import service_account
            _google_creds = service_account.Credentials.from_service_account_info(
                config.GOOGLE_SERVICE_ACCOUNT_INFO,
                scopes=["https://www.googleapis.com/auth/books"],
            )
        if not _google_creds.valid:
            from google.auth.transport.requests import Request
            _google_creds.refresh(Request())
        return {"Authorization": f"Bearer {_google_creds.token}"}
    except Exception:
        return {}


def _google_get(params: dict) -> list[dict]:
    if config.GOOGLE_BOOKS_API_KEY:
        params = {**params, "key": config.GOOGLE_BOOKS_API_KEY}
    try:
        resp = requests.get(GOOGLE_VOLUMES_URL, params=params,
                            headers=_google_auth_headers(), timeout=config.HTTP_TIMEOUT)
        resp.raise_for_status()
        return resp.json().get("items") or []
    except requests.RequestException:
        return []


def guess_format(physical_format: str | None) -> str | None:
    pf = (physical_format or "").lower()
    if not pf:
        return None
    if "mass market" in pf:
        return "mass market"
    if "hard" in pf or "board" in pf:
        return "hardcover"
    if "paper" in pf or "soft" in pf:
        return "paperback"
    if "ebook" in pf or "electronic" in pf or "kindle" in pf:
        return "ebook"
    if "audio" in pf or "cd" in pf or "mp3" in pf:
        return "audiobook"
    return "other"


def fetch_openlibrary(isbn13: str) -> dict:
    """Edition record from Open Library: work key + physical format."""
    try:
        resp = requests.get(OPENLIBRARY_ISBN_URL.format(isbn=isbn13), timeout=config.HTTP_TIMEOUT)
        if resp.status_code != 200:
            return {}
        data = resp.json()
    except (requests.RequestException, ValueError):
        return {}
    works = data.get("works") or []
    return {
        "ol_edition_key": (data.get("key") or "").replace("/books/", "") or None,
        "ol_work_key": (works[0].get("key", "").replace("/works/", "") if works else None) or None,
        "format": guess_format(data.get("physical_format")),
        "ol_title": data.get("title"),
        "publisher": (data.get("publishers") or [None])[0],
        "published_date": data.get("publish_date"),
    }


def _ol_get(url: str, params: dict | None = None) -> dict:
    try:
        resp = requests.get(url, params=params, timeout=config.HTTP_TIMEOUT)
        if resp.status_code != 200:
            return {}
        return resp.json()
    except (requests.RequestException, ValueError):
        return {}


def fetch_ol_work_details(ol_work_key: str) -> dict:
    """Author names, description and subjects from an Open Library work
    record. Used when Google Books is unavailable (rate limits are per-IP
    for anonymous callers, so this happens in the wild)."""
    work = _ol_get(f"{OPENLIBRARY_BASE}/works/{ol_work_key}.json")
    if not work:
        return {}
    desc = work.get("description")
    if isinstance(desc, dict):
        desc = desc.get("value")
    authors = []
    for entry in (work.get("authors") or [])[:3]:
        key = ((entry.get("author") or {}).get("key") or "").replace("/authors/", "")
        if key:
            author = _ol_get(f"{OPENLIBRARY_BASE}/authors/{key}.json")
            if author.get("name"):
                authors.append(author["name"])
    return {"authors": authors, "description": desc, "subjects": work.get("subjects") or []}


def lookup_isbn(isbn13: str) -> dict | None:
    """Merged Google Books + Open Library metadata for one ISBN-13."""
    items = _google_get({"q": f"isbn:{isbn13}", "maxResults": 5})
    meta = None
    for item in items:
        candidate = _google_volume_to_meta(item)
        if candidate["isbn13"] == isbn13:
            meta = candidate
            break
    if meta is None and items:
        meta = _google_volume_to_meta(items[0])
        meta["isbn13"] = isbn13

    ol = fetch_openlibrary(isbn13)
    if meta is None:
        if not ol.get("ol_title"):
            return None
        meta = {
            "isbn13": isbn13,
            "isbn10": isbn13_to_isbn10(isbn13),
            "title": ol["ol_title"],
            "subtitle": None,
            "authors": [],
            "publisher": ol.get("publisher"),
            "published_date": ol.get("published_date"),
            "description": None,
            "page_count": None,
            "language": None,
            "google_volume_id": None,
            "cover_url": f"https://covers.openlibrary.org/b/isbn/{isbn13}-M.jpg",
            "ol_edition_key": None,
            "ol_work_key": None,
            "format": None,
            "genre": None,
            "norm_key": norm_key(ol["ol_title"], []),
        }
    if not meta.get("isbn10"):
        meta["isbn10"] = isbn13_to_isbn10(isbn13)
    meta["ol_edition_key"] = ol.get("ol_edition_key")
    meta["ol_work_key"] = ol.get("ol_work_key")
    meta["format"] = ol.get("format")
    # Google gave nothing usable — pull authors/description/genre off the OL work
    missing = not meta["authors"] or not meta.get("description") or not meta.get("genre")
    if missing and ol.get("ol_work_key"):
        details = fetch_ol_work_details(ol["ol_work_key"])
        if not meta["authors"] and details.get("authors"):
            meta["authors"] = details["authors"]
            meta["norm_key"] = norm_key(meta["title"], meta["authors"])
        if not meta.get("description") and details.get("description"):
            meta["description"] = details["description"]
        if not meta.get("genre"):
            genre = normalize_genre(details.get("subjects"))
            meta["genre"] = None if genre in VAGUE_GENRES else genre
    return meta


def lookup_upc(upc: str) -> dict | None:
    """Best-effort UPC-A → book metadata.

    The UPC on a book doesn't encode the ISBN, but both catalogs often
    index it on the edition record, so an identifier search usually
    resolves it to a real edition. When only a work-level Open Library
    match exists, that's returned (no ISBN — same shape search results
    use)."""
    for q in (f"isbn:{upc}", f'"{upc}"'):
        for item in _google_get({"q": q, "maxResults": 5, "printType": "books"}):
            meta = _google_volume_to_meta(item)
            if meta["isbn13"]:
                return lookup_isbn(meta["isbn13"]) or meta
            if meta["title"]:
                return meta

    data = _ol_get(OPENLIBRARY_SEARCH_URL, {
        "q": upc,
        "limit": 3,
        "fields": "key,title,author_name,first_publish_year,cover_i,publisher,isbn",
    })
    for doc in data.get("docs") or []:
        for isbn in doc.get("isbn") or []:
            digits = _digits(isbn)
            if digits.startswith(("978", "979")) and _isbn13_valid(digits):
                meta = lookup_isbn(digits)
                if meta:
                    return meta
        title = doc.get("title")
        if not title:
            continue
        authors = doc.get("author_name") or []
        cover_i = doc.get("cover_i")
        return {
            "isbn13": None,
            "isbn10": None,
            "title": title,
            "subtitle": None,
            "authors": authors,
            "publisher": (doc.get("publisher") or [None])[0],
            "published_date": str(doc.get("first_publish_year") or "") or None,
            "description": None,
            "page_count": None,
            "language": None,
            "google_volume_id": None,
            "cover_url": f"https://covers.openlibrary.org/b/id/{cover_i}-M.jpg" if cover_i else None,
            "ol_edition_key": None,
            "ol_work_key": (doc.get("key") or "").replace("/works/", "") or None,
            "format": None,
            "genre": None,
            "norm_key": norm_key(title, authors),
        }
    return None


def _ask(url: str, params: dict | None = None, headers: dict | None = None) -> dict:
    """A catalog's JSON answer. Raises requests.RequestException when there is
    none, so a caller can tell "doesn't know" from "ask again later"."""
    resp = requests.get(url, params=params, headers=headers, timeout=config.HTTP_TIMEOUT)
    resp.raise_for_status()
    return resp.json()


def catalog_records(title: str, authors: str | None) -> list[dict]:
    """Open Library's records for a book, the likeliest first: the exact
    title, then the best known match, since the same book under another title
    often holds what a stray copy lacks."""
    plain = " ".join(re.sub(r'["\\]', " ", re.sub(r"\([^()]*\)", " ", title or "")).split())
    surname = ((authors or "").split(",")[0].split() or [""])[-1]
    for name in dict.fromkeys((story_title(plain), plain.split(":")[0].strip())):
        docs = _ask(OPENLIBRARY_SEARCH_URL, {
            "q": f'title:"{name}"' + (f" author:{surname}" if surname else ""), "limit": 5,
            "fields": "key,title,series_name,series_position,subject"}).get("docs") or []
        if docs:
            exact = [d for d in docs if _title_words(d.get("title") or "") == _title_words(name)]
            return exact + [d for d in docs[:1] if d not in exact]
    return []


def _google_known() -> bool:
    """Whether Google Books will answer: anonymous callers get no quota."""
    return bool(config.GOOGLE_SERVICE_ACCOUNT_INFO or config.GOOGLE_BOOKS_API_KEY)


def _google_key() -> dict:
    return {"key": config.GOOGLE_BOOKS_API_KEY} if config.GOOGLE_BOOKS_API_KEY else {}


def google_printings(edition: dict) -> list[dict]:
    """Google Books' volumes of a book, every printing and translation whose
    title names it, the English ones first."""
    if not _google_known():
        return []
    title, author = story_title(edition["title"]), (edition.get("authors") or "").split(",")[0]
    items = _ask(GOOGLE_VOLUMES_URL, {
        "q": f'intitle:"{title}"' + (f' inauthor:"{author}"' if author else ""), "maxResults": 20, **_google_key(),
    }, _google_auth_headers()).get("items") or []
    def names_it(found: str | None) -> bool:
        return _title_words(title) in map(_title_words, [found or "", *_title_parts(found)])

    same = [i for i in items if names_it(i["volumeInfo"].get("title"))]
    return sorted(same, key=lambda i: i["volumeInfo"].get("language") != "en")


def look_up(edition: dict) -> dict:
    """The genre and series a stored edition is still missing, "" for what no
    catalog knows. Raises requests.RequestException when a catalog that was
    needed gave no answer."""
    records = catalog_records(edition["title"], edition["authors"])
    printings = functools.cache(lambda: google_printings(edition))    # asked at most once, and only if needed
    found: dict = {}
    if edition["series"] is None:
        found["series"], found["series_position"] = find_series(edition, records, printings)
    if edition["genre"] is None:
        found["genre"] = find_genre(edition, records, printings)
    return found


def find_genre(edition: dict, records: list[dict], printings) -> str:
    """The genre of a stored edition, "" when no catalog knows one.

    Open Library's readers tag nearly every book. Where they haven't, Google
    Books' full record has the publisher's own categories; the short ones in
    its search results mostly just say "Fiction"."""
    title = story_title(edition["title"])
    exact = [r for r in records if _title_words(r.get("title") or "") in (_title_words(title), _title_words(title.split(":")[0]))]
    guesses = [normalize_genre(r.get("subject")) for r in exact or records]
    best = next((g for g in guesses if g and g not in VAGUE_GENRES), None)
    if best:
        return best
    volumes = [i["id"] for i in printings()]
    if edition.get("google_volume_id") and _google_known():
        volumes.insert(0, edition["google_volume_id"])
    for volume in list(dict.fromkeys(volumes))[:3]:
        info = _ask(f"{GOOGLE_VOLUMES_URL}/{volume}", _google_key(), _google_auth_headers()).get("volumeInfo") or {}
        guesses.append(normalize_genre(info.get("categories")))
        if guesses[-1] and guesses[-1] not in VAGUE_GENRES:
            return guesses[-1]
    return next((g for g in guesses if g), "")


_COUNT = {word: n for n, words in enumerate((
    "one first", "two second", "three third", "four fourth", "five fifth", "six sixth", "seven seventh",
    "eight eighth", "nine ninth", "ten tenth"), 1) for word in words.split()}
# "Fae Tales Book 2", "Fae Tales #2", "Fae Tales, 2"
_NUMBERED_SERIES = re.compile(r"^(.+?)[\s,;:(-]*(?:#|\bbook |,)\s*([12]?\d(?:\.\d+)?|" + "|".join(_COUNT) + r")\)?$", re.I)
_NAMED_SERIES = re.compile(r"^\S+( \S+){0,5} (series|trilogy|quartet|quintet|saga|duology)$", re.I)
# the part of a title that is only a number: "(3)", "T2" and "Tome 2" in France, "Tom 2" in Poland
_JUST_A_NUMBER = re.compile(r"(?:(?:book|vol|volume|tome?|band) ?|t|#)(\d{1,2})\b|(\d{1,2})$", re.I)
# "the third novel in the Fae Tales series": the name is the capitalised words
_BLURB_SERIES = re.compile(
    r"\b(?:(\w+) )?(?:book|novel|installment|volume) (?:in|of) [^.!?]{0,60}?"
    r"((?:[A-Z][\w'\u2019&-]*)(?: (?:[A-Z][\w'\u2019&-]*|of|the|and|x|in|&))*) (?:series|trilogy|quartet|saga|duology)\b")
# a publisher's numbered list is not a story told over several books, and a
# reading order mixes several series
_NOT_A_SERIES = re.compile(r"\b(classics?|library|editions?|press|books|penguin|puffin|signet|scholastic|vintage|"
                           r"collection|readers?|literature|paperbacks?|large print|graphic|reading order|bestselling|original|netflix)\b", re.I)


def _numbered_series(text: str) -> tuple[str, float] | None:
    match = _NUMBERED_SERIES.match(" ".join((text or "").split()))
    if not match or _NOT_A_SERIES.search(match[1]):
        return None
    return match[1].strip(" ("), float(_COUNT.get(match[2].lower()) or match[2])


def series_key(name: str | None) -> str:
    """One key for "The Fae Tales", "Fae Tales" and "the fae tales series"."""
    words = re.sub(r"[^\w ]", " ", (name or "").lower()).split()
    if words[:1] == ["the"]:
        words = words[1:]
    while len(words) > 1 and words[-1] in ("series", "trilogy", "quartet", "quintet", "saga", "duology"):
        words = words[:-1]
    return " ".join(words)


def _title_parts(title: str | None) -> list[str]:
    return [p.strip() for p in re.split(r"\s+[-\u2013|]\s+|[:.()]+|,\s", title or "") if p.strip()]


def _series_in_title(text: str | None, title: str) -> list[tuple[str, float | None]]:
    """The series a printing's title names besides the book itself, as in
    "Lone Book (Fae Tales #2)" or "Fae Tales - T2 - Lone Book"."""
    parts = _title_parts(text)
    others = [p for p in parts if _title_words(p) != _title_words(title)]
    if (text or "").lower().startswith(title.lower() + " "):    # "Lone Book Fae Tales #2"
        others.insert(0, text[len(title):].strip())
    if numbered := [n for p in others if (n := _numbered_series(p))]:
        return numbered
    at, number = next(((i, m) for i, p in enumerate(parts) if i and (m := _JUST_A_NUMBER.match(p))), (0, None))
    names = [p for p in others if _NAMED_SERIES.match(p)]
    if not names and number and number[1] and parts[at - 1] in others:
        names = [parts[at - 1]]
    return [(p, float(number[1] or number[2]) if number else None) for p in names if not _NOT_A_SERIES.search(p)]


def _series_in_blurb(text: str | None) -> list[tuple[str, float | None]]:
    return [(m[2].removeprefix("The "), _COUNT.get((m[1] or "").lower()))
            for m in _BLURB_SERIES.finditer(re.sub(r"<[^>]+>", " ", text or "")) if not _NOT_A_SERIES.search(m[2])]


def find_series(edition: dict, records: list[dict], printings) -> tuple[str, float | None]:
    """(series, number in it) for a book, ("", None) when it stands alone.

    The title itself may say ("... (Fae Tales Book 2)"), then
    the catalog's records, what other printings have on the cover, and the
    publisher's blurb. The first source to name a series decides which one it
    is; the rest are only asked for the number."""
    title = edition["title"] or ""

    def of_the_title():
        return [n for p in re.findall(r"\(([^()]+)\)", title) if (n := _numbered_series(p))]

    def of_the_records():
        for record in records:
            if record.get("series_name"):
                name = record["series_name"][0].split(";")[0].strip()
                number = re.match(r"\d+(\.\d+)?", str((record.get("series_position") or [""])[0]))
                return [_numbered_series(name) or (name, float(number[0]) if number else None)]
        return []

    entries = functools.cache(lambda: _ask(
        f"{OPENLIBRARY_BASE}{records[0]['key']}/editions.json", {"limit": 100}).get("entries") or [] if records else [])

    def listed(printings_of_it):
        return [part.strip() for e in printings_of_it for text in e.get("series") or [] for part in str(text).split(";")]

    def of_the_editions():
        english = [e for e in entries() if {"key": "/languages/eng"} in (e.get("languages") or [{"key": "/languages/eng"}])]
        texts = listed(english) + [e.get("subtitle") or "" for e in english]
        # a bare name could be anything, unless most printings carry it or
        # another one numbers it
        every = listed(entries())
        numbered = {series_key(n[0]) for text in every if (n := _numbered_series(text))}
        often = [t for t in listed(english) if every.count(t) >= max(3, len(every) / 2) or series_key(t) in numbered]
        return ([n for text in texts if (n := _numbered_series(text))]
                + [n for e in english for t in (e.get("title"), e.get("full_title")) for n in _series_in_title(t, title)]
                + [(t, None) for t in texts if (t in often or _NAMED_SERIES.match(t)) and not _NOT_A_SERIES.search(t)])

    def of_the_translations():
        # they have a name of their own for the series, so only a number for the name already found
        return [n for text in listed(entries()) if (n := _numbered_series(text))] if series else []

    def of_the_printings():
        infos = [i["volumeInfo"] for i in printings()]
        return ([n for i in infos if (n := _numbered_series(i.get("subtitle") or ""))]
                # a translation can call the series something else, its number holds
                + [n for i in infos for n in _series_in_title(i.get("title"), title)
                   if i.get("language") == "en" or n[1] is not None]
                + [n for text in [edition.get("description"), *(i.get("description") for i in infos)] for n in _series_in_blurb(text)])

    series = ""
    for source in (of_the_title, of_the_records, of_the_editions, of_the_translations, of_the_printings):
        named = source()
        if named and not series:
            keys = [series_key(name) for name, _ in named]
            series = named[keys.index(max(keys, key=keys.count))][0]
        for name, number in named:
            if number is not None and series_key(name) == series_key(series):
                return series, number
    return series, None


def search_openlibrary(query: str, limit: int = 12) -> list[dict]:
    """Search on Open Library, the fallback when Google Books is
    rate-limited. A work goes by its original title there, so each one is
    shown as the English edition Open Library picks, if it has one."""
    data = _ol_get(OPENLIBRARY_SEARCH_URL, {
        "q": query,
        "limit": limit,
        "lang": "en",
        "fields": "key,title,author_name,first_publish_year,cover_i,publisher,editions,editions.title,"
                  "editions.language,editions.isbn,editions.cover_i,editions.publisher,editions.publish_date",
    })
    results = []
    for doc in data.get("docs") or []:
        edition = next(iter((doc.get("editions") or {}).get("docs") or []), {})
        if "eng" not in (edition.get("language") or []):
            edition = {}
        title = edition.get("title") or doc.get("title")
        if not title:
            continue
        authors = doc.get("author_name") or []
        cover_i = edition.get("cover_i") or doc.get("cover_i")
        isbn13 = next((i for i in edition.get("isbn") or [] if _isbn13_valid(i)), None)
        results.append({
            "isbn13": isbn13,
            "isbn10": isbn13 and isbn13_to_isbn10(isbn13),
            "title": title,
            "subtitle": None,
            "authors": authors,
            "publisher": (edition.get("publisher") or doc.get("publisher") or [None])[0],
            "published_date": (edition.get("publish_date") or [None])[0] or str(doc.get("first_publish_year") or "") or None,
            "description": None,
            "page_count": None,
            "language": "en" if edition else None,
            "google_volume_id": None,
            "cover_url": f"https://covers.openlibrary.org/b/id/{cover_i}-M.jpg" if cover_i else None,
            "ol_edition_key": None,
            "ol_work_key": (doc.get("key") or "").replace("/works/", "") or None,
            "format": None,
            "genre": None,
            "norm_key": norm_key(title, authors),
        })
    return results


def search_external(query: str, limit: int = 12) -> list[dict]:
    """Title/author search via Google Books, normalized to our metadata shape."""
    items = _google_get({"q": query, "maxResults": min(limit, 40), "printType": "books"})
    if not items:
        return search_openlibrary(query, limit)
    results, seen = [], set()
    for item in items:
        meta = _google_volume_to_meta(item)
        if not meta["title"]:
            continue
        key = meta["isbn13"] or meta["google_volume_id"]
        if key in seen:
            continue
        seen.add(key)
        results.append(meta)
    return results[:limit]


def _title_words(title: str) -> str:
    t = story_title(title).lower()
    return " ".join(w for w in re.sub(r"[^a-z0-9 ]", " ", t).split() if w not in _ARTICLES)


def search_spine(title: str, author: str | None, limit: int = 5) -> list[dict]:
    """Catalog candidates for a title/author read off a spine, best first,
    one per work (alternates are other books, not other printings).

    Google Books' intitle:/inauthor: operators find the book far more
    reliably than a free-text query; the free-text search (with its Open
    Library fallback) catches spines whose title Claude read loosely."""
    q = f'intitle:"{title}"' + (f' inauthor:"{author}"' if author else "")
    items = _google_get({"q": q, "maxResults": 20, "printType": "books"})
    results = [_google_volume_to_meta(item) for item in items]
    if not results:
        results = search_external(f"{title} {author or ''}".strip(), 20)
    wanted = _title_words(title)
    wanted_author = (author or "").lower().split()[-1:]

    def score(meta: dict) -> tuple:
        got = _title_words(meta.get("title") or "")
        authors = " ".join(meta.get("authors") or []).lower()
        return (
            got == wanted,
            bool(wanted_author) and wanted_author[0] in authors,
            not meta.get("subtitle") or wanted in got,
            bool(meta.get("isbn13")),
            bool(meta.get("cover_url")),
            (meta.get("language") or "en") == "en",
        )

    ranked = sorted((m for m in results if m.get("title")), key=score, reverse=True)
    out, seen = [], set()
    for meta in ranked:
        key = meta.get("ol_work_key") or meta.get("norm_key")
        if key in seen:
            continue
        seen.add(key)
        out.append(meta)
        if len(out) == limit:
            break
    return out
