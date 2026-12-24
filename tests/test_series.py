"""Series: a series' books share one genre, know their order, and are looked
up in the background. API parts run against the real stack (see conftest.py);
the catalogs are stubbed."""

import pytest
import requests

from app import metadata
from app.main import _series_genres
from conftest import make_meta
from test_api import add_book


def books(client, headers, **params):
    items = client.get("/api/books", headers=headers, params=params).json()["items"]
    return {b["title"]: b for b in items}


def put_in_series(client, headers, book_id, name, number):
    resp = client.patch(f"/api/books/{book_id}", headers=headers,
                        json={"series": name, "series_position": number})
    assert resp.status_code == 200, resp.text
    return resp.json()["book"]


@pytest.fixture()
def trio(client, users, isbns):
    """Three books of one series as the catalogs file them: one has a real
    genre, two are plain fiction. A fourth book stands alone."""
    jason = users("jason")
    ids = [add_book(client, jason, make_meta(title, isbn, genre=genre))["book"]["id"]
           for title, isbn, genre in (("Book One", isbns.a, "fiction"), ("Another Two", isbns.b, "science fiction"),
                                      ("Third", isbns.c, "fiction"))]
    alone = add_book(client, jason, make_meta("Alone", genre="fiction"))["book"]["id"]
    for number, book_id in enumerate(ids, 1):
        put_in_series(client, jason, book_id, "The Long Series", number)
    return jason, ids, alone


def test_a_series_is_shelved_under_its_most_specific_genre(client, trio):
    jason, ids, _ = trio
    shown = books(client, jason, status="library")
    assert {shown[t]["genre"] for t in ("Book One", "Another Two", "Third")} == {"science fiction"}
    assert shown["Alone"]["genre"] == "fiction"
    assert client.get(f"/api/books/{ids[0]}", headers=jason).json()["book"]["genre"] == "science fiction"


def test_books_outside_the_filter_still_vote(client, trio):
    jason, ids, _ = trio
    client.patch(f"/api/books/{ids[1]}", headers=jason, json={"status": "wishlist"})
    assert books(client, jason, status="library")["Third"]["genre"] == "science fiction"


def test_picking_a_genre_for_one_book_moves_the_series(client, trio):
    jason, ids, _ = trio
    client.patch(f"/api/books/{ids[2]}", headers=jason, json={"genre": "fantasy"})
    shown = books(client, jason)
    assert {shown[t]["genre"] for t in ("Book One", "Another Two", "Third")} == {"fantasy"}
    assert shown["Alone"]["genre"] == "fiction"


def test_a_new_book_does_not_outvote_an_older_one():
    def copy(edition, added_at, genre):
        return {"added_at": added_at, "edition": {"id": edition, "series": "Saga", "genre": genre}}

    held = [copy("new", "2026-02-01T00:00:00+00:00", "fantasy"), copy("old", "2026-01-01T00:00:00+00:00", "young adult")]
    assert _series_genres(held) == _series_genres(held[::-1]) == {"saga": "young adult"}


def test_saving_the_shown_genre_changes_nothing(client, trio):
    """The sheet sends every field back. Saving a note on a book that shows
    its series' genre must not write that genre onto the book."""
    jason, ids, _ = trio
    client.patch(f"/api/books/{ids[0]}", headers=jason, json={"genre": "science fiction", "notes": "signed"})
    taken_out = put_in_series(client, jason, ids[0], "", None)
    assert (taken_out["genre"], taken_out["notes"]) == ("fiction", "signed")
    assert (taken_out["series"], taken_out["series_position"]) == ("", None)


def test_series_number_and_names_reach_the_sheet(client, trio):
    jason, ids, _ = trio
    data = client.get(f"/api/books/{ids[1]}", headers=jason).json()
    assert (data["book"]["series"], data["book"]["series_position"]) == ("The Long Series", 2)
    assert data["all_series"] == ["The Long Series"]


def test_a_book_read_but_not_owned_keeps_its_series(client, trio):
    jason, ids, _ = trio
    work_id = client.get(f"/api/books/{ids[1]}", headers=jason).json()["book"]["work_id"]
    client.post("/api/reads", headers=jason, json={"work_id": work_id, "status": "read"})
    client.delete(f"/api/books/{ids[1]}", headers=jason)
    read = client.get("/api/reads", headers=jason).json()["items"][0]
    assert (read["series_key"], read["series_position"], read["owned_physical"]) == ("long", 2, False)


def test_enrich_looks_up_series_once_and_retries_failures(client, users, isbns, monkeypatch):
    jason = users("jason")
    add_book(client, jason, make_meta("Opening", isbns.a, genre="fiction"))
    add_book(client, jason, make_meta("Sequel", isbns.b, genre="horror"))
    add_book(client, jason, make_meta("Offline", isbns.c, genre="fiction"))
    asked = []

    def look_up(edition):
        asked.append(edition["title"])
        if edition["title"] == "Offline":
            raise requests.ConnectionError("no route")
        assert edition["genre"], "only what is missing is looked up"
        # catalogs misspell a series now and then
        return {"Opening": {"series": "Embers of Winter", "series_position": 1.0},
                "Sequel": {"series": "The Embers of Wintr Series", "series_position": 2.0}}[edition["title"]]

    monkeypatch.setattr(metadata, "look_up", look_up)
    res = client.post("/api/enrich", headers=jason, json={}).json()
    told = {(u["series_position"], u["genre"]) for u in res["updated"]}
    assert told == {(1, "horror"), (2, "horror"), (None, "fiction")}
    assert len({u["series"] for u in res["updated"] if u["series"]}) == 1, "one spelling for the whole series"
    assert res["remaining"] == 0

    asked.clear()
    assert client.post("/api/enrich", headers=jason, json={}).json()["updated"] == []
    assert asked == ["Offline"]


# --------------------------------------------------------------------------
# what the catalogs say
# --------------------------------------------------------------------------

class Catalog:
    """Stands in for Open Library (a search answer and an editions answer) and
    for Google Books (the volumes a search finds, and their full records)."""

    def __init__(self, monkeypatch, docs=(), editions=(), volumes=(), categories=()):
        self.asked = []
        self.docs, self.editions = list(docs), list(editions)
        self.volumes = [{"id": f"g{n}", "volumeInfo": {"language": "en", **v}} for n, v in enumerate(volumes)]
        self.categories = list(categories)
        monkeypatch.setattr(metadata.requests, "get", self.get)
        monkeypatch.setattr(metadata, "_google_auth_headers", dict)
        monkeypatch.setattr(metadata.config, "GOOGLE_BOOKS_API_KEY", "key")

    def get(self, url, params=None, headers=None, timeout=None):
        self.asked.append(url)
        if url == metadata.GOOGLE_VOLUMES_URL:
            answer = {"items": self.volumes}
        elif url.startswith(metadata.GOOGLE_VOLUMES_URL):
            answer = {"volumeInfo": {"categories": self.categories}}
        else:
            answer = {"entries": self.editions} if url.endswith("/editions.json") else {"docs": self.docs}

        class Response:
            status_code = 200
            raise_for_status = staticmethod(lambda: None)
            json = staticmethod(lambda: answer)

        return Response


def look_up(title, **known):
    return metadata.look_up({"title": title, "authors": "A. Author", "genre": None, "series": None, **known})


def series_of(title, **known):
    found = look_up(title, genre="fantasy", **known)
    return found["series"], found["series_position"]


def test_the_title_can_name_the_series(monkeypatch):
    Catalog(monkeypatch)
    assert series_of("Sky: Rise (Chronicles of the Sky Book 2)") == ("Chronicles of the Sky", 2)


def test_the_record_that_knows_the_series_wins(monkeypatch):
    Catalog(monkeypatch, docs=[
        {"key": "/works/OL1W", "title": "First Book, British Title", "series_name": ["Saga #1; Reading Order, 4"]},
        {"key": "/works/OL2W", "title": "First Book"}])
    assert series_of("First Book") == ("Saga", 1)


@pytest.mark.parametrize("edition, series", [
    ({"series": ["Fae Tales (#3)", "Choice -- 298"]}, ("Fae Tales", 3)),
    ({"series": ["Fae Tales, 3; Fae Reading Order, 5"]}, ("Fae Tales", 3)),
    ({"title": "Lone Book (Fae Tales #3)"}, ("Fae Tales", 3)),
    ({"title": "Lone Book (3) (Fae Quartet)"}, ("Fae Quartet", 3)),
    ({"title": "Lone Book", "subtitle": "Fae Tales Book Three"}, ("Fae Tales", 3)),
    ({"series": ["The Fae quartet series"]}, ("The Fae quartet series", None)),
    ({"series": ["Penguin Classics #12", "Some List"]}, ("", None)),
    ({"subtitle": "Now a Netflix Original Series"}, ("", None)),
    ({"subtitle": "The Highs and Lows of the Fae Saga"}, ("", None)),
    ({"title": "Lone Book: Fae Edition, 12", "subtitle": "8.5 x 11"}, ("", None)),
])
def test_what_an_edition_says_about_its_series(monkeypatch, edition, series):
    Catalog(monkeypatch, [{"key": "/works/OL1W", "title": "Lone Book"}], [edition])
    assert series_of("Lone Book") == series


def test_a_bare_series_name_counts_when_most_printings_carry_it(monkeypatch):
    docs = [{"key": "/works/OL1W", "title": "Lone Book"}]
    Catalog(monkeypatch, docs, [{"series": ["Fae Tales"]}] * 3 + [{"series": ["Some List"]}])
    assert series_of("Lone Book") == ("Fae Tales", None)
    Catalog(monkeypatch, docs, [{"series": ["Fae Tales"]}])
    assert series_of("Lone Book") == ("", None)


def test_a_translated_series_name_is_no_use_but_its_number_can_be(monkeypatch):
    docs = [{"key": "/works/OL1W", "title": "Lone Book"}]
    italian = {"languages": [{"key": "/languages/ita"}]}
    Catalog(monkeypatch, docs, [{"series": ["Fiabe, 3"], **italian}])
    assert series_of("Lone Book") == ("", None)
    for name in ("The Fae Tales Trilogy", "Fae Tales"):
        Catalog(monkeypatch, docs, [{"series": [name]}, {"series": ["Fae Tales, 3"], **italian}])
        assert series_of("Lone Book") == (name, 3)


def test_google_fills_in_the_series_and_its_number(monkeypatch):
    blurb = {"title": "Lone Book", "description": "<b>The third novel in the Fae Tales series</b>, a bestseller."}
    Catalog(monkeypatch, volumes=[blurb])
    assert series_of("Lone Book") == ("Fae Tales", 3)
    # a translation gives the number, but its own name for the series is no use
    Catalog(monkeypatch, volumes=[
        {"title": "Lone Book", "description": "The next book in the Fae Tales series."},
        {"title": "Fae Tales - T3 - Lone Book (edition francaise)", "language": "fr"}])
    assert series_of("Lone Book") == ("Fae Tales", 3)
    Catalog(monkeypatch, volumes=[{"title": "Fae Tales: Lone - Book", "description": "The third book in the Fae Tales series."}])
    assert series_of("Fae Tales: Lone - Book") == ("Fae Tales", 3)
    Catalog(monkeypatch, volumes=[{"title": "Lone Book. Fiabe saga", "language": "it"}])
    assert series_of("Lone Book") == ("", None)


def test_an_unreachable_catalog_is_not_an_answer(monkeypatch):
    def down(*args, **kwargs):
        raise requests.ConnectionError("no route")

    monkeypatch.setattr(metadata.requests, "get", down)
    with pytest.raises(requests.RequestException):
        look_up("Any Book")


@pytest.mark.parametrize("tags, genre", [
    (["Fiction", "FICTION / Science Fiction / Action & Adventure", "Suspense"], "science fiction"),
    (["LitRPG", "Fiction, general"], "science fiction"),
    (["Fiction, historical, general", "Fiction, historical", "History"], "historical fiction"),
    # who it is for beats what it is about, when enough tags say so
    (["Fantasy", "Magic", "Wizards", "Juvenile fiction", "Children's stories"], "children's"),
    (["Juvenile fiction", "Children's fiction", "Fantasy", "Young adult fiction"], "young adult"),
    (["Horror", "Horror tales", "Ghost stories", "Vampires", "Juvenile fiction"], "horror"),
    (["Juvenile fiction", "Juvenile works", "Children's fiction", "Children's stories", "Children's books",
      "Juvenile audience", "Young adult fiction"], "children's"),
    # what happens in a novel is not its genre
    (["Fiction", "Missing children", "Teenage girls", "Time travel", "History", "Thrillers"], "thriller"),
    (["Literary", "Fiction, fantasy", "Classic Literature"], "classics"),
    (["award:best_fantasy=2015", "Hugo Award Winner", "Biography & Autobiography / Memoirs"], "biography"),
    (["Fiction"], "fiction"),
    (["Nonfiction"], "nonfiction"),
    (["Accessible book"], None),
    (None, None),
])
def test_the_tags_vote_on_a_genre(tags, genre):
    assert metadata.normalize_genre(tags) == genre


def test_google_is_asked_for_a_genre_only_when_open_library_has_none(monkeypatch):
    categories = ["Fiction / Romance / Science Fiction", "Fiction / Romance / Fantasy"]
    doc = {"key": "/works/OL1W", "title": "Lone Book"}
    catalog = Catalog(monkeypatch, [{**doc, "subject": ["Horror"]}], categories=categories)
    assert look_up("Lone Book", series="") == {"genre": "horror"}
    assert not [url for url in catalog.asked if "googleapis" in url]
    Catalog(monkeypatch, [{**doc, "subject": ["Fiction"]}], volumes=[{"title": "Lone Book"}], categories=categories)
    assert look_up("Lone Book", series="") == {"genre": "romance"}
    # another book by the same author that a search brings up has no say
    Catalog(monkeypatch, [{**doc, "title": "Lone Book Two", "subject": ["Horror"]}, {**doc, "subject": ["Fiction"]}],
            volumes=[{"title": "Lone Book"}], categories=categories)
    assert look_up("Lone Book", series="") == {"genre": "romance"}
    # without an account Google never answers, so Open Library's word stands
    catalog = Catalog(monkeypatch, [{**doc, "subject": ["Fiction"]}], categories=categories)
    monkeypatch.setattr(metadata.config, "GOOGLE_BOOKS_API_KEY", None)
    monkeypatch.setattr(metadata.config, "GOOGLE_SERVICE_ACCOUNT_INFO", None)
    assert look_up("Lone Book", series="", google_volume_id="g1") == {"genre": "fiction"}
    assert not [url for url in catalog.asked if "googleapis" in url]


def test_open_library_search_shows_the_english_edition(monkeypatch):
    work = {"key": "/works/OL1W", "title": "Le Livre Seul", "author_name": ["A. Author"], "first_publish_year": 1995}
    english = {"title": "Lone Book", "language": ["eng"], "isbn": ["0306406152", "9780306406157"], "publish_date": ["2022"]}
    Catalog(monkeypatch, [{**work, "editions": {"docs": [english]}},
                          {**work, "editions": {"docs": [{**english, "language": ["fre"], "title": "Le Livre"}]}}, work])
    found = metadata.search_openlibrary("lone book")
    assert [(b["title"], b["isbn13"], b["published_date"]) for b in found] == [
        ("Lone Book", "9780306406157", "2022"), ("Le Livre Seul", None, "1995"), ("Le Livre Seul", None, "1995")]


# --------------------------------------------------------------------------
# volumes of a series are not editions of one book
# --------------------------------------------------------------------------

@pytest.mark.parametrize("title, story", [
    ("Dune: A Novel", "Dune"),
    ("Dune: a novel (Movie Tie-In)", "Dune"),
    ("Rise: A Chronicles of the Sky Novel", "Rise"),
    ("Tales: Stories", "Tales"),
    ("Cut Short: T", "Cut Short"),
    ("Saga: First Light", "Saga: First Light"),
    ("Dune: The Graphic Novel", "Dune: The Graphic Novel"),
    ("Last Light (Saga, Book 2)", "Last Light"),
    ("Last Light (Signed Edition)", "Last Light (Signed Edition)"),
    (None, ""),
])
def test_only_a_plain_subtitle_is_left_out_of_a_title(title, story):
    assert metadata.story_title(title) == story


def test_volumes_named_after_their_series_stay_apart(client, users, isbns):
    jason = users("jason")
    add_book(client, jason, make_meta("Saga: First Light", isbns.a))
    add_book(client, jason, make_meta("Saga: Last Light", isbns.b))
    add_book(client, jason, make_meta("Saga: First Light: A Novel", isbns.c))
    first, last, again = (books(client, jason)[title]["work_id"] for title in (
        "Saga: First Light", "Saga: Last Light", "Saga: First Light: A Novel"))
    assert first == again != last


def test_volumes_open_library_lumps_together_stay_apart(client, users, isbns):
    jason = users("jason")
    lumped = {"ol_work_key": f"OL{isbns.a}W"}
    add_book(client, jason, make_meta("Saga: First Light (Saga Book 1)", isbns.a, **lumped))
    add_book(client, jason, make_meta("Saga: Last Light", isbns.b, **lumped))
    add_book(client, jason, make_meta("Saga: First Light", isbns.c, **lumped))
    first, last, again = (books(client, jason)[title]["work_id"] for title in (
        "Saga: First Light (Saga Book 1)", "Saga: Last Light", "Saga: First Light"))
    assert first == again != last


def test_series_names_match_however_they_are_written():
    assert len({metadata.series_key(n) for n in ("The Fae Tales", "fae tales", "The Fae Tales Series")}) == 1
    assert metadata.series_key(None) == metadata.series_key("") == ""
