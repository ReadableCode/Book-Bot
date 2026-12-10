"""Shelf photos: Claude reads the spines for real (through the Claude Code
CLI bundled in claude-agent-sdk, on this machine's Claude sign-in or
CLAUDE_CODE_OAUTH_TOKEN). The catalog lookup is stubbed like every other
external metadata call in this suite. tests/fixtures/shelf.png is a
rendered shelf of ten known books."""

import json
from pathlib import Path

from conftest import RUN_MARKER, make_norm_key

from app import config, metadata, shelf

SHELF_PNG = Path(__file__).parent / "fixtures" / "shelf.png"
SHELF_TITLES = [
    "The Hobbit", "Dune", "Hatchet", "The Giver", "Project Hail Mary",
    "Circe", "Educated", "The Martian", "Piranesi", "Station Eleven",
]


def test_parse_line_tolerates_model_noise():
    assert shelf.parse_line("```json") is None
    assert shelf.parse_line("") is None
    assert shelf.parse_line('{"title": "Dune", "author": "Frank Herbert", "confidence": "high"},') == {
        "title": "Dune", "author": "Frank Herbert", "confidence": "high", "spine": None}
    assert shelf.parse_line('{"title": "  ", "author": null, "confidence": "low"}')["title"] is None


def test_shelf_photo_is_allowlisted(client, users, monkeypatch):
    jason = users("jason")
    monkeypatch.setattr(config, "SHELF_PHOTO_USERS", set())
    assert client.get("/api/me", headers=jason).json()["shelf_photo"] is False
    resp = client.post("/api/shelf", headers={**jason, "Content-Type": "image/png"},
                       content=SHELF_PNG.read_bytes())
    assert resp.status_code == 403


def test_shelf_photo_streams_spines_in_shelf_order(client, users, monkeypatch):
    jason = users("jason")
    monkeypatch.setattr(config, "SHELF_PHOTO_USERS", {users.name("jason")})
    assert client.get("/api/me", headers=jason).json()["shelf_photo"] is True
    monkeypatch.setattr(metadata, "search_spine", lambda title, author, limit=5: [
        {"title": title, "authors": [RUN_MARKER], "isbn13": None,
         "norm_key": make_norm_key(title)}])

    resp = client.post("/api/shelf", headers={**jason, "Content-Type": "image/png"},
                       content=SHELF_PNG.read_bytes())
    assert resp.status_code == 200, resp.text
    events = [json.loads(line) for line in resp.text.splitlines() if line.strip()]
    assert not [e for e in events if e["type"] == "error"], events

    spines = [e for e in events if e["type"] == "spine"]
    assert [e["i"] for e in spines] == list(range(len(spines)))
    assert [e["spine"]["title"] for e in spines] == SHELF_TITLES
    assert {e["i"] for e in events if e["type"] == "match"} == set(range(len(SHELF_TITLES)))
    assert events[-1]["type"] in ("match", "read_done")
    assert any(e == {"type": "read_done", "count": len(SHELF_TITLES)} for e in events)


def test_shelf_rejects_non_images(client, users, monkeypatch):
    jason = users("jason")
    monkeypatch.setattr(config, "SHELF_PHOTO_USERS", {users.name("jason")})
    resp = client.post("/api/shelf", headers={**jason, "Content-Type": "text/plain"}, content=b"hi")
    assert resp.status_code == 415


def test_shelf_books_go_in_as_work_level_editions(client, users, isbns):
    """A spine names the book, not the printing: the shelf-photo add uses
    new_edition, so the catalog match's isbn is never stamped onto the copy
    on the shelf, and a second photo of the same shelf adds nothing new."""
    from conftest import make_meta

    jason = users("jason")
    meta = make_meta("Spine Book", isbns.a)
    body = {"status": "library", "metadata": meta, "format": "hardcover", "new_edition": True}
    first = client.post("/api/books", headers=jason, json=body).json()
    assert first["existed"] is False
    assert first["book"]["format"] == "hardcover"
    assert not first["book"].get("isbn13")
    again = client.post("/api/books", headers=jason, json=body).json()
    assert again["existed"] is True
    assert again["book"]["id"] == first["book"]["id"]
    # the paperback next to the hardback is a new copy, not a duplicate
    paper = client.post("/api/books", headers=jason, json={**body, "format": "paperback"}).json()
    assert paper["existed"] is False
    assert paper["book"]["id"] != first["book"]["id"]
    shelved = client.get("/api/books?status=library", headers=jason).json()["items"]
    assert sorted(b["format"] for b in shelved) == ["hardcover", "paperback"]


def test_shelf_refuses_api_billing(monkeypatch):
    """Shelf photos run on the Claude subscription only: any variable that
    would make the CLI bill per token stops the call before it starts."""
    import asyncio

    import pytest

    for name in shelf.API_BILLING_ENV:
        monkeypatch.delenv(name, raising=False)
    shelf.check_subscription_only()
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-not-a-real-key")

    async def first_spine():
        async for spine in shelf.read_spines("", "image/png"):
            return spine

    with pytest.raises(shelf.ShelfError, match="ANTHROPIC_API_KEY"):
        asyncio.run(first_spine())
