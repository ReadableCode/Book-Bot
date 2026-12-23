"""The cover passthrough. Real covers come from the real catalogs, like the
rest of this suite's reads; only the misbehaving hosts are stubbed."""

import pytest

from app import covers

OPEN_LIBRARY = "https://covers.openlibrary.org/b/id/14627060-M.jpg"
GOOGLE = "http://books.google.com/books/content?id=wrOQLV6xB-wC&printsec=frontcover&img=1&zoom=1"


class FakeResponse:
    def __init__(self, status=200, body=b"x", **headers):
        self.status_code = status
        self.headers = {k.replace("_", "-"): v for k, v in headers.items()}
        self.is_redirect = "Location" in self.headers
        self.body = body

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def iter_content(self, size):
        for i in range(0, len(self.body), size):
            yield self.body[i:i + size]


@pytest.mark.parametrize("src", [OPEN_LIBRARY, GOOGLE])
def test_cover_comes_through(client, users, src):
    resp = client.get("/api/cover", params={"src": src}, headers=users("jason"))
    assert resp.status_code == 200, resp.text
    assert resp.headers["content-type"].startswith("image/")
    assert "private" in resp.headers["cache-control"]
    assert len(resp.content) > 1000


def test_the_service_worker_may_fetch_covers(client):
    """Its fetches count as connections, so img-src alone blanks every cover."""
    policy = client.get("/").headers["Content-Security-Policy"]
    connect = next(p.split() for p in policy.split(";") if p.split()[0] == "connect-src")
    assert {f"https://{host}" for host in covers.HOSTS} < set(connect)


def test_cover_needs_a_login(client):
    assert client.get("/api/cover", params={"src": OPEN_LIBRARY}).status_code == 401


@pytest.mark.parametrize("src", [
    "https://example.com/a.jpg",
    "https://covers.openlibrary.org.example.com/a.jpg",
    "https://covers.openlibrary.org@example.com/a.jpg",
    "https://user:pw@covers.openlibrary.org/a.jpg",
    "https://covers.openlibrary.org:8443/a.jpg",
    "https://covers.openlibrary.org:port/a.jpg",
    "https://archive.org/a.jpg",
    "http://127.0.0.1/a.jpg",
    "file:///etc/passwd",
    "a.jpg",
    "",
])
def test_only_the_catalogs_are_contacted(monkeypatch, src):
    monkeypatch.setattr(covers.requests, "get", lambda *a, **k: pytest.fail("contacted a host"))
    with pytest.raises(covers.CoverError):
        covers.fetch(src)


def test_redirects_stay_with_the_catalogs(monkeypatch):
    asked = []

    def get(url, **kwargs):
        asked.append(url)
        assert kwargs["allow_redirects"] is False
        return FakeResponse(302, Location="http://169.254.169.254/latest/meta-data")

    monkeypatch.setattr(covers.requests, "get", get)
    with pytest.raises(covers.CoverError):
        covers.fetch(OPEN_LIBRARY)
    assert asked == [OPEN_LIBRARY]


@pytest.mark.parametrize("resp", [
    FakeResponse(404, Content_Type="image/jpeg"),
    FakeResponse(200, Content_Type="text/html"),
    FakeResponse(200, Content_Type="image/svg+xml"),
    FakeResponse(200),
    FakeResponse(200, body=b"x" * (covers.MAX_BYTES + 1), Content_Type="image/jpeg"),
])
def test_only_images_of_a_sane_size(monkeypatch, resp):
    monkeypatch.setattr(covers.requests, "get", lambda *a, **k: resp)
    with pytest.raises(covers.CoverError):
        covers.fetch(OPEN_LIBRARY)
