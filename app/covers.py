"""Cover images passed through this server.

An <img> can show a cover straight from the catalog's CDN, but the shelves
view paints covers onto books in WebGL, and a browser only allows that for
images served with a CORS header. Google Books sends none, so the page asks
for those pictures here. Only the catalogs' own hosts are ever contacted.
"""

from urllib.parse import urljoin, urlsplit, urlunsplit

import requests

from . import config

HOSTS = {"books.google.com", "books.googleusercontent.com", "covers.openlibrary.org"}
# Open Library answers with a redirect into the Internet Archive
REDIRECT_HOSTS = HOSTS | {"archive.org"}
REDIRECT_SUFFIX = ".us.archive.org"
# the same places as a Content-Security-Policy source list
CSP_SOURCES = " ".join(f"https://{host}" for host in (*sorted(REDIRECT_HOSTS), f"*{REDIRECT_SUFFIX}"))

TYPES = {"image/jpeg", "image/png", "image/webp", "image/gif"}
MAX_BYTES = 6 * 1024 * 1024
MAX_HOPS = 4


class CoverError(Exception):
    """No picture to give: a bad address, a dead link, or not an image."""


def _checked(url: str, first: bool) -> str:
    """The url over https, if it points somewhere we agreed to go."""
    try:
        parts = urlsplit(url)
        host, port = (parts.hostname or "").lower(), parts.port
    except ValueError as exc:
        raise CoverError("not a cover address") from exc
    allowed = host in HOSTS if first else host in REDIRECT_HOSTS or host.endswith(REDIRECT_SUFFIX)
    if parts.scheme not in ("http", "https") or parts.username or port not in (None, 80, 443) or not allowed:
        raise CoverError("not a cover address")
    return urlunsplit(("https", host, parts.path, parts.query, ""))


def fetch(src: str) -> tuple[bytes, str]:
    """The image at src and its content type."""
    url = _checked(src, first=True)
    for _ in range(MAX_HOPS):
        try:
            with requests.get(url, stream=True, allow_redirects=False, timeout=config.HTTP_TIMEOUT) as resp:
                if resp.is_redirect:
                    url = _checked(urljoin(url, resp.headers["Location"]), first=False)
                    continue
                kind = resp.headers.get("Content-Type", "").split(";")[0].strip().lower()
                if resp.status_code != 200 or kind not in TYPES:
                    raise CoverError("no cover there")
                body = b""
                for chunk in resp.iter_content(65536):
                    body += chunk
                    if len(body) > MAX_BYTES:
                        raise CoverError("cover too large")
                return body, kind
        except requests.RequestException as exc:
            raise CoverError("couldn't reach the cover") from exc
    raise CoverError("too many redirects")
