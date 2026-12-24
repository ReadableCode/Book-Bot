"""Versioned static asset URLs, so a deploy reaches phones at once.

Cloudflare's zone-wide Browser Cache TTL (4 hours) rewrites the origin's
`Cache-Control: no-cache` on .js/.css into `max-age=14400`, so a browser
kept running the old scripts for hours after a deploy, the service
worker's network-first fetch included (it goes through the same HTTP
cache). The HTML is not affected: Cloudflare passes it through uncached.

So the page names every script and stylesheet under `v/<version>/`, where
the version is a hash of the whole static tree: any change to any file
gives every asset a new URL, and no cache can hand back the old one. All
references inside the assets are relative (module imports, import.meta.url,
CSS urls), so they inherit the prefix without being rewritten.

Under the current version the files are served immutable. An old version
(a page opened before the deploy, lazily importing a module) still gets
the current file, with no-cache so it never sits in a cache under that URL.
"""

import hashlib
import os
import re

from starlette.exceptions import HTTPException
from starlette.staticfiles import StaticFiles

PREFIX = "v"
IMMUTABLE = "public, max-age=31536000, immutable"

# <script src="..."> and <link rel="stylesheet" href="...">, relative only
_ASSET_REF = re.compile(
    r'(<script\b[^>]*?\bsrc="|<link\b[^>]*?\brel="stylesheet"[^>]*?\bhref=")(?![a-z][a-z0-9+.-]*:|/)([^"]+)"'
)


def build_version(root: str) -> str:
    """Hash of every file's path and bytes under root."""
    digest = hashlib.sha256()
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames.sort()
        for name in sorted(filenames):
            path = os.path.join(dirpath, name)
            digest.update(os.path.relpath(path, root).encode())
            with open(path, "rb") as fh:
                digest.update(fh.read())
    return digest.hexdigest()[:12]


def render_index(root: str, version: str) -> str:
    """index.html with each script and stylesheet under v/<version>/."""
    with open(os.path.join(root, "index.html"), encoding="utf-8") as fh:
        html = fh.read()
    return _ASSET_REF.sub(lambda m: f'{m.group(1)}{PREFIX}/{version}/{m.group(2)}"', html)


class VersionedStatic(StaticFiles):
    """Serves <version>/<path> from the static tree (mounted at /v)."""

    def __init__(self, directory: str, version: str):
        super().__init__(directory=directory)
        self.version = version

    async def get_response(self, path, scope):
        version, sep, rest = path.partition(os.sep)
        if not sep or not rest:
            raise HTTPException(status_code=404)
        response = await super().get_response(rest, scope)
        response.headers["Cache-Control"] = IMMUTABLE if version == self.version else "no-cache"
        return response
