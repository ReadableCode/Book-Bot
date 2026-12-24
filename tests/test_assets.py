"""Scripts and styles load from versioned URLs, so a deploy reaches phones
at once instead of after Cloudflare's 4-hour browser cache runs out."""

import re

from app import assets, main


def test_every_script_and_stylesheet_is_versioned(client):
    page = client.get("/").text
    version = main.ASSET_VERSION
    scripts = re.findall(r'<script\b[^>]*\bsrc="([^"]+)"', page)
    styles = re.findall(r'<link\b[^>]*rel="stylesheet"[^>]*href="([^"]+)"', page)
    assert scripts and styles
    for src in scripts + styles:
        assert src.startswith(f"{assets.PREFIX}/{version}/"), src
    assert 'href="manifest.webmanifest"' in page  # the manifest keeps its scope at /


def test_the_current_version_is_immutable_and_an_old_one_is_not(client):
    current = client.get(f"/v/{main.ASSET_VERSION}/shelfphoto.js")
    assert current.status_code == 200
    assert "shelfCropBlob" in current.text
    assert current.headers["cache-control"] == assets.IMMUTABLE
    old = client.get("/v/000000000000/alcove/view.js")
    assert old.status_code == 200
    assert old.headers["cache-control"] == "no-cache"
    assert client.get(f"/v/{main.ASSET_VERSION}/nope.js").status_code == 404
    assert client.get("/v/").status_code == 404
    assert client.get("/shelfphoto.js").headers["cache-control"] == "no-cache"
    assert client.get("/").headers["cache-control"] == "no-cache"


def test_the_version_follows_the_files(tmp_path):
    (tmp_path / "app.js").write_text("one")
    first = assets.build_version(str(tmp_path))
    assert assets.build_version(str(tmp_path)) == first
    (tmp_path / "app.js").write_text("two")
    assert assets.build_version(str(tmp_path)) != first
