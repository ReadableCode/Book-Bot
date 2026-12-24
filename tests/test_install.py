"""What a phone needs before it will offer the home-screen install."""

import re
import struct


def test_the_manifest_is_installable(client):
    resp = client.get("/manifest.webmanifest")
    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("application/manifest+json")
    manifest = resp.json()
    assert manifest["display"] == "standalone"
    icons = manifest["icons"]
    assert {"192x192", "512x512"} <= {icon["sizes"] for icon in icons}
    assert any(icon.get("purpose") == "maskable" for icon in icons)
    for icon in icons:
        png = client.get(f"/{icon['src']}").content
        assert png.startswith(b"\x89PNG\r\n\x1a\n"), icon
        assert "{}x{}".format(*struct.unpack(">II", png[16:24])) == icon["sizes"]


def test_the_page_carries_the_install_banner(client):
    page = client.get("/").text
    assert '<div id="install-banner" class="install-banner hidden">' in page
    assert "Add to Home Screen" in page  # iPhone: no install api, only the steps
    assert re.search(r'<script src="v/[0-9a-f]+/install.js" defer>', page)
    assert "beforeinstallprompt" in client.get("/install.js").text  # Android: a button
    assert '"install.js"' in client.get("/sw.js").text
