/* Minimal service worker: network-first with cache fallback for static
   assets, so the app shell opens even with flaky store wifi. API calls are
   never cached. Book covers (open library / google books) get their own
   cache-first store so the shelves view stays instant and works offline.

   Scripts and styles live under /v/<version>/ (app/assets.py), a new
   version on every deploy. Install reads the version off the page and
   precaches that version's files; caching a newer one drops the older. */

const CACHE = "book-bot-v21";
const ASSETS = [
  "style.css", "app.js", "install.js", "shelfphoto.js", "scanner.js", "shelfdata.js", "shelf.js", "shelf3d.js",
  "alcove/view.js", "alcove/books.js", "alcove/covers.js", "alcove/held.js", "alcove/layout.js",
  "alcove/props.js", "alcove/room.js", "alcove/shaders.js", "alcove/stage.js",
  "vendor/zxing.min.js", "vendor/gsap.min.js", "vendor/Flip.min.js",
  "vendor/three.module.min.js", "vendor/three.core.min.js",
];
const VERSIONED = /^\/v\/([^/]+)\//;

const COVER_CACHE = "book-bot-covers-v1";
const COVER_HOSTS = ["covers.openlibrary.org", "books.google.com", "books.googleusercontent.com"];
const COVER_MAX = 400;

self.addEventListener("install", (e) => {
  e.waitUntil(precache().then(() => self.skipWaiting()));
});

async function precache() {
  const cache = await caches.open(CACHE);
  const page = await fetch("/", { cache: "no-cache" });
  const match = (await page.clone().text()).match(/"v\/([^/"]+)\//);
  await cache.put("/", page);
  const files = ["/manifest.webmanifest"];
  if (match) files.push(...ASSETS.map((a) => `/v/${match[1]}/${a}`));
  await cache.addAll(files);
}

// keep one version of the versioned files: the one just fetched
async function dropOtherVersions(cache, version) {
  const keys = await cache.keys();
  await Promise.all(keys.map((req) => {
    const m = new URL(req.url).pathname.match(VERSIONED);
    return m && m[1] !== version ? cache.delete(req) : null;
  }));
}

self.addEventListener("activate", (e) => {
  const keep = [CACHE, COVER_CACHE];
  e.waitUntil(
    caches.keys().then((keys) => Promise.all(keys.filter((k) => !keep.includes(k)).map((k) => caches.delete(k))))
      .then(() => self.clients.claim())
  );
});

self.addEventListener("fetch", (e) => {
  if (e.request.method !== "GET") return;
  const url = new URL(e.request.url);

  // cover images: cache-first (no-cors responses are opaque; that's fine)
  if (COVER_HOSTS.includes(url.hostname)) {
    e.respondWith(coverFetch(e.request));
    return;
  }

  // same-origin static: network-first with cache fallback
  if (url.origin !== self.location.origin || url.pathname.startsWith("/api/")) return;
  e.respondWith(
    fetch(e.request)
      .then((resp) => {
        if (!resp.ok) return resp;
        const copy = resp.clone();
        const version = url.pathname.match(VERSIONED);
        caches.open(CACHE).then(async (c) => {
          await c.put(e.request, copy);
          if (version) await dropOtherVersions(c, version[1]);
        });
        return resp;
      })
      .catch(() => caches.match(e.request))
  );
});

async function coverFetch(req) {
  const cache = await caches.open(COVER_CACHE);
  const hit = await cache.match(req);
  if (hit) return hit;
  const resp = await fetch(req); // a network failure here surfaces as the fetch error
  cache.put(req, resp.clone()).then(() => trimCovers(cache)).catch(() => {});
  return resp;
}

// keep the cover cache bounded — drop oldest entries first
async function trimCovers(cache) {
  const keys = await cache.keys();
  const excess = keys.length - COVER_MAX;
  for (let i = 0; i < excess; i++) await cache.delete(keys[i]);
}
