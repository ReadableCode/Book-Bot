/* shelf3d.js: the "shelves" tab as a firelit alcove around an enchanted
   rose. Only books in the library stand on its shelves, wearing their real
   covers. Sorting sends them through the air to new places, a tap brings
   one to hand and opens its sheet, and the wishlist and reading log lie on
   the two tables. A tap on a window or on the rose moves in close, and the
   whole thing can fill the screen. The room itself lives in alcove/ and is fetched the first
   time the tab opens. Falls back to the DOM bookcase (ShelfDOM) when WebGL
   isn't available. Reuses app.js globals (api, token, authorsOf,
   openShelfBook, openReadSheet, openDeskListSheet). */

(() => {
  "use strict";

  /* ---------- shared config (kept in step with the DOM fallback) ---------- */

  const FORMAT_ORDER = ["hardcover", "paperback", "mass market", "special edition", "ebook", "audiobook", "other", "unknown"];
  const ENRICH_ROUNDS = 6;
  const ENRICH_BATCH = 12;
  const HOURS = ["morning", "dusk", "candlelight"];
  const HOUR_KEY = "bookbot_shelves_light";

  /* ---------- dom ---------- */

  const $id = (id) => document.getElementById(id);
  const viewEl = $id("view-shelves");
  const countEl = $id("shelves-count");
  const worldEl = $id("world3d");
  const caseEl = $id("bookcase");
  const hintEl = $id("world3d-hint");
  const focusEl = $id("world3d-focus");
  const stopsEl = $id("world3d-stops");
  const lightEl = $id("world3d-light");
  const fullEl = $id("world3d-full");
  const veilEl = $id("world3d-veil");
  const sheetEl = $id("sheet");

  const reducedMotion = () => window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  const coarsePointer = () => window.matchMedia("(pointer: coarse)").matches;
  const viewVisible = () => !viewEl.classList.contains("hidden");

  /* ---------- grouping (same rules as the DOM fallback) ---------- */

  const firstAuthor = (b) => authorsOf(b).split(",")[0].trim();
  const surnameOf = (b) => firstAuthor(b).split(/\s+/).at(-1).toLowerCase() || "~";
  const byTitle = (a, b) => (a.title || "").toLowerCase().localeCompare((b.title || "").toLowerCase());
  const byAuthorTitle = (a, b) => surnameOf(a).localeCompare(surnameOf(b)) || byTitle(a, b);
  const byDateTitle = (a, b) =>
    (a.published_date || "9999").localeCompare(b.published_date || "9999") || byTitle(a, b);
  const fmtRank = (key) => {
    const i = FORMAT_ORDER.indexOf(key);
    return i === -1 ? FORMAT_ORDER.length : i;
  };

  const KEYS = {
    genre: (b) => (b.genre || "").trim().toLowerCase() || "uncategorized",
    format: (b) => b.format || "unknown",
    read: (b) => (b._read === "read" ? "read" : "unread"),
    author: (b) => firstAuthor(b) || "unknown author",
  };

  const GROUP_ORDER = {
    genre: (a, b) => (a.key === "uncategorized") - (b.key === "uncategorized")
      || b.items.length - a.items.length || a.key.localeCompare(b.key),
    format: (a, b) => fmtRank(a.key) - fmtRank(b.key),
    read: (a, b) => (a.key === "read" ? 0 : 1) - (b.key === "read" ? 0 : 1),
    author: (a, b) => surnameOf(a.items[0]).localeCompare(surnameOf(b.items[0]))
      || a.key.toLowerCase().localeCompare(b.key.toLowerCase()),
  };

  // what the brass plaque says
  function labelOf(key, mode) {
    if (mode === "author") return key.split(/\s+/).at(-1);
    return key.replace(/(^|[\s-])\p{L}/gu, (m) => m.toUpperCase());
  }

  function computeGroups(books, mode) {
    const map = new Map();
    for (const b of books) {
      const key = KEYS[mode](b);
      if (!map.has(key)) map.set(key, []);
      map.get(key).push(b);
    }
    const groups = [...map].map(([key, items]) => ({ key, label: labelOf(key, mode), items }));
    groups.forEach((g) => g.items.sort(mode === "author" ? byDateTitle : byAuthorTitle));
    return groups.sort(GROUP_ORDER[mode]);
  }

  /* ---------- state ---------- */

  let view = null;             // the room, once it has loaded
  let books = null;            // cached library items (null until first load)
  let mode = "genre";
  let loading = false;
  let pendingEnter = false;
  let enriching = false;
  let enrichDone = false;
  let wishSyncing = false;
  const tried = new Set();     // trophies sent to the wishlist since the page loaded
  let shown = false;           // books have been on the shelves at least once
  let piles = null;            // what lies on the tables
  let pilesSig = "";

  /* ---------- words over the picture ---------- */

  function setHint(text) {
    hintEl.textContent = text;
    hintEl.classList.remove("gone");
    clearTimeout(setHint.timer);
    setHint.timer = setTimeout(() => hintEl.classList.add("gone"), 7000);
  }

  function setFocus(hit) {
    focusEl.classList.toggle("on", !!hit);
    if (!hit) return;
    if (hit.ledger) {
      focusEl.textContent = hit.ledger === "wishlist"
        ? "the wishlist: browse, add and remove books"
        : "the reading log: browse and add books";
      return;
    }
    if (hit.place) {
      focusEl.textContent = hit.near ? "step back" : hit.place === "rose" ? "the enchanted rose" : "look outside";
      return;
    }
    const where = hit.kind === "wishlist" ? " · wishlist"
      : hit.kind === "reading" ? " · reading log"
      : hit.b.ghost ? " · trophy: read, not owned" : "";
    focusEl.textContent = `${hit.b.title || "untitled"} · ${authorsOf(hit.b) || "unknown author"}${where}`;
  }

  function setStops(stops) {
    stopsEl.replaceChildren(...stops.map((stop) => {
      const btn = document.createElement("button");
      const n = document.createElement("span");
      n.textContent = stop.count;
      btn.append(stop.label, " ", n);
      btn.addEventListener("click", () => {
        view.visit(stop.rows);
        hintEl.classList.add("gone");
        stopsEl.querySelectorAll("button").forEach((b) => b.classList.toggle("on", b === btn));
      });
      return btn;
    }));
  }

  /* ---------- the hour ---------- */

  function setHour(n, now) {
    lightEl.dataset.hour = HOURS[n];
    lightEl.title = `${HOURS[n]} (tap for ${HOURS[(n + 1) % HOURS.length]})`;
    lightEl.setAttribute("aria-label", `light: ${HOURS[n]}`);
    view?.setHour(n, now);
  }

  const keptHour = () => {
    const i = HOURS.indexOf(localStorage.getItem(HOUR_KEY));
    return i === -1 ? HOURS.indexOf("candlelight") : i;
  };

  lightEl.addEventListener("click", () => {
    const n = (HOURS.indexOf(lightEl.dataset.hour) + 1) % HOURS.length;
    localStorage.setItem(HOUR_KEY, HOURS[n]);
    setHour(n);
  });
  setHour(keptHour());

  /* ---------- full screen ---------- */

  const root = document.documentElement;
  const isFull = () => root.classList.contains("shelves-full");

  /* the class alone makes the room cover the page, so this works where the
     browser has no full screen of its own to give (iPhone) */
  function setFull(on) {
    root.classList.toggle("shelves-full", on);
    fullEl.title = on ? "leave full screen (f)" : "full screen (f)";
    fullEl.setAttribute("aria-label", on ? "leave full screen" : "full screen");
    if (on && !document.fullscreenElement) root.requestFullscreen?.({ navigationUI: "hide" }).catch(() => { /* the class is enough */ });
    if (!on && document.fullscreenElement) document.exitFullscreen();
  }
  setFull(false);
  fullEl.addEventListener("click", () => setFull(!isFull()));
  document.addEventListener("fullscreenchange", () => { if (!document.fullscreenElement && isFull()) setFull(false); });
  document.addEventListener("keydown", (e) => {
    if (!viewVisible() || !view || e.metaKey || e.ctrlKey || e.altKey || !sheetEl.classList.contains("hidden")) return;
    if (/^(INPUT|TEXTAREA|SELECT)$/.test(e.target?.tagName)) return;
    if (e.code === "KeyF") setFull(!isFull());
    else if (e.code === "Escape" && isFull() && !view.focused) setFull(false);
  });

  /* ---------- the room ---------- */

  // a cheap look at whether this browser can draw it, before fetching any of it
  function canDraw() {
    const gl = document.createElement("canvas").getContext("webgl2");
    const ok = !!gl && !!gl.getExtension("EXT_color_buffer_float") && "DecompressionStream" in window;
    gl?.getExtension("WEBGL_lose_context")?.loseContext();
    return ok;
  }

  let opening = null;
  const openRoom = () => (opening ??= buildRoom());

  async function buildRoom() {
    veilEl.textContent = "lighting the candles…";
    const { View } = await import("./alcove/view.js");
    const room = new View(worldEl, {
      calm: reducedMotion,
      headers: () => (token ? { Authorization: `Bearer ${token}` } : {}),
      on: {
        tap: present,
        ledger: (kind) => openDeskListSheet(kind),
        hover: setFocus,
        touch: () => hintEl.classList.add("gone"),
        place: (near) => {
          setFocus(null);
          stopsEl.querySelectorAll("button").forEach((b) => b.classList.remove("on"));
          if (near) setHint(coarsePointer() ? "tap to step back" : "click to step back");
        },
      },
    });
    room.setHour(keptHour(), true);
    await room.load((share) => { veilEl.style.setProperty("--share", share); });
    view = room;
    worldEl.classList.add("ready");
    setHint(coarsePointer()
      ? "swipe to look round · pinch to lean in · tap a book"
      : "drag to look round · scroll to lean in · click a book");
    view.setRunning(!document.hidden && viewVisible());

    document.addEventListener("visibilitychange", () => view.setRunning(!document.hidden && viewVisible()));
    new MutationObserver(() => {
      view.setRunning(!document.hidden && viewVisible());
      if (viewVisible()) view.resize(); else if (isFull()) setFull(false);
    }).observe(viewEl, { attributes: true, attributeFilter: ["class"] });
    new MutationObserver(sheetMoved).observe(sheetEl, { attributes: true, attributeFilter: ["class"] });
  }

  // a book comes to hand, then its own sheet opens beside it
  function present(rec) {
    setFocus(null);
    document.body.classList.add("holding-book");
    view.held.lift(rec, async () => {
      view.cover = sheetEl;
      const read = rec.kind === "reading" ? rec.item : rec.b._readItem;   // a trophy's editor is its reading entry
      await (read ? openReadSheet(read) : openShelfBook(rec.item || rec.b));
      sheetMoved();             // it never opened: the book goes back
    });
  }

  function sheetMoved() {
    if (!sheetEl.classList.contains("hidden")) return;
    document.body.classList.remove("holding-book");
    view.cover = null;
    view.held.release();
    // whatever was edited may have changed shelf, moved between library,
    // wishlist and reading log, or gone: fetch again, and books fly to match
    setTimeout(() => { if (viewVisible() && sheetEl.classList.contains("hidden")) enter(); }, 1200);
  }

  function regroup(move) {
    if (!books || !view) return;
    setFocus(null);
    const groups = computeGroups(books, mode), n = books.length;
    setStops(view.shelve(books, groups, { run: mode === "author", move: move && shown }));
    shown = true;
    veilEl.textContent = n ? "" : "no books yet. scan a barcode and the shelves start to fill";
    worldEl.classList.toggle("bare", !n);
    countEl.textContent = !n ? "no books yet"
      : `${n} book${n === 1 ? "" : "s"} · ${mode === "author" ? "a to z by author" : `${groups.length} ${groups.length === 1 ? "group" : "groups"}`}`;
  }

  // the wishlist and reading log go out again when they have changed
  function seatTables(wishlist, reads) {
    const sig = `${wishlist.map((b) => `${b.id}:${b.added_at}`).join("|")}//${
      reads.map((r) => `${r.work_id}:${r.status}:${r.rating || ""}:${r.finished_at || ""}`).join("|")}`;
    piles = { wishlist, reading: reads };
    if (sig !== pilesSig && view?.seat(piles)) pilesSig = sig;
  }

  /* ---------- data plumbing (same flow as the DOM fallback) ---------- */

  const sigOf = (list) => list
    .map((b) => `${b.id}:${b.genre ?? ""}:${b.format ?? ""}:${b._read ?? ""}:${b.title ?? ""}:${b.cover_url ?? ""}`).sort().join("|");

  async function enrichGenres() {
    if (enriching || enrichDone || !books || !books.length) return;
    enriching = true;
    try {
      for (let round = 0; round < ENRICH_ROUNDS; round++) {
        const res = await api("/api/enrich/genres", {
          method: "POST",
          body: JSON.stringify({ limit: ENRICH_BATCH }),
        });
        const updated = res.updated || [];
        if (updated.length) {
          const genreById = new Map(updated.map((u) => [u.id, u.genre]));
          for (const b of books) if (genreById.has(b.id)) b.genre = genreById.get(b.id);
          if (mode === "genre" && viewVisible()) regroup(true);
        }
        if (!res.remaining) { enrichDone = true; break; }
      }
    } catch {
      enrichDone = true;
    }
    enriching = false;
  }

  async function enter() {
    view?.setRunning(!document.hidden && viewVisible());
    if (loading) { pendingEnter = true; return; }  // re-run with the latest scope after
    const first = !books;
    if (first) countEl.textContent = "unlocking the library…";
    loading = true;
    const room = openRoom().catch((err) => err);     // fetched alongside the books
    let lib, wl, rd;
    try {
      [lib, wl, rd] = await Promise.all([
        api(`/api/books?status=library${shelfLibraryScope()}`),
        api(`/api/books?status=wishlist${shelfLibraryScope()}`),
        api("/api/reads"),
      ]);
    } catch (err) {
      loading = false;
      if (first) countEl.textContent = `couldn't load the library: ${err.message}`;
      if (pendingEnter) { pendingEnter = false; enter(); }
      return;
    }
    const failed = await room;
    loading = false;
    if (failed) { giveUp(failed); return; }
    if (pendingEnter) { pendingEnter = false; enter(); return; }  // scope changed mid-fetch

    const items = lib.items || [];
    const wishlist = (wl.items || [])
      .sort((a, b) => (b.added_at || "").localeCompare(a.added_at || ""));
    const rank = { reading: 0, read: 1, want_to_read: 2 };
    const reads = (rd.items || []).sort((a, b) =>
      (rank[a.status] ?? 3) - (rank[b.status] ?? 3) ||
      (b.finished_at || b.started_at || "").localeCompare(a.finished_at || a.started_at || ""));

    // annotate shelved books with my read state (the "read" sort keys on it)
    const readByWork = new Map(reads.map((r) => [String(r.work_id), r.status]));
    for (const b of items) b._read = readByWork.get(String(b.work_id)) || "";

    // trophies: read, but no physical copy. They stand on the shelves as ghosts
    const trophies = reads
      .filter((r) => r.status === "read" && !r.owned_physical)
      .map((r) => ({
        id: `trophy-${r.work_id}`,
        title: r.title,
        authors: r.authors,
        cover_url: r.cover_url,
        ghost: true,
        _read: "read",
        _readItem: r,
      }));

    const fresh = [...items, ...trophies], changed = !books || sigOf(fresh) !== sigOf(books);
    books = fresh;
    if (changed || !shown) regroup(!first);
    seatTables(wishlist, reads);

    // every trophy belongs on the wishlist too: file the missing ones
    if (!wishSyncing) {
      const wished = new Set(wishlist.map((w) => String(w.work_id)));
      // each is filed once, so taking it off the list sticks
      const key = `bookbot_filed_${me?.username}`;
      let filed = [];
      try { filed = JSON.parse(localStorage.getItem(key) || "[]"); } catch { /* start empty */ }
      const keep = (r) => {
        if (filed.includes(String(r.work_id))) return;
        filed.push(String(r.work_id));
        localStorage.setItem(key, JSON.stringify(filed));
      };
      trophies.forEach((t) => { if (wished.has(String(t._readItem.work_id))) keep(t._readItem); });
      const missing = trophies.map((t) => t._readItem)
        .filter((r) => !filed.includes(String(r.work_id)) && !tried.has(String(r.work_id)));
      if (missing.length) {
        wishSyncing = true;
        missing.forEach((r) => tried.add(String(r.work_id)));
        Promise.all(missing.map((t) => api("/api/books", {
          method: "POST",
          body: JSON.stringify({
            status: "wishlist",
            metadata: {
              title: t.title,
              authors: (t.authors || "").split(",").map((s) => s.trim()).filter(Boolean),
              cover_url: t.cover_url,
            },
            library_id: typeof targetLibraryId === "function" ? targetLibraryId() : null,
          }),
        }).then(() => keep(t), () => { /* one failed filing shouldn't block the rest */ })))
          .then(() => {
            wishSyncing = false;
            if (viewVisible()) enter();   // one bounded pass to lay the table again
          });
      }
    }

    enrichGenres();
  }

  function setMode(m) {
    if (m === mode) return;
    mode = m;
    regroup(true);
  }

  /* ---------- choose implementation + wire the segmented control ---------- */

  const alcove = { enter, setMode };
  let impl = alcove;
  caseEl.classList.add("hidden");
  worldEl.classList.remove("hidden");

  // the DOM bookcase takes over: no WebGL, or the room could not be fetched
  function giveUp(err) {
    console.warn("shelf3d: falling back to DOM shelves:", err);
    worldEl.classList.add("hidden");
    caseEl.classList.remove("hidden");
    // it doesn't know the read/unread grouping
    document.querySelector('#shelf-mode .seg-btn[data-mode="read"]')?.classList.add("hidden");
    impl = window.ShelfDOM;
    if (mode !== "genre") impl.setMode(mode === "read" ? "genre" : mode);
    if (viewVisible()) impl.enter();
  }
  if (!canDraw()) giveUp(new Error("no WebGL 2"));

  document.querySelectorAll("#shelf-mode .seg-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.querySelectorAll("#shelf-mode .seg-btn").forEach((b) => {
        const on = b === btn;
        b.classList.toggle("active", on);
        b.setAttribute("aria-selected", String(on));
      });
      impl.setMode(btn.dataset.mode);
    });
  });

  window.Shelf = { enter: () => impl.enter(), get view() { return view; } };
})();
