/* shelf.js — DOM fallback for the "shelves" tab: a CSS 3D virtual bookcase.
   Books are grouped by genre / format / author and GSAP Flip animates them
   fluidly between groupings. The primary renderer is the WebGL world in
   shelf3d.js; this implementation is used only when WebGL is unavailable
   (shelf3d.js picks one and owns window.Shelf plus the mode buttons).
   Loads after app.js and shelfdata.js and reuses their globals (api, esc,
   authorsOf, openEditionSheet, groupBooks, enrichBooks). */

(() => {
  "use strict";

  if (window.gsap && window.Flip) gsap.registerPlugin(Flip);

  /* ---------- config ---------- */

  // muted book-cloth colors that sit comfortably on the navy background
  const PALETTE = [
    "#6e3b3f", // oxblood
    "#7a4a33", // brick
    "#2f5d43", // forest
    "#55603a", // moss
    "#8a6d3b", // ochre
    "#3b5372", // slate blue
    "#2f5b5e", // deep teal
    "#5d3b5e", // plum
    "#4b3a63", // aubergine
    "#71543e", // leather
  ];

  /* ---------- state ---------- */

  let books = null;          // cached library items (null until first load)
  let mode = "genre";
  let loading = false;
  let firstRender = true;
  let activeFlip = null;
  let lastPerRow = 0;
  let resizeTimer = 0;

  const nodes = new Map();   // edition id -> persistent .book3d element

  const caseEl = document.getElementById("bookcase");
  const countEl = document.getElementById("shelves-count");
  const viewEl = document.getElementById("view-shelves");

  const reducedMotion = () => window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  const canFlip = () => !!(window.gsap && window.Flip) && !reducedMotion();
  const viewVisible = () => !viewEl.classList.contains("hidden");

  /* ---------- covers ---------- */

  // upgrade cover urls to shelf resolution: open library -M -> -L,
  // google books thumbnails -> zoom=1 without the page-curl overlay.
  function upgradeCover(raw) {
    if (!raw) return "";
    try {
      const u = new URL(raw);
      if (u.hostname === "covers.openlibrary.org") {
        u.protocol = "https:";
        u.pathname = u.pathname.replace(/-M(\.jpg)$/i, "-L$1");
      } else if (u.hostname.endsWith("books.google.com") || u.hostname.endsWith("books.googleusercontent.com")) {
        u.protocol = "https:";
        u.searchParams.set("zoom", "1");
        u.searchParams.delete("edge");
      }
      return u.toString();
    } catch {
      return raw;
    }
  }

  // warm the browser cache so regroup animations never pop in covers
  function preloadCovers() {
    for (const b of books) {
      const src = upgradeCover(b.cover_url);
      if (src) new Image().src = src;
    }
  }

  /* ---------- cloth tint ---------- */

  function hashStr(s) {
    let h = 0;
    for (let i = 0; i < s.length; i++) h = (h * 31 + s.charCodeAt(i)) | 0;
    return Math.abs(h);
  }

  function clothOf(b) {
    return PALETTE[hashStr(`${b.title || ""}|${authorsOf(b)}`) % PALETTE.length];
  }

  // multiply a #rrggbb color's channels by f (darken < 1 < lighten)
  function shade(hex, f) {
    const n = parseInt(hex.slice(1), 16);
    const ch = (x) => Math.max(0, Math.min(255, Math.round(x * f)));
    return `rgb(${ch(n >> 16)},${ch((n >> 8) & 255)},${ch(n & 255)})`;
  }

  /* ---------- book nodes ---------- */

  // one persistent DOM node per edition, moved (never recreated) between
  // shelves so Flip can track identity across regroups
  function nodeFor(b) {
    let el = nodes.get(b.id);
    if (el) return el;

    const th = Math.max(10, Math.min(30, (b.page_count || 448) / 28)); // spine thickness, px
    const cloth = clothOf(b);
    const title = b.title || "untitled";
    const authors = authorsOf(b);
    const cover = upgradeCover(b.cover_url);

    el = document.createElement("div");
    el.className = "book3d";
    el.dataset.id = b.id;
    el.style.setProperty("--th", `${th.toFixed(1)}px`);
    el.style.setProperty("--cloth", cloth);
    el.style.setProperty("--cloth-deep", shade(cloth, 0.55));
    el.style.setProperty("--cloth-lite", shade(cloth, 1.35));
    el.setAttribute("role", "button");
    el.setAttribute("tabindex", "0");
    el.setAttribute("aria-label", authors ? `${title} — ${authors}` : title);

    el.innerHTML = `
      <div class="book3d-inner">
        <div class="bf-top"></div>
        <div class="bf-spine"><span>${esc(title)}</span></div>
        <div class="bf-front${cover ? "" : " cloth"}">
          ${cover ? `<img class="bf-cover" src="${esc(cover)}" alt="" loading="lazy" decoding="async">` : ""}
          <div class="bf-cloth">
            <div class="bf-cloth-title">${esc(title)}</div>
            <div class="bf-cloth-rule"></div>
            <div class="bf-cloth-author">${esc(authors)}</div>
          </div>
        </div>
      </div>`;

    const img = el.querySelector(".bf-cover");
    if (img) {
      // broken cover -> swap to the cloth-bound front, keep the node
      img.addEventListener("error", () => el.querySelector(".bf-front").classList.add("cloth"), { once: true });
    }

    const open = () => openShelfBook(b);
    el.addEventListener("click", open);
    el.addEventListener("keydown", (e) => {
      if (e.key === "Enter" || e.key === " ") { e.preventDefault(); open(); }
    });

    nodes.set(b.id, el);
    return el;
  }

  /* ---------- layout ---------- */

  // how many books fit per shelf row at the current viewport width
  function booksPerRow() {
    const cs = getComputedStyle(caseEl);
    const inner = caseEl.clientWidth - parseFloat(cs.paddingLeft) - parseFloat(cs.paddingRight);
    const probe = document.createElement("div");
    probe.className = "book3d";
    probe.style.cssText = "position:absolute;visibility:hidden;pointer-events:none;";
    caseEl.appendChild(probe);
    const bookW = probe.offsetWidth || 72;
    probe.remove();
    const gap = parseFloat(cs.getPropertyValue("--shelf-gap")) || 8;
    return Math.max(2, Math.floor((inner + gap) / (bookW + gap)));
  }

  // tear down the shelf containers and re-seat every book node in its
  // new slot; the nodes themselves persist (see nodeFor)
  function build() {
    lastPerRow = booksPerRow();
    const groups = groupBooks(books, mode);
    caseEl.textContent = "";
    const frag = document.createDocumentFragment();

    for (const g of groups) {
      const groupEl = document.createElement("div");
      groupEl.className = "shelf-group";

      const label = document.createElement("div");
      label.className = "shelf-label";
      label.dataset.flipId = `lbl:${g.key}`; // lets Flip glide a label whose group moved
      label.innerHTML = `<span class="slashes">//</span> ${esc(g.key)} <span class="shelf-n">${g.items.length}</span>`;
      groupEl.appendChild(label);

      for (let i = 0; i < g.items.length; i += lastPerRow) {
        const shelf = document.createElement("div");
        shelf.className = "shelf";
        const row = document.createElement("div");
        row.className = "shelf-books";
        for (const b of g.items.slice(i, i + lastPerRow)) row.appendChild(nodeFor(b));
        shelf.appendChild(row);
        groupEl.appendChild(shelf);
      }
      frag.appendChild(groupEl);
    }
    caseEl.appendChild(frag);

    const n = books.length, s = groups.length;
    countEl.textContent = `${n} book${n === 1 ? "" : "s"} · ${s} shel${s === 1 ? "f" : "ves"}`;
  }

  /* ---------- animation ---------- */

  function cascade() {
    activeFlip = gsap.from("#bookcase .book3d", {   // a regroup finishes it first
      y: -10, opacity: 0, duration: 0.4, ease: "power2.out",
      stagger: { amount: 0.4 },
      clearProps: "transform,opacity",
    });
  }

  // the money shot: capture layout, rebuild, and let Flip animate every
  // book (and label) from its old slot to its new one
  function regroup(animate) {
    if (!books) return;
    if (!books.length) {
      caseEl.innerHTML = `<div class="empty">no books in the library yet — scan a barcode and they'll appear here, standing on their shelf.</div>`;
      countEl.textContent = "";
      return;
    }

    if (activeFlip) { activeFlip.progress(1).kill(); activeFlip = null; }

    if (!animate || !canFlip()) {
      build();
      if (firstRender && canFlip()) cascade();
      firstRender = false;
      return;
    }

    const state = Flip.getState(".book3d, .shelf-label", { props: "opacity" });
    build();
    activeFlip = Flip.from(state, {
      duration: 0.65,
      ease: "power3.inOut",
      absolute: true,
      nested: true,
      stagger: 0.004,
      onEnter: (els) => gsap.fromTo(els,
        { opacity: 0, y: -14 },
        { opacity: 1, y: 0, duration: 0.35, ease: "power2.out", clearProps: "y" }),
      onLeave: (els) => gsap.to(els, { opacity: 0, duration: 0.25 }),
      onComplete: () => { activeFlip = null; },
    });
    firstRender = false;
  }

  /* ---------- entry / events ---------- */

  // grouping-relevant fingerprint: refresh only re-renders when it changes
  const sigOf = (list) =>
    list.map((b) => `${b.id}:${b.genre ?? ""}:${b.series_key ?? ""}:${b.series_position ?? ""}:${b.format ?? ""}`).sort().join("|");

  let pendingEnter = false;

  async function enter() {
    if (loading) { pendingEnter = true; return; }  // re-run with the latest scope after
    const first = !books;
    if (first) {
      caseEl.innerHTML = `<div class="empty">loading the shelves…</div>`;
      countEl.textContent = "";
    } else {
      regroup(false); // instant re-seat from cache; the refresh below folds in
    }
    loading = true;
    let fresh;
    try {
      const data = await api(`/api/books?status=library${shelfLibraryScope()}`);
      fresh = data.items || [];
    } catch (err) {
      loading = false;
      // a failed refresh keeps showing the cached shelves
      if (first) caseEl.innerHTML = `<div class="empty">couldn't load the library — ${esc(err.message)}</div>`;
      if (pendingEnter) { pendingEnter = false; enter(); }
      return;
    }
    loading = false;
    if (pendingEnter) { pendingEnter = false; enter(); return; }  // scope changed mid-fetch
    if (first || sigOf(fresh) !== sigOf(books)) {
      books = fresh;
      preloadCovers();
      regroup(!first); // first build cascades in; refreshes glide books around
    } else {
      books = fresh;
    }
    enrichBooks(() => books, () => { if (viewVisible()) regroup(true); });
  }

  function setMode(m) {
    if (m === mode) return;
    mode = m;
    regroup(true);
  }

  window.addEventListener("resize", () => {
    if (!books || !books.length || !viewVisible()) return;
    clearTimeout(resizeTimer);
    resizeTimer = setTimeout(() => {
      if (booksPerRow() !== lastPerRow) regroup(true); // re-chunk rows with the same fluid motion
    }, 160);
  });

  window.ShelfDOM = { enter, setMode };
})();
