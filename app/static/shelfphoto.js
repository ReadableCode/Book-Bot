/* Shelf photo: photograph one shelf, Claude reads the spines (server side,
   /api/shelf), and the list comes back in shelf order for a check before
   anything is added. Each row carries its own binding radios; "binding for
   all" sets every row at once so only the exceptions need a tap. A wrong
   match is fixed in a picker sheet: every catalog match as a card, plus a
   catalog search, and a tap on a card puts that book in the row.

   Books go in as work-level editions (new_edition): a spine shows which
   book it is, not which printing, so the catalog's isbn for some other
   printing is never stamped onto the copy on the shelf. A later barcode
   scan of that copy still finds it as "you have this book: hardcover". */

const SHELF_BINDINGS = ["paperback", "hardcover"];
const SHELF_MAX_EDGE = 2576; // the model's full-resolution long edge
const SHELF_KEY = "bookbot_shelf_review";

let shelfState = null; // {status, binding, reading, error, rows: [...]}
try { shelfState = JSON.parse(localStorage.getItem(SHELF_KEY) || "null"); } catch { shelfState = null; }
if (shelfState) shelfState.reading = false; // a reload ended any stream in flight

function shelfPhotoSync() {
  const on = Boolean(me && me.shelf_photo);
  $("#shelf-photo-start").classList.toggle("hidden", !on);
  $("#shelf-photo-hint").classList.toggle("hidden", !on);
  renderShelfReview();
}

function shelfSave() {
  try {
    if (shelfState) localStorage.setItem(SHELF_KEY, JSON.stringify(shelfState));
    else localStorage.removeItem(SHELF_KEY);
  } catch { /* storage full or blocked: the review still works this session */ }
}

$("#shelf-photo-start").addEventListener("click", () => {
  if (shelfState && shelfState.reading) return;
  $("#shelf-photo-input").value = "";
  $("#shelf-photo-input").click();
});

$("#shelf-photo-input").addEventListener("change", async (ev) => {
  const file = ev.target.files && ev.target.files[0];
  if (!file) return;
  let bitmap;
  try {
    bitmap = await createImageBitmap(file);
  } catch {
    toast("couldn't open that photo", "err");
    return;
  }
  shelfCropOpen(bitmap);
});

/* Crop: the photo opens full screen with a box over all of it; dragging
   its edges in to one shelf keeps the half-shelves above and below out of
   what Claude reads. The box lives in fractions of the photo (0..1), so
   the preview can be any size and the crop is cut from the full-resolution
   bitmap. Dragging outside the box draws a new one. */
const SHELF_CROP_MIN = 0.04; // smallest box side, as a fraction of the photo

let shelfCrop = null; // {bitmap, x0, y0, x1, y1}
let shelfCropDrag = null; // {edge, fx, fy, orig}

function shelfCropOpen(bitmap) {
  shelfCrop = { bitmap, x0: 0, y0: 0, x1: 1, y1: 1 };
  $("#shelf-crop").classList.remove("hidden");
  shelfCropLayout();
}

function shelfCropClose() {
  if (shelfCrop) shelfCrop.bitmap.close();
  shelfCrop = null;
  shelfCropDrag = null;
  $("#shelf-crop").classList.add("hidden");
}

function shelfCropLayout() {
  if (!shelfCrop) return;
  const { bitmap } = shelfCrop;
  const stage = $("#shelf-crop-stage");
  const pad = parseFloat(getComputedStyle(stage).paddingLeft) || 0;
  const room = { w: stage.clientWidth - 2 * pad, h: stage.clientHeight - 2 * pad };
  const scale = Math.min(room.w / bitmap.width, room.h / bitmap.height);
  const w = Math.max(1, Math.round(bitmap.width * scale));
  const h = Math.max(1, Math.round(bitmap.height * scale));
  const dpr = window.devicePixelRatio || 1;
  const canvas = $("#shelf-crop-canvas");
  canvas.width = Math.round(w * dpr);
  canvas.height = Math.round(h * dpr);
  canvas.style.width = `${w}px`;
  canvas.style.height = `${h}px`;
  canvas.getContext("2d").drawImage(bitmap, 0, 0, canvas.width, canvas.height);
  shelfCropBox();
}

function shelfCropBox() {
  const { x0, y0, x1, y1 } = shelfCrop;
  const box = $("#shelf-crop-box").style;
  box.left = `${x0 * 100}%`;
  box.top = `${y0 * 100}%`;
  box.width = `${(x1 - x0) * 100}%`;
  box.height = `${(y1 - y0) * 100}%`;
}

const shelfClamp = (v, lo, hi) => Math.min(hi, Math.max(lo, v));

function shelfCropPoint(ev) {
  const r = $("#shelf-crop-frame").getBoundingClientRect();
  return {
    fx: shelfClamp((ev.clientX - r.left) / r.width, 0, 1),
    fy: shelfClamp((ev.clientY - r.top) / r.height, 0, 1),
  };
}

$("#shelf-crop-stage").addEventListener("pointerdown", (ev) => {
  if (!shelfCrop || shelfCropDrag) return;
  const handle = ev.target.closest("[data-edge]");
  const { fx, fy } = shelfCropPoint(ev);
  const { x0, y0, x1, y1 } = shelfCrop;
  shelfCropDrag = { edge: handle ? handle.dataset.edge : "draw", fx, fy, orig: { x0, y0, x1, y1 }, id: ev.pointerId };
  ev.currentTarget.setPointerCapture(ev.pointerId);
  ev.preventDefault();
});

$("#shelf-crop-stage").addEventListener("pointermove", (ev) => {
  const d = shelfCropDrag;
  if (!d || ev.pointerId !== d.id) return;
  const { fx, fy } = shelfCropPoint(ev);
  const o = d.orig;
  const c = shelfCrop;
  if (d.edge === "draw") {
    c.x0 = Math.min(d.fx, fx); c.x1 = Math.max(d.fx, fx);
    c.y0 = Math.min(d.fy, fy); c.y1 = Math.max(d.fy, fy);
  } else if (d.edge === "move") {
    const dx = shelfClamp(fx - d.fx, -o.x0, 1 - o.x1);
    const dy = shelfClamp(fy - d.fy, -o.y0, 1 - o.y1);
    c.x0 = o.x0 + dx; c.x1 = o.x1 + dx;
    c.y0 = o.y0 + dy; c.y1 = o.y1 + dy;
  } else {
    const dx = fx - d.fx;
    const dy = fy - d.fy;
    if (d.edge.includes("n")) c.y0 = shelfClamp(o.y0 + dy, 0, o.y1 - SHELF_CROP_MIN);
    if (d.edge.includes("s")) c.y1 = shelfClamp(o.y1 + dy, o.y0 + SHELF_CROP_MIN, 1);
    if (d.edge.includes("w")) c.x0 = shelfClamp(o.x0 + dx, 0, o.x1 - SHELF_CROP_MIN);
    if (d.edge.includes("e")) c.x1 = shelfClamp(o.x1 + dx, o.x0 + SHELF_CROP_MIN, 1);
  }
  shelfCropBox();
});

function shelfCropEnd(ev) {
  const d = shelfCropDrag;
  if (!d || ev.pointerId !== d.id) return;
  const c = shelfCrop;
  // a tap or a sliver outside the box is not a new crop: keep the old one
  if (d.edge === "draw" && (c.x1 - c.x0 < SHELF_CROP_MIN || c.y1 - c.y0 < SHELF_CROP_MIN)) {
    Object.assign(c, d.orig);
    shelfCropBox();
  }
  shelfCropDrag = null;
}
$("#shelf-crop-stage").addEventListener("pointerup", shelfCropEnd);
$("#shelf-crop-stage").addEventListener("pointercancel", shelfCropEnd);

window.addEventListener("resize", shelfCropLayout);

$("#shelf-crop-cancel").addEventListener("click", shelfCropClose);

$("#shelf-crop-reset").addEventListener("click", () => {
  if (!shelfCrop) return;
  Object.assign(shelfCrop, { x0: 0, y0: 0, x1: 1, y1: 1 });
  shelfCropBox();
});

$("#shelf-crop-go").addEventListener("click", async () => {
  if (!shelfCrop) return;
  let blob;
  try {
    blob = await shelfCropBlob();
  } catch {
    toast("couldn't crop that photo", "err");
    return;
  } finally {
    shelfCropClose();
  }
  shelfRead(blob);
});

/* Cut the box out of the full-resolution photo. Phone photos are 12+
   megapixels; the model reads at most 2576px on the long edge, so
   shrinking the crop past that costs no accuracy and saves the upload. */
function shelfCropBlob() {
  const { bitmap, x0, y0, x1, y1 } = shelfCrop;
  const sx = Math.round(x0 * bitmap.width);
  const sy = Math.round(y0 * bitmap.height);
  const sw = Math.max(1, Math.round((x1 - x0) * bitmap.width));
  const sh = Math.max(1, Math.round((y1 - y0) * bitmap.height));
  const scale = Math.min(1, SHELF_MAX_EDGE / Math.max(sw, sh));
  const canvas = document.createElement("canvas");
  canvas.width = Math.max(1, Math.round(sw * scale));
  canvas.height = Math.max(1, Math.round(sh * scale));
  canvas.getContext("2d").drawImage(bitmap, sx, sy, sw, sh, 0, 0, canvas.width, canvas.height);
  return new Promise((resolve, reject) =>
    canvas.toBlob((b) => (b ? resolve(b) : reject(new Error("encode failed"))), "image/jpeg", 0.88));
}

async function shelfRead(blob) {
  const keep = shelfState || {};
  shelfState = {
    status: keep.status || "library",
    binding: keep.binding || "paperback",
    reading: true,
    error: "",
    rows: [],
  };
  renderShelfReview();
  $("#shelf-review").scrollIntoView({ behavior: "smooth", block: "start" });
  let resp;
  try {
    resp = await fetch("/api/shelf", {
      method: "POST",
      headers: { "Content-Type": "image/jpeg", Authorization: `Bearer ${token}` },
      body: blob,
    });
  } catch (err) {
    shelfFail(`couldn't send the photo: ${err.message}`);
    return;
  }
  if (resp.status === 401) { showLogin("session expired — log in again"); return; }
  if (!resp.ok) {
    const data = await resp.json().catch(() => ({}));
    shelfFail(data.detail || `error ${resp.status}`);
    return;
  }
  const reader = resp.body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      let nl;
      while ((nl = buffer.indexOf("\n")) >= 0) {
        const line = buffer.slice(0, nl).trim();
        buffer = buffer.slice(nl + 1);
        if (line) shelfEvent(JSON.parse(line));
      }
    }
  } catch (err) {
    shelfFail(`the connection dropped: ${err.message}`);
    return;
  }
  shelfState.reading = false;
  shelfSave();
  renderShelfReview();
}

function shelfFail(message) {
  shelfState.reading = false;
  shelfState.error = message;
  shelfSave();
  renderShelfReview();
}

function shelfEvent(ev) {
  if (ev.type === "spine") {
    shelfState.rows[ev.i] = {
      spine: ev.spine, candidates: null, pick: 0, include: false,
      binding: shelfState.binding, added: false, failed: "", touched: false,
    };
  } else if (ev.type === "match") {
    const row = shelfState.rows[ev.i];
    if (!row) return;
    row.candidates = ev.candidates;
    row.pick = 0;
    row.include = shelfAutoInclude(row);
  } else if (ev.type === "error") {
    shelfState.error = ev.message;
  }
  shelfSave();
  renderShelfReview();
}

function shelfPicked(row) {
  return row.candidates && row.candidates[row.pick];
}

/* What the target library already holds of this row's book. A shelf you
   photograph again, or one where only a few books are new, must not add
   the rest twice: the same book in the same binding is a duplicate, the
   same book in the other binding is a new copy (the paperback next to the
   hardback you already had). A holding with no recorded binding counts as
   a match, since it may well be this copy, and a mass market counts as a
   paperback (a spine can't tell them apart). */
const shelfBindingOf = (fmt) => (fmt === "mass market" ? "paperback" : fmt);

function shelfOwned(row) {
  const meta = shelfPicked(row);
  const library = targetLibraryId();
  const here = ((meta && meta.owned_editions) || []).filter((e) => !library || e.library_id === library);
  const shelved = here.filter((e) => e.status === "library");
  const sameBinding = shelved.filter((e) => !e.format || shelfBindingOf(e.format) === row.binding);
  return { here, shelved, sameBinding };
}

/* Ticked by default only when adding it changes something: no match →
   off; already shelved in this binding → off; for the wishlist, anything
   you already hold or wish for → off. Rows the person ticked or unticked
   by hand keep their choice. */
function shelfAutoInclude(row) {
  if (!shelfPicked(row)) return false;
  const { here, sameBinding } = shelfOwned(row);
  if (shelfState.status === "wishlist") return !here.length;
  return !sameBinding.length;
}

function shelfRefreshIncludes() {
  shelfState.rows.forEach((r) => {
    if (r && !r.added && !r.touched) r.include = shelfAutoInclude(r);
  });
}

function shelfOwnedNote(row) {
  const { here, shelved, sameBinding } = shelfOwned(row);
  const formats = (list) => [...new Set(list.map((e) => e.format || "binding unknown"))].join(", ");
  if (sameBinding.length) return `already on the shelves: ${formats(shelved)}`;
  if (shelved.length) return `you have the ${formats(shelved)} — this adds the ${row.binding}`;
  const wished = here.filter((e) => e.status === "wishlist");
  if (wished.length) {
    return shelfState.status === "library" ? "on the wishlist — adding moves it to the library" : "already on the wishlist";
  }
  return "";
}

function renderShelfReview() {
  const box = $("#shelf-review");
  if (!shelfState || !(me && me.shelf_photo)) {
    box.classList.add("hidden");
    box.innerHTML = "";
    return;
  }
  box.classList.remove("hidden");
  const rows = shelfState.rows.filter(Boolean);
  const pending = rows.filter((r) => r.candidates === null).length;
  const toAdd = rows.filter((r) => r.include && !r.added && shelfPicked(r)).length;
  const added = rows.filter((r) => r.added).length;
  let status;
  if (shelfState.reading && !rows.length) status = "reading the spines…";
  else if (shelfState.reading) status = `reading the spines… ${rows.length} so far`;
  else status = `${rows.length} book${rows.length === 1 ? "" : "s"} on this shelf`
    + (added ? ` · ${added} added` : "");
  if (!shelfState.reading && pending) status += ` · matching ${pending}…`;

  box.innerHTML = `
    <div class="shelf-head">
      <span class="shelf-status">${esc(status)}</span>
      <button type="button" class="link-btn" id="shelf-discard">discard</button>
    </div>
    ${shelfState.error ? `<div class="own-banner warn">${esc(shelfState.error)}</div>` : ""}
    <div class="shelf-controls">
      <div class="shelf-control">
        <span>binding for all</span>
        <div class="seg">${SHELF_BINDINGS.map((b) => `
          <button type="button" data-all-binding="${b}" class="seg-btn ${shelfState.binding === b ? "active" : ""}">${b}</button>`).join("")}
        </div>
      </div>
      <div class="shelf-control">
        <span>add to</span>
        <div class="seg">${["library", "wishlist"].map((s) => `
          <button type="button" data-status="${s}" class="seg-btn ${shelfState.status === s ? "active" : ""}">${s}</button>`).join("")}
        </div>
      </div>
    </div>
    <ol class="shelf-list">${shelfState.rows.map((row, i) => (row ? shelfRowHtml(row, i) : "")).join("")}</ol>
    <button type="button" class="btn primary wide shelf-add" id="shelf-add" ${toAdd && !shelfState.adding ? "" : "disabled"}>
      ${shelfState.adding ? "adding…" : `add ${toAdd} book${toAdd === 1 ? "" : "s"} to the ${shelfState.status}`}
    </button>`;
}

function shelfRowHtml(row, i) {
  const meta = shelfPicked(row);
  const read = [row.spine.title || "unreadable", row.spine.author].filter(Boolean).join(" · ");
  const lowConf = row.spine.confidence === "low";
  let body;
  if (row.candidates === null) {
    body = `<div class="t"><b>${esc(row.spine.title || "unreadable spine")}</b>
      <small>${esc(row.spine.author || "")}</small><small class="muted">finding it in the catalog…</small></div>`;
  } else if (!meta) {
    body = `<div class="t"><b class="miss">no match</b>
      <small>read as “${esc(read)}”${row.spine.spine ? ` — ${esc(row.spine.spine)}` : ""}</small></div>`;
  } else {
    const owned = shelfOwnedNote(row);
    body = `<div class="t"><b>${esc(meta.title)}</b>
      <small>${esc(authorsOf(meta))}${meta.published_date ? ` · ${esc(String(meta.published_date).slice(0, 4))}` : ""}</small>
      ${owned ? `<small class="owned">${esc(owned)}</small>` : ""}
      ${lowConf ? `<small class="guess">a guess — spine read as “${esc(read)}”</small>` : ""}</div>`;
  }
  const controls = row.added
    ? `<span class="chip ok">${row.existed ? "✓ was already there" : `✓ added ${esc(row.binding)}`}</span>`
    : `<div class="seg">${SHELF_BINDINGS.map((b) => `
        <button type="button" data-binding="${i}:${b}" class="seg-btn ${row.binding === b ? "active" : ""}" ${meta ? "" : "disabled"}>${b}</button>`).join("")}
      </div>`;
  const others = row.candidates ? row.candidates.length - 1 : 0;
  const pickLabel = meta
    ? `wrong book?${others > 0 ? ` ${others} other match${others === 1 ? "" : "es"}` : ""}`
    : "find this book";
  const pickBtn = row.candidates !== null && !row.added
    ? `<button type="button" class="btn secondary shelf-pick-btn" data-pick-open="${i}">${pickLabel}</button>`
    : "";
  return `
    <li class="shelf-row ${row.added ? "added" : ""} ${row.include || row.added ? "" : "off"}">
      <label class="shelf-check"><span class="n">${i + 1}</span>
        <input type="checkbox" data-include="${i}" ${row.include || row.added ? "checked" : ""} ${meta && !row.added ? "" : "disabled"}>
      </label>
      ${meta ? coverImg(meta.cover_url) : `<div class="cover-fallback">▤</div>`}
      <div class="shelf-main">
        ${body}
        ${row.failed ? `<small class="miss">${esc(row.failed)}</small>` : ""}
        <div class="shelf-row-controls">${controls}${pickBtn}</div>
      </div>
    </li>`;
}

$("#shelf-review").addEventListener("click", (ev) => {
  const el = ev.target.closest("button");
  if (!el || !shelfState) return;
  if (el.id === "shelf-discard") {
    if (shelfState.reading) return;
    shelfState = null;
    shelfSave();
    renderShelfReview();
    return;
  }
  if (el.id === "shelf-add") { shelfAddAll(); return; }
  if (el.dataset.allBinding) {
    shelfState.binding = el.dataset.allBinding;
    shelfState.rows.forEach((r) => { if (r && !r.added) r.binding = shelfState.binding; });
    shelfRefreshIncludes();
  } else if (el.dataset.status) {
    shelfState.status = el.dataset.status;
    shelfRefreshIncludes();
  } else if (el.dataset.pickOpen !== undefined) {
    shelfPickerOpen(Number(el.dataset.pickOpen));
    return;
  } else if (el.dataset.binding) {
    const [i, b] = el.dataset.binding.split(":");
    const row = shelfState.rows[i];
    row.binding = b;
    if (!row.touched) row.include = shelfAutoInclude(row);
  } else {
    return;
  }
  shelfSave();
  renderShelfReview();
});

$("#shelf-review").addEventListener("change", (ev) => {
  const el = ev.target;
  if (!shelfState) return;
  if (el.dataset.include !== undefined) {
    const row = shelfState.rows[el.dataset.include];
    row.include = el.checked;
    row.touched = true;
  } else {
    return;
  }
  shelfSave();
  renderShelfReview();
});

/* The match picker: a sheet for one row. At the top, what Claude read off
   the spine (and what the spine looks like), so you know which book on the
   shelf this is. Below, every candidate as a card with its cover, author,
   year and what you already hold of it; the row's current pick is marked.
   A catalog search swaps in new cards without touching the row. Nothing
   changes until a card is tapped: that card becomes the row's book and the
   row is ticked again. "leave it out" unticks the row. */
const SHELF_SEARCH_MAX = 10;

let shelfPicker = null; // {i, row, results: null | [...], query, searching}

function shelfPickerOpen(i) {
  const row = shelfState && shelfState.rows[i];
  if (!row || row.added) return;
  const query = [row.spine.title, row.spine.author].filter(Boolean).join(" ");
  // an unmatched row has nothing to show yet: start with a search
  shelfPicker = { i, row, results: null, query, searching: false };
  openSheet(`<div id="shelf-picker"></div>`, () => { shelfPicker = null; });
  shelfPickerRender();
  if (!shelfPicked(row) && query) shelfPickerSearch(query);
}

function shelfPickerCard(c, k, current, row) {
  const owned = shelfOwnedNote({ ...row, candidates: [c], pick: 0 });
  const year = c.published_date ? String(c.published_date).slice(0, 4) : "";
  const sub = [authorsOf(c), year, c.publisher].filter(Boolean).join(" · ");
  return `
    <li><button type="button" class="shelf-pick-card ${current ? "current" : ""}" data-pick-card="${k}">
      ${coverImg(c.cover_url)}
      <span class="t">
        <b>${esc(c.title)}${c.subtitle ? `<span class="sub">: ${esc(c.subtitle)}</span>` : ""}</b>
        ${sub ? `<small>${esc(sub)}</small>` : ""}
        ${owned ? `<small class="owned">${esc(owned)}</small>` : ""}
      </span>
      ${current ? `<span class="chip ok">current</span>` : ""}
    </button></li>`;
}

function shelfPickerRender() {
  const box = $("#shelf-picker");
  if (!box || !shelfPicker) return;
  const { row } = shelfPicker;
  const read = [row.spine.title || "nothing legible", row.spine.author].filter(Boolean).join(" · ");
  const searched = shelfPicker.results !== null;
  const list = searched ? shelfPicker.results : row.candidates || [];
  let cards;
  if (shelfPicker.searching) cards = `<p class="empty">searching the catalog…</p>`;
  else if (!list.length) cards = `<p class="empty">${searched ? "nothing found for that, try other words" : "no catalog match for this spine, search below"}</p>`;
  else {
    cards = `<ol class="shelf-pick-list">${list.map((c, k) =>
      shelfPickerCard(c, k, !searched && k === row.pick && Boolean(shelfPicked(row)), row)).join("")}</ol>`;
  }
  box.innerHTML = `
    <div class="sheet-title">book ${shelfPicker.i + 1} on the shelf</div>
    <div class="sheet-sub">spine read as “${esc(read)}”</div>
    ${row.spine.spine ? `<div class="sheet-sub2">${esc(row.spine.spine)}</div>` : ""}
    <form class="shelf-research" id="shelf-pick-search">
      <input type="search" aria-label="search the catalog" placeholder="title, author or isbn"
        value="${esc(shelfPicker.query)}" autocapitalize="none" enterkeyhint="search">
      <button class="btn secondary" type="submit" ${shelfPicker.searching ? "disabled" : ""}>search</button>
    </form>
    <div class="result-group-label">${searched ? "search results, tap the right book" : "matches for this spine, tap the right book"}</div>
    ${cards}
    <div class="sheet-actions">
      ${searched && row.candidates && row.candidates.length ? `<button type="button" class="btn secondary" id="shelf-pick-back">back to the spine's matches</button>` : ""}
      <button type="button" class="btn secondary" id="shelf-pick-skip">leave this book out</button>
    </div>`;
}

async function shelfPickerSearch(q) {
  if (!shelfPicker) return;
  const picker = shelfPicker;
  picker.query = q;
  picker.searching = true;
  shelfPickerRender();
  try {
    const data = await api(`/api/search?q=${encodeURIComponent(q)}`);
    if (shelfPicker !== picker) return; // closed or reopened meanwhile
    picker.results = data.external.slice(0, SHELF_SEARCH_MAX);
  } catch (err) {
    if (shelfPicker !== picker) return;
    toast(err.message, "err");
  } finally {
    picker.searching = false;
  }
  shelfPickerRender();
}

/* The row the picker opened on, or null once that review is gone (a new
   photo read or a discard while the sheet was open). */
function shelfPickerRow() {
  const { i, row } = shelfPicker;
  return shelfState && shelfState.rows[i] === row && !row.added ? row : null;
}

function shelfPickerChoose(k) {
  const row = shelfPickerRow();
  if (!row) { closeSheet(); return; }
  if (shelfPicker.results !== null) {
    row.candidates = shelfPicker.results;
  }
  row.pick = k;
  row.failed = "";
  // picking a book by hand says "this one is on my shelf": tick it unless it's a duplicate
  row.touched = false;
  row.include = shelfAutoInclude(row);
  shelfSave();
  closeSheet();
  renderShelfReview();
}

$("#sheet").addEventListener("submit", (ev) => {
  if (ev.target.id !== "shelf-pick-search" || !shelfPicker) return;
  ev.preventDefault();
  const q = ev.target.querySelector("input").value.trim();
  if (q) shelfPickerSearch(q);
});

$("#sheet").addEventListener("click", (ev) => {
  if (!shelfPicker) return;
  const el = ev.target.closest("button");
  if (!el) return;
  if (el.dataset.pickCard !== undefined) {
    shelfPickerChoose(Number(el.dataset.pickCard));
  } else if (el.id === "shelf-pick-back") {
    shelfPicker.results = null;
    shelfPickerRender();
  } else if (el.id === "shelf-pick-skip") {
    const row = shelfPickerRow();
    if (!row) { closeSheet(); return; }
    row.include = false;
    row.touched = true;
    shelfSave();
    closeSheet();
    renderShelfReview();
  }
});

async function shelfAddAll() {
  const queue = shelfState.rows.filter((r) => r && r.include && !r.added && shelfPicked(r));
  if (!queue.length) return;
  shelfState.adding = true;
  renderShelfReview();
  let ok = 0;
  let had = 0;
  for (const row of queue) {
    const { owned_exact, owned_editions, read_status, read_state, ...meta } = shelfPicked(row);
    try {
      const res = await api("/api/books", {
        method: "POST",
        body: JSON.stringify({
          status: shelfState.status, metadata: meta, format: row.binding,
          new_edition: true, library_id: targetLibraryId(),
        }),
      });
      row.added = true;
      row.existed = res.existed;
      row.failed = "";
      if (res.existed) had += 1;
      else ok += 1;
    } catch (err) {
      row.failed = `not added: ${err.message}`;
    }
    shelfSave();
    renderShelfReview();
  }
  shelfState.adding = false;
  shelfSave();
  renderShelfReview();
  refreshStats();
  invalidateBooks();
  const failed = queue.length - ok - had;
  const parts = [`added ${ok} book${ok === 1 ? "" : "s"}`];
  if (had) parts.push(`${had} already there`);
  if (failed) parts.push(`${failed} failed, see the list`);
  toast(parts.join(" · "), failed ? "err" : "ok");
}
