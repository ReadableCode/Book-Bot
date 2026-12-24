/* shelfdata.js: what the alcove (shelf3d.js) and the plain bookcase (shelf.js)
   agree on: which books share a shelf, in what order they stand, and asking
   the server to look up what a new book is missing. Loads after app.js and
   reuses its globals (api, authorsOf). */

"use strict";

const FORMAT_ORDER = ["hardcover", "paperback", "mass market", "special edition", "ebook", "audiobook", "other", "unknown"];

/* gives [{key, items}] in shelf order, for mode genre, format, author or read.

   A series stands together in its own order, whatever its books are called
   and however each edition spells the author: the whole series goes by the
   name most of its books use. */
function groupBooks(books, mode) {
  const firstAuthor = (b) => authorsOf(b).split(",")[0].trim();
  const surname = (name) => name.split(/\s+/).at(-1).toLowerCase() || "~";    // no name goes last
  const date = (b) => b.published_date || "9999";
  const title = (b) => (b.title || "").toLowerCase();
  const byDate = (a, b) => date(a).localeCompare(date(b)) || title(a).localeCompare(title(b));

  const series = new Map();
  for (const b of [...books].sort(byDate)) {
    if (b.series_key) series.set(b.series_key, [...(series.get(b.series_key) || []), b]);
  }
  // a book nobody gave a number takes a missing one if it came out before the
  // next book after it, else it goes last
  const place = new Map();
  for (const run of series.values()) {
    const numbered = run.filter((b) => b.series_position != null).sort((a, b) => a.series_position - b.series_position);
    const loose = run.filter((b) => b.series_position == null);
    for (let n = 1; loose.length && n < numbered.at(-1)?.series_position; n++) {
      if (numbered.some((b) => b.series_position === n)) continue;
      if (date(loose[0]) < date(numbered.find((b) => b.series_position > n))) place.set(loose.shift(), n);
    }
  }
  const number = (b) => b.series_position ?? place.get(b) ?? 1e9;
  const inOrder = (a, b) => number(a) - number(b) || byDate(a, b);

  const names = new Map([...series].map(([key, run]) => [key, run.sort(inOrder).map(firstAuthor)]));
  for (const [key, list] of names) {
    const uses = (name) => list.filter((n) => n === name).length;
    names.set(key, list.reduce((best, name) => (uses(name) > uses(best) ? name : best)));
  }
  const author = (b) => names.get(b.series_key) || firstAuthor(b);

  const keyOf = {
    genre: (b) => (b.genre || "").trim().toLowerCase() || "uncategorized",
    format: (b) => b.format || "unknown",
    read: (b) => (b._read === "read" ? "read" : "unread"),
    author: (b) => author(b) || "unknown author",
  }[mode];
  const rank = (key) => (FORMAT_ORDER.indexOf(key) + 1 || FORMAT_ORDER.length + 1);
  const groupOrder = {
    genre: (a, b) => (a.key === "uncategorized") - (b.key === "uncategorized")
      || b.items.length - a.items.length || a.key.localeCompare(b.key),
    format: (a, b) => rank(a.key) - rank(b.key),
    read: (a, b) => (a.key !== "read") - (b.key !== "read"),
    author: (a, b) => surname(author(a.items[0])).localeCompare(surname(author(b.items[0])))
      || a.key.toLowerCase().localeCompare(b.key.toLowerCase()),
  }[mode];

  // a run is one series, or one book that stands alone
  const runOrder = (a, b) => (mode === "author" ? a.date.localeCompare(b.date) : a.surname.localeCompare(b.surname))
    || a.name.localeCompare(b.name);
  const shelve = (items) => {
    const runs = new Map();
    for (const b of items) {
      const key = b.series_key ? `series ${b.series_key}` : b;
      runs.set(key, [...(runs.get(key) || []), b]);
    }
    return [...runs.values()].map((run) => ({
      books: run.sort(inOrder),
      surname: surname(author(run[0])),
      date: run.map(date).sort()[0],
      name: run[0].series_key || title(run[0]),
    })).sort(runOrder).flatMap((run) => run.books);
  };

  const groups = new Map();
  for (const b of books) groups.set(keyOf(b), [...(groups.get(keyOf(b)) || []), b]);
  return [...groups].map(([key, items]) => ({ key, items: shelve(items) })).sort(groupOrder);
}

/* a few books per round, the server looks up genres and series nobody has
   looked up yet. books() gives the list on show, changed() runs after each
   round that taught it something. */
async function enrichBooks(books, changed) {
  const missing = () => (books() || []).some((b) => !b.ghost && (b.genre == null || b.series == null));
  if (enrichBooks.busy || !missing()) return;
  enrichBooks.busy = true;
  try {
    for (let round = 0; round < 6; round++) {
      const { updated, remaining } = await api("/api/enrich", { method: "POST", body: JSON.stringify({ limit: 12 }) });
      const facts = new Map(updated.map((u) => [u.id, u]));
      for (const b of books()) Object.assign(b, facts.get(b.id));
      if (facts.size) changed();
      if (!remaining || !facts.size) break;
    }
  } catch { /* best effort: the next visit asks again */ }
  enrichBooks.busy = false;
}
