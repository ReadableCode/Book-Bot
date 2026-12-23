/* layout.js: which shelf every book stands on, and which way it faces.
   Pure arithmetic, no DOM and no WebGL, so node can run it.

   Only real books stand here, so a small collection has to dress the room by
   itself. Books therefore face out, cover showing, while there is space.
   As the library grows more of them turn spine-out, then the panelled bays
   open up in pairs, and past that the books get thinner: none is ever left
   out. */

const END = 0.03;        // clear shelf at each end of a row
const GAP = 0.045;       // least space beside a book that faces out
const AIR = 0.15;        // most space beside one
const BREAK = 0.05;      // between two groups that share a row
const COMFORT = 0.55;    // share of the shelves spines may fill before more bays open
const EASY = 0.62;       // share of a row that covers fill when there is room to spare

const sum = (list, f) => list.reduce((n, x) => n + f(x), 0);

/* rows:   every shelf row in the room: {bay, row (0 is the top one), w}
   always: bays that are shelves however few books there are
   groups: [{key, label, items: [{id, th, w, cover}]}] in reading order
   run:    true keeps the groups as one a to z run, each shelf labelled by range
   gives {bays, places: Map(id -> {row, x, face, thin}), plaques, stops} */
export function arrange({ rows, always, groups, run = false }) {
  const items = groups.flatMap((group) => group.items.map((item) => ({ ...item, group })));
  if (!items.length) return { bays: [...always], places: new Map(), plaques: [], stops: [] };

  const width = rows[0].w - 2 * END;
  const perBay = rows.filter((r) => r.bay === rows[0].bay).length;
  const bays = openBays(rows, always, sum(items, (b) => b.th) / (width * perBay));
  const usable = rows.filter((r) => bays.includes(r.bay));

  let blocks, thin = 1;
  for (;;) {
    blocks = run ? [items] : groups.filter((g) => g.items.length)
      .map((g) => items.filter((b) => b.group === g));
    blocks = merge(blocks, usable.length, width);
    if (sum(blocks, (b) => leastRows(b, width)) <= usable.length) break;
    thin *= 0.95;
    for (const b of items) b.th *= 0.95;
  }
  const share = allot(blocks, usable.length, width);
  const chosen = bestRows(usable, sum(share, (n) => n));

  const places = new Map(), shelves = [];
  let next = 0;
  blocks.forEach((block, i) => {
    for (const list of split(block, share[i], width)) {
      const row = chosen[next++];
      const spans = stand(list, width);
      for (const s of spans) places.set(s.b.id, { row, x: s.x + END, face: s.face, thin });
      shelves.push({ row, spans });
    }
  });
  return { bays, places, plaques: plaques(shelves, run), stops: stops(shelves, run) };
}

// panelled bays turn into shelves two at a time, nearest the middle first
function openBays(rows, always, need) {
  const bays = [...always];
  const spare = [...new Set(rows.map((r) => r.bay))].filter((b) => !always.includes(b))
    .sort((a, b) => Math.abs(a) - Math.abs(b) || a - b);
  while (spare.length && need > COMFORT * bays.length) bays.push(...spare.splice(0, 2));
  return bays.sort((a, b) => a - b);
}

// what a block needs at the very least: every book spine-out, no wasted space
function leastRows(block, width) {
  let n = 1, x = 0, group = null;
  for (const b of block) {
    const lead = x && b.group !== group ? BREAK : 0;
    if (x + lead + b.th > width) { n++; x = 0; } else x += lead;
    x += b.th;
    group = b.group;
  }
  return n;
}

/* neighbouring groups share a row when there are more groups than rows, or
   when two small ones can do it in comfort and a crowded one needs the space */
function merge(blocks, limit, width) {
  const list = blocks.map((b) => [...b]);
  const least = list.map((b) => leastRows(b, width));
  while (list.length > 1) {
    const must = sum(least, (n) => n) > limit;
    if (!must && !crowded(list, limit, width)) break;
    let best = -1, score = -Infinity;
    for (let i = 0; i + 1 < list.length; i++) {
      const both = [...list[i], ...list[i + 1]];
      if (!must && wish(both) > width) continue;
      const saved = least[i] + least[i + 1] - leastRows(both, width);
      const s = saved * 1000 - both.length;
      if (s > score) { score = s; best = i; }
    }
    if (best < 0) break;
    list[best].push(...list.splice(best + 1, 1)[0]);
    least.splice(best + 1, 1);
    least[best] = leastRows(list[best], width);
  }
  return list;
}

// how much of a row a block would like, with every cover showing
const wish = (block) => sum(block, (b) => b.w + GAP * 1.6);

function crowded(blocks, limit, width) {
  const share = allot(blocks, limit, width);
  return blocks.some((b, i) => wish(b) / share[i] > width);
}

// spare rows go to whichever block would otherwise be most crowded
function allot(blocks, total, width) {
  const share = blocks.map((b) => leastRows(b, width));
  const want = blocks.map(wish);
  for (let left = total - sum(share, (n) => n); left > 0; left--) {
    let k = 0;
    for (let i = 1; i < share.length; i++) if (want[i] / share[i] > want[k] / share[k]) k = i;
    if (want[k] / share[k] < EASY * width || share[k] >= blocks[k].length) break;
    share[k]++;
  }
  return share;
}

// a small library gathers in the middle, near eye level, not in a corner
function bestRows(rows, n) {
  const far = (r) => Math.abs(r.bay) * 1.2 + Math.abs(r.row - 1);
  return [...rows].sort((a, b) => far(a) - far(b)).slice(0, n)
    .sort((a, b) => a.bay - b.bay || a.row - b.row);
}

// a block over its rows as evenly as it goes, falling back to a tight fill
function split(block, n, width) {
  for (const size of [(b) => b.w + GAP, (b) => b.th]) {
    const each = sum(block, size) / n, out = Array.from({ length: n }, () => []);
    let done = 0;
    for (const b of block) {
      out[Math.min(n - 1, Math.floor((done + size(b) / 2) / each))].push(b);
      done += size(b);
    }
    if (out.every((list) => list.length && tight(list) <= width)) return out;
  }
  const out = [[]];
  for (const b of block) {
    if (tight([...out.at(-1), b]) > width && out.length < n) out.push([]);
    out.at(-1).push(b);
  }
  return out;
}

const breaks = (list) => sum(list, (b) => (b.breakBefore ? 1 : 0));

function tight(list) {
  list.forEach((b, i) => { b.breakBefore = i > 0 && b.group !== list[i - 1].group; });
  return sum(list, (b) => b.th) + BREAK * breaks(list);
}

// one row: as many covers as fit, spread evenly among the spines
function stand(list, width) {
  const base = tight(list);
  let faces = new Set();
  for (let n = list.length; n > 0; n--) {
    const pick = choose(list, n);
    const extra = sum([...pick], (i) => list[i].w - list[i].th);
    if (base + extra + GAP * (gaps(list, pick) + 1) <= width) { faces = pick; break; }
  }
  const used = base + sum([...faces], (i) => list[i].w - list[i].th);
  const count = gaps(list, faces);
  const gap = count ? Math.min(AIR, Math.max(0, (width - used) / (count + 1))) : 0;
  let x = Math.max(0, (width - used - gap * count) / 2);
  if (!faces.size) x = 0;
  return list.map((b, i) => {
    if (i && (faces.has(i) || faces.has(i - 1))) x += gap;
    if (b.breakBefore) x += BREAK;
    const w = faces.has(i) ? b.w : b.th, at = x + w / 2;
    x += w;
    return { b, x: at, w, face: faces.has(i) };
  });
}

const gaps = (list, faces) => {
  let n = 0;
  for (let i = 1; i < list.length; i++) if (faces.has(i) || faces.has(i - 1)) n++;
  return n;
};

// n books of the row to turn face-out: evenly spaced, a real cover first
function choose(list, n) {
  const out = new Set();
  if (n >= list.length) return new Set(list.keys());
  for (let k = 0; k < n; k++) {
    const want = Math.floor((k + 0.5) * list.length / n);
    const near = [want, want + 1, want - 1].filter((i) => i >= 0 && i < list.length && !out.has(i));
    const i = near.find((j) => list[j].cover) ?? near[0];
    if (i !== undefined) out.add(i);
  }
  return out;
}

/* a plaque where a group begins, and again where it carries on into a new
   bay. In a run every shelf says what it covers instead. */
function plaques(shelves, run) {
  const out = [], seen = new Map();
  for (const { row, spans } of shelves) {
    if (run) {
      const a = spans[0].b.group.label, z = spans.at(-1).b.group.label;
      out.push({ row, x: middle(spans), room: row.w * 0.5, text: a === z ? a : `${a} \u2013 ${z}` });
      continue;
    }
    for (const part of parts(spans)) {
      const group = part[0].b.group;
      if (seen.get(group) === row.bay) continue;
      seen.set(group, row.bay);
      const alone = part.length === spans.length;
      out.push({ row, x: middle(part), room: alone ? row.w * 0.5 : extent(part) + BREAK, text: group.label });
    }
  }
  return out;
}

const extent = (spans) => spans.at(-1).x + spans.at(-1).w / 2 - spans[0].x + spans[0].w / 2;
const middle = (spans) => END + (spans[0].x - spans[0].w / 2 + spans.at(-1).x + spans.at(-1).w / 2) / 2;

function parts(spans) {
  const out = [];
  for (const s of spans) {
    if (!out.length || out.at(-1)[0].b.group !== s.b.group) out.push([]);
    out.at(-1).push(s);
  }
  return out;
}

// where the "take me there" buttons go: each group, or each bay of a run
function stops(shelves, run) {
  const map = new Map();
  for (const { row, spans } of shelves) {
    for (const part of parts(spans)) {
      const id = run ? row.bay : part[0].b.group;
      if (!map.has(id)) map.set(id, { labels: [], count: 0, rows: [] });
      const s = map.get(id);
      s.labels.push(part[0].b.group.label);
      s.count += part.length;
      if (s.rows.at(-1) !== row) s.rows.push(row);
    }
  }
  return [...map.values()].map(({ labels, count, rows }) => {
    const a = labels[0][0].toUpperCase(), z = labels.at(-1)[0].toUpperCase();
    return { label: !run ? labels[0] : a === z ? a : `${a} \u2013 ${z}`, count, rows };
  });
}
