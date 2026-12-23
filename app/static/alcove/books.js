/* books.js: the books themselves. Every one is a book in the library, drawn
   as one instanced mesh. Nothing here is decoration: no books, empty shelves. */

import * as THREE from "../vendor/three.module.min.js";
import { COVER_SIZE, clothFrom, clothOf, drawSpine, fetchCover, fitCover, typesetCover } from "./covers.js";
import { BOOK_FS, BOOK_VS, SHADE_FS, SHADE_VS, STAND_FS, STAND_VS } from "./shaders.js";

const { Quaternion, Vector3 } = THREE;
const LEAN = 0.2;                 // how far a book facing out leans back, radians
const STEP = 0.155;               // back of the shelf to the foot of its cover
const FRONT = 0.215;              // back of the shelf to the line of spines
const FLIGHT = 1.7;               // seconds from shelf to shelf
const SPREAD = 1.3;               // and how long the last book waits to leave
const UP = new Vector3(0, 1, 0), RIGHT = new Vector3(1, 0, 0), OUT = new Vector3(0, 0, 1);

const clamp = (v, a, b) => Math.min(b, Math.max(a, v));
const mix = (a, b, t) => a + (b - a) * t;
export const ease = (t) => { t = clamp(t, 0, 1); return t * t * t * (t * (t * 6 - 15) + 10); };
const wrapAngle = (a) => a - 2 * Math.PI * Math.round(a / (2 * Math.PI));
const about = (axis, angle) => new Quaternion().setFromAxisAngle(axis, angle);

// steady per-book numbers, so nothing shuffles between visits
export function seedOf(b, salt = "") {
  let h = 2166136261;
  for (const c of `${b.id}|${salt}`) h = Math.imul(h ^ c.charCodeAt(0), 16777619);
  h ^= h >>> 15;
  return ((Math.imul(h, 2246822519) ^ (h >>> 13)) >>> 0) / 4294967296;
}

export function sizeOf(b) {
  const h = 0.284 + seedOf(b, "h") * 0.06 + (b.format === "mass market" ? -0.03 : 0);
  return { h, w: h * 2 / 3, th: clamp(0.012 + (b.page_count || 448) * 0.000082, 0.016, 0.06) };
}

/* ---------- shapes ---------- */

// spine, two boards and a page block, centred, spine towards +z
function bookShape(bend) {
  const pos = [], nor = [], uv = [], part = [], index = [];
  const quad = (corners, normals, uvs, p) => {
    const at = pos.length / 3, [a, b, c] = corners.map((v) => new Vector3(...v));
    const outward = b.clone().sub(a).cross(c.clone().sub(a)).dot(new Vector3(...normals[0])) > 0;
    corners.forEach((v, i) => { pos.push(...v); nor.push(...normals[i]); uv.push(...uvs[i]); part.push(p); });
    index.push(...(outward ? [0, 1, 2, 0, 2, 3] : [0, 2, 1, 0, 3, 2]).map((i) => at + i));
  };
  const flat = (corners, n, p, uvs = [[0, 0], [1, 0], [1, 1], [0, 1]]) => quad(corners, [n, n, n, n], uvs, p);
  for (let i = 0; i < bend; i++) {
    const [u, v] = [i / bend, (i + 1) / bend], n = (t) => [Math.sin((t - 0.5) * 1.9), 0, Math.cos((t - 0.5) * 1.9)];
    quad([[u - 0.5, -0.5, 0.5], [v - 0.5, -0.5, 0.5], [v - 0.5, 0.5, 0.5], [u - 0.5, 0.5, 0.5]], [n(u), n(v), n(v), n(u)],
      [[u, 0], [v, 0], [v, 1], [u, 1]], 0);
  }
  flat([[0.5, -0.5, 0.5], [0.5, -0.5, -0.5], [0.5, 0.5, -0.5], [0.5, 0.5, 0.5]], [1, 0, 0], 1);
  flat([[-0.5, -0.5, -0.5], [-0.5, -0.5, 0.5], [-0.5, 0.5, 0.5], [-0.5, 0.5, -0.5]], [-1, 0, 0], 2);
  flat([[-0.5, 0.488, 0.5], [0.5, 0.488, 0.5], [0.5, 0.488, -0.5], [-0.5, 0.488, -0.5]], [0, 1, 0], 3);
  flat([[-0.5, -0.488, -0.5], [0.5, -0.488, -0.5], [0.5, -0.488, 0.5], [-0.5, -0.488, 0.5]], [0, -1, 0], 3);
  flat([[0.5, -0.5, -0.482], [-0.5, -0.5, -0.482], [-0.5, 0.5, -0.482], [0.5, 0.5, -0.482]], [0, 0, -1], 3);
  return { position: [pos, 3], normal: [nor, 3], uv: [uv, 2], part: [part, 1], index };
}

/* a little brass easel: on each side a runner along the shelf, a hook in
   front of the cover and a strut behind it. x is a share of the width, and
   the spare uv carries the metal's thickness, which must not stretch */
function standShape() {
  const pos = [], nor = [], uv = [], index = [], t = 0.0026;
  const bar = (x, a, b, thick) => {          // a bar from a to b in the (y, z) plane
    const along = [b[0] - a[0], b[1] - a[1]], l = Math.hypot(...along), n = [-along[1] / l * thick, along[0] / l * thick];
    const c = [[a[0] - n[0], a[1] - n[1]], [a[0] + n[0], a[1] + n[1]], [b[0] + n[0], b[1] + n[1]], [b[0] - n[0], b[1] - n[1]]];
    const face = (corners, normal) => {
      const at = pos.length / 3;
      for (const [side, y, z] of corners) { pos.push(x, y, z); nor.push(...normal); uv.push(side * t, 0); }
      index.push(at, at + 1, at + 2, at, at + 2, at + 3);
    };
    for (let i = 0; i < 4; i++) {
      const p = c[i], q = c[(i + 1) % 4], k = Math.hypot(q[0] - p[0], q[1] - p[1]);
      face([[-1, ...p], [1, ...p], [1, ...q], [-1, ...q]], [0, -(q[1] - p[1]) / k, (q[0] - p[0]) / k]);
    }
    face(c.map((p) => [1, ...p]), [1, 0, 0]);
    face(c.map((p) => [-1, ...p]), [-1, 0, 0]);
  };
  for (const x of [-0.27, 0.27]) {
    bar(x, [0.003, -0.125], [0.003, 0.012], 0.0022);
    bar(x, [0.003, 0.012], [0.022, 0.010], 0.0022);
    bar(x, [0.003, -0.125], [0.17, -0.078], 0.0022);
  }
  return { position: [pos, 3], normal: [nor, 3], uv: [uv, 2], index };
}

/* one instanced draw. `fields` are the per-book attributes */
class Instances {
  constructor(shape, fields, material, order) {
    this.shape = shape;
    this.fields = fields;
    this.data = {};
    this.size = 0;
    this.mesh = new THREE.Mesh(new THREE.InstancedBufferGeometry(), material);
    this.mesh.frustumCulled = false;
    this.mesh.renderOrder = order;
  }

  fit(count) {
    if (count > this.size) {
      this.size = Math.ceil(count * 1.2) + 8;
      this.mesh.geometry.dispose();
      const g = this.mesh.geometry = new THREE.InstancedBufferGeometry();
      for (const [k, v] of Object.entries(this.shape)) {
        if (k === "index") g.setIndex(v); else g.setAttribute(k, new THREE.Float32BufferAttribute(v[0], v[1]));
      }
      for (const k of this.fields) {
        const a = this.data[k] = new Float32Array(this.size * 4);
        g.setAttribute(k, new THREE.InstancedBufferAttribute(a, 4).setUsage(THREE.DynamicDrawUsage));
      }
    }
    this.mesh.geometry.instanceCount = count;
    this.mesh.visible = count > 0;
  }

  sent() {
    for (const k of this.fields) {
      const a = this.mesh.geometry.getAttribute(k);
      if (a) a.needsUpdate = true;
    }
  }
}

/* ---------- textures ---------- */

// the covers now on show, one layer each; layers are reused as books turn round
class CoverArt {
  constructor(renderer, uniform) {
    this.renderer = renderer;
    this.uniform = uniform;
    this.layers = [];             // book id in each layer
    this.make(16);
  }

  make(count) {
    this.uniform.value?.dispose();
    const t = this.uniform.value = new THREE.DataArrayTexture(null, ...COVER_SIZE, count);
    t.source.dataReady = false;   // filled a layer at a time
    t.minFilter = THREE.LinearMipmapLinearFilter;
    t.magFilter = THREE.LinearFilter;
    t.generateMipmaps = true;
    t.anisotropy = 8;
    t.needsUpdate = true;
    this.layers = Array(count).fill(null);
  }

  // make sure these books have a layer each; says which ones need drawing
  hold(ids) {
    const want = new Set(ids), limit = this.renderer.capabilities.maxArrayTextureLayers || 256;
    if (want.size > this.layers.length) this.make(Math.min(limit, Math.ceil(want.size * 1.25 / 8) * 8));
    const missing = [...want].filter((id) => !this.layers.includes(id));
    for (const id of missing) {
      const free = this.layers.findIndex((held) => held === null || !want.has(held));
      if (free >= 0) this.layers[free] = id;
    }
    return missing;
  }

  layerOf(id) { return this.layers.indexOf(id); }

  draw(id, canvas) {
    const layer = this.layerOf(id);
    if (layer < 0) return;
    const from = new THREE.CanvasTexture(canvas);
    from.flipY = false;
    this.renderer.copyTextureToTexture(from, this.uniform.value, null, new Vector3(0, 0, layer));
    from.dispose();
  }
}

// every spine, lettered on one canvas
class SpineArt {
  constructor(renderer, uniform, grid) {
    Object.assign(this, { renderer, uniform, grid });
    this.cells = new Map();
    this.room = 0;
  }

  // draws the spines of books not seen before; true if there were any
  letter(books) {
    const fresh = books.filter((b) => !this.cells.has(b.id));
    if (!fresh.length && this.canvas) return;
    if (this.cells.size + fresh.length > this.room) {
      this.cells.clear();
      fresh.splice(0, fresh.length, ...books);
      this.room = Math.ceil(books.length * 1.15 / 16) * 16 + 16;
      const fine = this.room <= 512, w = fine ? 64 : 32, h = fine ? 512 : 256;
      const across = Math.min(this.room, 4096 / w), down = Math.ceil(this.room / across);
      this.canvas = document.createElement("canvas");
      this.canvas.width = across * w;
      this.canvas.height = down * h;
      this.cell = [w, h];
      this.grid.value.set(across, down);
      this.uniform.value?.dispose();
      const t = this.uniform.value = new THREE.CanvasTexture(this.canvas);
      t.flipY = false;
      t.minFilter = THREE.LinearMipmapLinearFilter;
      t.anisotropy = 8;
    }
    const x = this.canvas.getContext("2d"), [w, h] = this.cell, across = this.grid.value.x;
    for (const b of fresh) {
      const n = this.cells.size;
      this.cells.set(b.id, n);
      drawSpine(x, (n % across) * w, Math.floor(n / across) * h, w, h, b, seedOf(b, "spine"));
    }
    this.uniform.value.needsUpdate = true;
  }
}

/* cloth colours found in covers, kept so a book has its colour at once on
   the next visit */
const KEPT = "bookbot_cloth";
const known = (() => { try { return JSON.parse(localStorage.getItem(KEPT)) || {}; } catch { return {}; } })();
let saving = 0;
function remember(url, cloth) {
  known[url] = cloth.map((v) => Math.round(v * 1e4) / 1e4);
  clearTimeout(saving);
  saving = setTimeout(() => {
    const all = Object.entries(known).slice(-3000);
    try { localStorage.setItem(KEPT, JSON.stringify(Object.fromEntries(all))); } catch { /* full or private */ }
  }, 1500);
}

/* ---------- the collection ---------- */

export class Books {
  constructor({ renderer, material, tables, calm, headers }) {
    Object.assign(this, { tables, calm, headers });
    this.group = new THREE.Group();
    this.records = new Map();
    this.seated = [];              // books on the tables
    this.leaving = [];
    this.flying = 0;
    this.time = 0;
    const covers = { value: null }, spines = { value: null }, grid = { value: new THREE.Vector2(1, 1) };
    this.covers = new CoverArt(renderer, covers);
    this.spines = new SpineArt(renderer, spines, grid);
    const fields = ["aPos", "aTurn", "aSize", "aTone", "aLit", "aFace"], shape = this.shape = bookShape(6);
    const cloth = (alpha, options) => material(BOOK_VS, BOOK_FS,
      { uCovers: covers, uSpines: spines, uGrid: grid, uAlpha: { value: alpha } }, options);
    this.solid = new Instances(shape, fields, cloth(1, { side: THREE.DoubleSide }), 3);
    this.ghosts = new Instances(shape, fields, cloth(0.62, {
      transparent: true, blending: THREE.CustomBlending, blendSrc: THREE.SrcAlphaFactor,
      blendDst: THREE.OneMinusSrcAlphaFactor,
    }), 8);
    this.shades = new Instances({ position: [[-1, -1, 0, 1, -1, 0, 1, 1, 0, -1, 1, 0], 3], index: [0, 1, 2, 0, 2, 3] },
      ["aAt", "aRight", "aUp"], material(SHADE_VS, SHADE_FS, {}, {
        side: THREE.DoubleSide, transparent: true, depthWrite: false, blending: THREE.CustomBlending,
        blendSrc: THREE.ZeroFactor, blendDst: THREE.SrcColorFactor,
      }), 2);
    this.stands = new Instances(standShape(), ["aFoot", "aSpan"], material(STAND_VS, STAND_FS, {}, { side: THREE.DoubleSide }), 3);
    this.group.add(this.shades.mesh, this.stands.mesh, this.solid.mesh, this.ghosts.mesh);
  }

  /* stand the library on the shelves as laid out by layout.js. `move` sends
     books through the air to their new places; otherwise they are just there */
  shelve(books, layout, move) {
    const fly = move && !this.calm(), keep = new Set(books.map((b) => b.id));
    let i = 0;
    for (const [id, rec] of this.records) if (!keep.has(id)) this.dismiss(rec, fly);
    this.spines.letter(books);
    for (const b of books) {
      const place = layout.places.get(b.id);
      let rec = this.records.get(b.id);
      const fresh = !rec;
      if (fresh) {
        rec = this.record(b, "shelf", !!b.ghost);
        this.records.set(b.id, rec);
      }
      rec.b = b;
      rec.face = place.face;
      const home = shelfPose(rec, place);
      if (!fly) this.settle(rec, home);
      else {
        if (fresh) this.settle(rec, fromAbove(rec));
        // a slow stagger: a stream of books crossing the room, not one blur
        this.send(rec, home, Math.min(SPREAD, i++ * 0.04) + seedOf(b, "wait") * 0.15);
      }
    }
    this.dress();
  }

  // the wishlist and the reading log, laid out on their tables
  seat(piles) {
    this.seated = this.tables.flatMap((table) => (piles[table.kind] || []).slice(0, SEATS.length).map((item, i, all) => {
      const b = { ...item, id: item.id || item.work_id };
      const rec = this.record(b, table.kind, table.kind === "wishlist");
      rec.face = true;
      rec.item = item;
      this.settle(rec, tablePose(rec, table, i, all));
      return rec;
    }));
    this.dress();
  }

  record(b, kind, ghost) {
    const seed = seedOf(b);
    return { b, kind, ghost, seed, ...sizeOf(b), cloth: known[b.cover_url] || clothOf(seedOf(b, "cloth")), hover: 0,
      pos: new Vector3(), turn: new Quaternion(), air: 0, key: `${kind}:${b.id}` };
  }

  *all() {
    yield* this.records.values();
    yield* this.seated;
    yield* this.leaving;
  }

  /* ---------- pictures ---------- */

  // covers for the books that show one, colours for the ones that don't
  dress() {
    const facing = [...this.all()].filter((r) => r.face);
    const size = this.covers.layers.length;
    let missing = new Set(this.covers.hold(facing.map((r) => r.key)));
    if (this.covers.layers.length !== size) missing = new Set(this.covers.layers.filter(Boolean));
    for (const rec of facing) {
      if (!missing.has(rec.key)) continue;
      this.covers.draw(rec.key, typesetCover(rec.b, rec.cloth, rec.seed));
      if (rec.b.cover_url) {
        fetchCover(rec.b.cover_url, this.headers(), (image) => {
          this.tint(rec, image);
          this.covers.draw(rec.key, fitCover(image, rec.cloth));
        });
      }
    }
    for (const rec of this.records.values()) {
      if (rec.face || !rec.b.cover_url || known[rec.b.cover_url] || rec.asked) continue;
      rec.asked = true;
      fetchCover(rec.b.cover_url, this.headers(), (image) => this.tint(rec, image), true);
    }
    this.write();
  }

  tint(rec, image) {
    const cloth = clothFrom(image);
    remember(rec.b.cover_url, cloth);
    rec.cloth = cloth;
    this.stale = true;
  }

  /* ---------- moving ---------- */

  settle(rec, home) {
    rec.home = home;
    rec.pos.copy(home.pos);
    rec.turn.copy(home.turn);
    rec.lit = home;
    rec.trip = null;
    rec.air = 0;
    this.stale = true;
  }

  send(rec, home, wait = 0, then = null) {
    const from = { pos: rec.pos.clone(), turn: rec.turn.clone(), lit: rec.lit || home };
    rec.home = home;
    if (from.pos.distanceTo(home.pos) < 0.004 && !then) { this.settle(rec, home); return; }
    rec.trip = { from, start: this.time + wait, then };
  }

  // a book that left the library goes up and out through the dome
  dismiss(rec, fly) {
    this.records.delete(rec.b.id);
    if (!fly) { this.stale = true; return; }
    this.leaving.push(rec);
    this.send(rec, fromAbove(rec), rec.seed * 0.3, () => { this.leaving.splice(this.leaving.indexOf(rec), 1); });
  }

  get busy() { return this.flying > 0; }

  tick(dt) {
    this.time += dt;
    this.flying = 0;
    for (const rec of this.all()) {
      if (rec.trip) {
        this.flying++;
        this.advance(rec);
        this.stale = true;
      }
      const reach = rec === this.hot && !rec.trip ? 1 : 0;
      if (Math.abs(rec.hover - reach) > 0.001) {
        rec.hover += (reach - rec.hover) * (1 - Math.exp(-dt * 11));
        this.stale = true;
      }
    }
    if (this.stale) this.write();
  }

  // out into the room, round the middle of it, and in again
  advance(rec) {
    const { from, start, then } = rec.trip, to = rec.home, s = rec.seed;
    const t = ease((this.time - start) / FLIGHT), air = Math.sin(t * Math.PI), h = (n) => (s * n) % 1;
    const a0 = Math.atan2(from.pos.x, -from.pos.z), a1 = Math.atan2(to.pos.x, -to.pos.z);
    const a = a0 + wrapAngle(a1 - a0) * t + air * (h(311) - 0.5) * 1.1;
    const r = mix(Math.hypot(from.pos.x, from.pos.z), Math.hypot(to.pos.x, to.pos.z), t) * (1 - air * (0.36 + 0.28 * h(577)));
    rec.pos.set(Math.sin(a) * r, mix(from.pos.y, to.pos.y, t) + air * (0.2 + 0.7 * h(1103)), -Math.cos(a) * r);
    rec.turn.slerpQuaternions(from.turn, to.turn, t);
    rec.turn.multiply(SPIN.setFromAxisAngle(AXIS.set(h(137) - 0.5, 0.35, h(211) - 0.5).normalize(), air * (h(71) > 0.5 ? 2.6 : -2.6)));
    rec.air = Math.min(1, air * 2.5);
    rec.lit = t < 0.5 ? from.lit : to;
    if (t >= 1) {
      this.settle(rec, to);
      then?.();
    }
  }

  /* ---------- to the GPU ---------- */

  write() {
    this.stale = false;
    const list = [...this.all()].filter((r) => !r.held);
    this.fill(this.solid, list.filter((r) => !r.ghost));
    this.fill(this.ghosts, list.filter((r) => r.ghost));
    const cast = list.filter((r) => r.lit && !r.ghost).flatMap((r) => r.lit.shades.map((s) => [s, r]));
    this.shades.fit(cast.length);
    const { aAt, aRight, aUp } = this.shades.data;
    cast.forEach(([s, r], i) => {
      aAt.set([s.at.x, s.at.y, s.at.z, s.dark * (1 - r.air) * (1 - r.hover * 0.35)], i * 4);
      aRight.set([s.right.x, s.right.y, s.right.z, s.soft], i * 4);
      aUp.set([s.up.x, s.up.y, s.up.z, 0], i * 4);
    });
    this.shades.sent();

    // a stand waits, empty, for a book in the reader's hands
    const standing = [...this.records.values()].filter((r) => r.lit?.foot);
    this.stands.fit(standing.length);
    const { aFoot, aSpan } = this.stands.data;
    standing.forEach((r, i) => {
      const { foot: p, right: q } = r.lit;
      aFoot.set([p.x, p.y, p.z, Math.max(0, 1 - r.air * 1.6)], i * 4);
      aSpan.set([q.x, q.y, q.z, r.w], i * 4);
    });
    this.stands.sent();
  }

  fill(set, list) {
    set.fit(list.length);
    const d = set.data;
    list.forEach((r, i) => {
      const k = i * 4, l = r.lit, o = l.out, p = r.pos, reach = r.hover * 0.06, n = r.face ? this.covers.layerOf(r.key) : -1;
      d.aPos.set([p.x + o.x * reach, p.y + o.y * reach, p.z + o.z * reach, r.face ? 0 : 1], k);
      d.aTurn.set([r.turn.x, r.turn.y, r.turn.z, r.turn.w], k);
      d.aSize.set([r.th * (l.thin || 1), r.h, r.w, r.air], k);
      d.aTone.set([...r.cloth, this.spines.cells.get(r.b.id) ?? 0], k);
      d.aLit.set(l.light, k);
      d.aFace.set([l.right.x, l.right.z, n, r.seed], k);
    });
    set.sent();
  }

  /* ---------- reaching for one ---------- */

  // the nearest book a ray meets; `slack` widens books for fingertips
  pick(ray, slack = 0) {
    let best = Infinity, hit = null;
    const o = new Vector3(), d = new Vector3(), q = new Quaternion();
    for (const rec of this.all()) {
      if (rec.trip || rec.held) continue;
      q.copy(rec.turn).invert();
      o.copy(ray.origin).sub(rec.pos).applyQuaternion(q);
      d.copy(ray.direction).applyQuaternion(q);
      let near = 0, far = best;
      for (const [k, half] of [["x", rec.th / 2], ["y", rec.h / 2], ["z", rec.w / 2]]) {
        const a = (-half - slack - o[k]) / d[k], b = (half + slack - o[k]) / d[k];
        near = Math.max(near, Math.min(a, b));
        far = Math.min(far, Math.max(a, b));
      }
      if (near < far) { best = near; hit = rec; }
    }
    return hit && { rec: hit, distance: best };
  }

  // take a book out of the picture while the reader holds it, and back
  take(rec) { rec.held = true; rec.hover = 0; this.stale = true; }
  give(rec) { rec.held = false; this.stale = true; }
}

const SPIN = new Quaternion(), AXIS = new Vector3();

/* ---------- places ---------- */

const frameOf = (row) => ({
  o: new Vector3(...row.o), r: new Vector3(...row.r), n: new Vector3(...row.n), yaw: Math.atan2(row.n[0], row.n[2]),
});

function shelfPose(rec, { row, x, face, thin }) {
  const f = row.frame ??= frameOf(row), th = rec.th * thin, lean = face ? LEAN : 0;
  const run = th * Math.cos(lean) + rec.h * Math.sin(lean);          // front to back
  const depth = face ? STEP - run / 2 : FRONT - rec.w / 2 + (rec.seed - 0.5) * 0.008;
  const lift = face ? 0.005 : 0, high = lift + (rec.h * Math.cos(lean) + th * Math.sin(lean)) / 2;
  const pos = f.o.clone().addScaledVector(f.r, x).addScaledVector(f.n, depth);
  pos.y += high;
  const turn = about(UP, f.yaw);
  if (face) turn.multiply(about(RIGHT, -lean)).multiply(about(UP, -Math.PI / 2));

  const wide = (face ? rec.w : th) / 2, deep = (face ? th + (run - th) * 0.6 : rec.w) / 2;
  const under = f.o.clone().addScaledVector(f.r, x).addScaledVector(f.n, face ? STEP - deep : depth);
  under.y += 0.0015;
  const behind = f.o.clone().addScaledVector(f.r, x).addScaledVector(f.n, 0.0015);
  behind.y += rec.h * 0.47;
  const [lx, ly, lw, lh] = row.lm;
  return {
    pos, turn, thin, out: f.n, right: f.r, foot: face && f.o.clone().addScaledVector(f.r, x).addScaledVector(f.n, STEP),
    light: [lx + lw * x / row.w, ly + lh * high / row.h, lw / row.w, lh / row.h],
    shades: [
      { at: under, right: f.r.clone().multiplyScalar(wide), up: f.n.clone().multiplyScalar(deep), soft: face ? 0.032 : 0.014,
        dark: face ? 0.8 : 0.6 },
      { at: behind, right: f.r.clone().multiplyScalar(wide), up: UP.clone().multiplyScalar(rec.h * 0.47), soft: face ? 0.085 : 0.02,
        dark: face ? 0.6 : 0.72 },
    ],
  };
}

// one stands against the candlestick, the rest lie either side of the ledger
const SEATS = [
  { stand: true, x: 0, z: -0.12, spot: "front" },
  { x: -0.31, z: 0.01, spot: "left" }, { x: 0.31, z: 0.01, spot: "right" },
  { x: -0.31, z: 0.01, spot: "left", on: 1 }, { x: 0.31, z: 0.01, spot: "right", on: 2 },
  { x: -0.31, z: 0.01, spot: "left", on: 3 },
];

function tablePose(rec, table, i, all) {
  const f = table.frame ??= frameOf(table), seat = SEATS[i];
  const pos = f.o.clone().addScaledVector(f.r, seat.x).addScaledVector(f.n, seat.z), spot = table.lm[seat.spot];
  if (seat.stand) {
    const lean = 0.3, high = (rec.h * Math.cos(lean) + rec.th * Math.sin(lean)) / 2;
    const under = pos.clone().addScaledVector(f.n, 0.03);
    under.y += 0.002;
    pos.y += high;
    return {
      pos, turn: about(UP, f.yaw).multiply(about(RIGHT, -lean)).multiply(about(UP, -Math.PI / 2)), out: f.n, right: f.r,
      light: [...spot, 1e-6, 1e-6],
      shades: [{ at: under, right: f.r.clone().multiplyScalar(rec.w / 2), up: f.n.clone().multiplyScalar(0.045), soft: 0.04,
        dark: 0.7 }],
    };
  }
  let below = 0;
  for (let j = seat.on; j; j = SEATS[j].on) below += sizeOf({ ...all[j], id: all[j].id || all[j].work_id }).th + 0.001;
  const swing = (rec.seed - 0.5) * 0.35 + seat.x * 0.5, r = f.r.clone().applyAxisAngle(UP, swing), n = f.n.clone().applyAxisAngle(UP, swing);
  const under = pos.clone();
  under.y += below + 0.002;
  pos.y += below + rec.th / 2;
  return {
    pos, turn: about(UP, f.yaw + swing - Math.PI / 2).multiply(about(OUT, Math.PI / 2)), out: UP, right: f.r,
    light: [...spot, 0, 0],
    shades: [{ at: under, right: r.multiplyScalar(rec.w / 2), up: n.multiplyScalar(rec.h / 2), soft: 0.03, dark: 0.75 }],
  };
}

// somewhere up in the dome, where new books come from and old ones go
function fromAbove(rec) {
  const a = rec.seed * 2 * Math.PI, r = 0.4 + ((rec.seed * 17) % 1);
  const home = rec.home || { light: [0, 0, 0, 0], shades: [], right: RIGHT, out: OUT };
  return {
    ...home, shades: [], pos: new Vector3(Math.sin(a) * r, 5.4, -Math.cos(a) * r),
    turn: about(UP, a * 3).multiply(about(RIGHT, 1.2)),
  };
}
