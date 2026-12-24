/* view.js: the shelves room as one object. It owns the camera and the
   pointer, and says what was tapped; shelf3d.js decides what that means. */

import * as THREE from "../vendor/three.module.min.js";
import { Books, ease, sizeOf } from "./books.js";
import { loadFonts } from "./covers.js";
import { Held } from "./held.js";
import { arrange } from "./layout.js";
import { candles, dust, hearth, Plaques, quill, rose, sky } from "./props.js";
import { loadRoom, Room } from "./room.js";
import { Stage } from "./stage.js";

const { Vector3 } = THREE;
const clamp = (v, a, b) => Math.min(b, Math.max(a, v));
const mix = (a, b, t) => a + (b - a) * t;
/* where the reader stands to begin with. The camera swings round (px, pz),
   the middle of the room unless something is being looked at closely; rise
   is how much of the step over the rose it takes on the way, and glass how
   far the eye has got used to the light outside */
const REST = { turn: 0, back: 1.55, tilt: -0.055, eye: 1.62, px: 0, pz: 0, rise: 1, glass: 0 };
const ROOM = { px: 0, pz: 0, rise: 1, glass: 0 };
const NEAR = -2.05, FAR = 1.8;                                    // how close to the shelves, how far back
const TAP = 9;                                                    // pixels a finger may wander and still tap

export class View {
  /* on: {tap(rec), ledger(kind), hover(rec | {ledger} | {place, near} | null),
     place(near), touch()}
     calm(): true when the reader prefers less motion; headers(): for /api/cover */
  constructor(box, { on, calm, headers }) {
    Object.assign(this, { box, on, calm, headers });
    this.small = matchMedia("(pointer: coarse)").matches && Math.min(screen.width, screen.height) < 820;
    const canvas = this.canvas = document.createElement("canvas");
    this.stage = new Stage(canvas, this.small);           // throws without WebGL
    box.prepend(canvas);
    this.at = { ...REST };
    this.to = { ...REST };
    this.drift = { turn: 0, tilt: 0 };
    this.lean = { x: 0, y: 0, tx: 0, ty: 0 };             // a little parallax under the mouse
    this.keys = new Set();
    this.lamp = 0;
    this.listen();
    new ResizeObserver(() => this.resize()).observe(box);
    this.resize();
  }

  async load(progress) {
    const [assets] = await Promise.all([loadRoom(this.stage.renderer, this.small, progress), loadFonts()]);
    const { model } = assets, { world, material, scene } = this.stage;
    this.model = model;
    this.stage.light(assets);
    this.room = new Room(assets, material);
    this.books = new Books({
      renderer: this.stage.renderer, material, tables: model.meta.tables, calm: this.calm, headers: this.headers,
    });
    this.plaques = new Plaques(material);
    this.rose = rose(model.meta.rose, material);
    this.dust = dust(this.small ? 420 : 1000, material);
    world.add(this.room.group, this.books.group, this.plaques.mesh, sky(model.windows, material), candles(model.flames, material),
      hearth(model.meta.fire, material), this.rose.group);
    const desk = model.meta.tables.find((t) => t.kind === "wishlist");
    this.quill = quill(desk, material);
    world.add(this.quill.group);
    const g = new THREE.BufferGeometry();
    for (const [k, v] of Object.entries(this.books.shape)) {
      if (k === "index") g.setIndex(v); else g.setAttribute(k, new THREE.Float32BufferAttribute(v[0], v[1]));
    }
    this.held = new Held({ books: this.books, material, geometry: g, spines: this.books.spines, calm: this.calm, headers: this.headers });
    scene.add(this.held.mesh, this.dust);
    this.ledgers = model.meta.tables.map((t) => new Ledger(t));
    this.places = [new Flower(model.meta.rose), ...model.windows.map((w) => new Window(w))];
    this.room.open(model.meta.always);
    this.ready = true;
    this.enterRoom();
  }

  /* ---------- the collection ---------- */

  // groups: [{key, label, items}], see layout.js
  shelve(books, groups, { run, move }) {
    const items = (g) => g.items.map((b) => ({ id: b.id, cover: !!b.cover_url, ...sizeOf(b) }));
    const layout = arrange({
      rows: this.model.rows, always: this.model.meta.always, run, groups: groups.map((g) => ({ ...g, items: items(g) })),
    });
    this.room.open(layout.bays);
    this.books.shelve(books, layout, move);
    this.shelfPlaques = layout.plaques;
    this.engrave();
    return layout.stops;
  }

  // piles: {wishlist: [...], reading: [...]}
  seat(piles) {
    if (this.held.busy) return false;       // never clear a table someone is reading from
    this.books.seat(piles);
    this.piles = piles;
    this.engrave();
    return true;
  }

  engrave() {
    const vec = (a) => new Vector3(...a), up = new Vector3(0, 1, 0);
    const edges = (this.shelfPlaques || []).map(({ row, x, room, text }) => {
      const counter = row.row === 3;        // the lowest shelf is the cupboard top, with a moulding
      const at = vec(row.o).addScaledVector(vec(row.r), x).addScaledVector(vec(row.n), row.depth + (counter ? 0.068 : 0.006));
      at.y -= counter ? 0.026 : 0.017;
      return { text, at, right: vec(row.r), up, most: Math.min(room, 0.62) };
    });
    const tables = this.model.meta.tables.map((t) => {
      const n = (this.piles?.[t.kind] || []).length, name = t.kind === "wishlist" ? "Wishlist" : "Reading log";
      const tilt = vec(t.n).multiplyScalar(-0.75).add(up).normalize();
      const at = vec(t.o).addScaledVector(vec(t.n), 0.375);
      at.y += 0.021;
      return { text: n ? `${name} \u00b7 ${n}` : name, at, right: vec(t.r), up: tilt, most: 0.36 };
    });
    this.plaques.engrave([...edges, ...tables]);
  }

  /* ---------- where the reader looks ---------- */

  // to a group's shelves, close enough to fill the view with them
  visit(rows) {
    const near = rows.filter((r) => r.bay === rows[0].bay), y = near.map((r) => r.o[1]);
    const low = Math.min(...y), high = Math.max(...y) + 0.42, { camera } = this.stage;
    const half = Math.tan(camera.fov * Math.PI / 360), tall = (high - low) * 0.56 / half, wide = 0.72 / (half * camera.aspect);
    const away = Math.max(tall, wide, 1.5), middle = (low + high) / 2, eye = clamp(mix(1.5, middle, 0.55), 1.25, 1.85);
    this.focused = null;
    this.glide({
      ...ROOM, turn: rows[0].bay * this.model.meta.step, back: clamp(away - 3.8, NEAR, FAR), eye, tilt: Math.atan2(middle - eye, away),
    }, 1.7);
  }

  rest() { this.focused = null; this.glide(REST, 2); }

  // up close to a window or the rose; leave() goes back to where they stood
  focus(place) {
    if (!this.focused) this.before = { ...(this.trip?.to || this.to) };
    this.focused = place;
    this.glide(place.pose(this.stage.camera), 2);
    this.on.place(true);
  }

  leave() {
    this.focused = null;
    this.glide(this.before, 1.7);
    this.trip.home = true;
    this.on.place(false);
  }

  glide(goal, seconds) {
    const from = { ...this.to }, to = { ...from, ...goal };
    to.turn = from.turn + (((to.turn - from.turn + Math.PI) % (2 * Math.PI)) + 2 * Math.PI) % (2 * Math.PI) - Math.PI;
    this.trip = { from, to, t: 0, seconds: this.calm() ? 0.01 : seconds };
    this.drift = { turn: 0, tilt: 0 };
  }

  enterRoom() {
    const { u, final } = this.stage;
    if (this.calm()) { this.lit = 1; final.uniforms.uFade.value = 1; return; }
    this.waking = 0;
    this.lit = 0;
    u.uReveal.value = this.stage.hour > 1.5 ? 1 : 0;
    Object.assign(this.to, { back: 0.9, tilt: -0.12, eye: 1.34, turn: 0.42 });
    Object.assign(this.at, this.to);
    this.glide(REST, 5);
  }

  step(dt) {
    const { to, at, keys, drift } = this, { camera, u, final } = this.stage;
    if (this.trip) {
      const g = this.trip;
      g.t += dt / g.seconds;
      for (const k in g.to) to[k] = mix(g.from[k], g.to[k], ease(g.t));
      if (g.t >= 1) this.trip = null;
    }
    const held = (a, b) => (keys.has(a) || keys.has(b) ? 1 : 0);
    const aside = held("KeyD", "ArrowRight") - held("KeyA", "ArrowLeft"), on = held("KeyW", "ArrowUp") - held("KeyS", "ArrowDown");
    if (on && this.focused) this.leave();
    else if ((aside || on) && !this.held.busy) {
      this.trip = null;
      const fast = held("ShiftLeft", "ShiftRight") ? 2 : 1;
      to.turn += aside * dt * 0.8 * fast;
      to.back -= on * dt * 1.4 * fast;
    }
    if (!this.finger && !this.trip) {        // a flick carries on turning for a moment
      to.turn += drift.turn * dt;
      to.tilt += drift.tilt * dt;
    }
    const fade = Math.exp(-dt * 4);
    drift.turn *= fade;
    drift.tilt *= fade;
    to.tilt = clamp(to.tilt, -0.6, 0.9);
    to.back = clamp(to.back, NEAR, FAR);
    if (!this.trip && !this.focused) for (const n in ROOM) to[n] += (ROOM[n] - to[n]) * (1 - Math.exp(-dt * 3));   // a step back cut short by a drag still ends in the room
    if (to.back > 0.6 && !this.trip && !this.focused) to.eye += (REST.eye - to.eye) * (1 - Math.exp(-dt * 2));
    const k = 1 - Math.exp(-dt * (this.trip ? 30 : 12)), t = u.uTime.value, sway = this.calm() ? 0 : 1;
    for (const n in to) at[n] = mix(at[n], to[n], k);

    // the path to the shelves passes over the rose, so rise a little there
    const over = 0.12 * at.rise * Math.exp(-(((at.back - 0.15) / 0.35) ** 2));
    const l = this.lean, q = 1 - Math.exp(-dt * 3);
    l.x += (l.tx - l.x) * q;
    l.y += (l.ty - l.y) * q;
    camera.position.set(at.px - Math.sin(at.turn) * at.back + Math.sin(t * 0.31) * 0.012 * sway,
      at.eye + over + Math.sin(t * 0.43) * 0.008 * sway, at.pz + Math.cos(at.turn) * at.back);
    camera.rotation.set(at.tilt - l.y * 0.022 * sway, -at.turn - l.x * 0.035 * sway, 0, "YXZ");
    camera.updateMatrixWorld();

    // close to the shelves the reader's own candle helps
    this.lamp = mix(this.lamp, clamp(0.3 - at.back, 0, 1), 1 - Math.exp(-dt * 2.6));
    u.uLamp.value.set(camera.position.x - Math.cos(at.turn) * 0.45, camera.position.y + 0.42, camera.position.z - Math.sin(at.turn) * 0.45,
      this.lamp * 0.3 * (1 + 0.03 * Math.sin(t * 9)));

    if (this.waking !== undefined) {         // candles catch, then the sun comes up
      this.waking += dt;
      final.uniforms.uFade.value = clamp(this.waking / 1.4, 0, 1) ** 1.5;
      this.lit = clamp((this.waking - 0.2) / 1.2, 0, 1);
      u.uReveal.value = Math.max(u.uReveal.value, ease((this.waking - 1) / 3.6));
      if (this.waking > 5) this.waking = undefined;
    }
  }

  /* ---------- the loop ---------- */

  setRunning(on) {
    if (on === this.running) return;
    this.running = on;
    this.last = 0;
    this.keys.clear();
    this.stage.renderer.setAnimationLoop(on ? (now) => this.tick(now) : null);
  }

  tick(now) {
    if (!this.ready) return;
    const ms = this.last ? now - this.last : 16, dt = Math.min(0.05, ms / 1000), { stage } = this;
    this.last = now;
    stage.u.uTime.value += dt;
    if (this.hourGoal !== undefined) stage.hour += (this.hourGoal - stage.hour) * (1 - Math.exp(-dt * 1.7));
    this.step(dt);
    stage.setHour(this.lit, this.at.glass);
    this.books.tick(dt);
    stage.dim = this.held.tick(dt, stage.u.uTime.value, stage.camera, this.freeSpace(), stage.exposure);
    if (!this.calm()) this.rose.turn(stage.u.uTime.value * 0.12);
    this.quill.tick(dt, stage.u.uTime.value, this.calm());
    stage.draw((reflected) => this.room.show(reflected), [this.held.mesh, this.dust]);
    stage.pace(ms, now);
  }

  resize() {
    this.stage.resize();
    if (this.focused) this.glide(this.focused.pose(this.stage.camera), 0.5);
    if (this.ready && this.running) this.stage.draw((reflected) => this.room.show(reflected), [this.held.mesh, this.dust]);
  }

  setHour(n, now) {
    this.hourGoal = n;
    if (now) this.stage.hour = n;
  }

  /* the largest part of the canvas the detail sheet leaves free, in canvas
     fractions: beside it on a wide screen, above it on a phone */
  freeSpace() {
    const c = this.canvas.getBoundingClientRect(), s = this.cover?.getBoundingClientRect();
    const whole = { x: 0, y: 0, w: 1, h: 1 };
    if (!s || !s.width) return whole;
    const cut = (l, t, r, b) => {
      const x0 = Math.max(l, c.left), y0 = Math.max(t, c.top, 0), x1 = Math.min(r, c.right), y1 = Math.min(b, c.bottom);
      return { x: (x0 - c.left) / c.width, y: (y0 - c.top) / c.height, w: Math.max(0, x1 - x0) / c.width, h: Math.max(0, y1 - y0) / c.height };
    };
    const reach = (f) => Math.min(f.w * c.width * 1.5, f.h * c.height);        // a cover is half as tall again as wide
    const beside = cut(-Infinity, -Infinity, s.left, Infinity), above = cut(-Infinity, -Infinity, Infinity, s.top);
    return reach(beside) >= reach(above) ? beside : above;
  }

  /* ---------- pointer and keys ---------- */

  ray(x, y) {
    const r = this.canvas.getBoundingClientRect(), { camera } = this.stage;
    const p = new Vector3((x - r.left) / r.width * 2 - 1, 1 - (y - r.top) / r.height * 2, 0.5).unproject(camera);
    return new THREE.Ray(camera.position.clone(), p.sub(camera.position).normalize());
  }

  // the book, ledger, window or rose under a point
  find(x, y, slack) {
    const ray = this.ray(x, y), book = this.books.pick(ray, slack);
    let best = book?.distance ?? Infinity, hit = book?.rec ?? null;
    for (const l of [...this.ledgers, ...this.places, this.quill]) {
      const d = l.distance(ray);
      if (d < best) { best = d; hit = l; }
    }
    return hit;
  }

  tap(x, y) {
    if (this.held.busy) return;
    const hit = this.find(x, y, this.small ? 0.006 : 0) || (this.small ? null : this.books.hot);
    if (hit?.ledger) {
      if (hit.ledger === "wishlist" && !this.calm()) this.quill.write();
      this.on.ledger(hit.ledger);
    } else if (hit?.b) {
      if (!hit.trip) this.on.tap(hit);
    } else if (this.focused) this.leave();
    else if (hit) this.focus(hit);
  }

  hover(x, y) {
    const hit = this.held.busy ? null : this.find(x, y, 0);
    if (hit === this.hovered) return;
    this.hovered = hit;
    this.books.hot = hit?.b ? hit : null;
    this.quill.hot = hit?.ledger === "wishlist";
    this.canvas.style.cursor = hit ? "pointer" : "grab";
    this.on.hover(hit?.place ? { place: hit.place, near: !!this.focused } : hit);
  }

  listen() {
    const el = this.canvas, down = new Map();
    let spread = 0;
    const apart = () => { const [a, b] = [...down.values()]; return Math.hypot(a.x - b.x, a.y - b.y); };

    el.addEventListener("pointerdown", (e) => {
      if (!this.ready) return;
      try { el.setPointerCapture(e.pointerId); } catch { /* synthetic events have no capture */ }
      down.set(e.pointerId, { x: e.clientX, y: e.clientY });
      if (down.size === 1) this.finger = { moved: 0, since: performance.now(), last: performance.now() };
      else { spread = apart(); if (this.finger) this.finger.moved = Infinity; }
      this.on.touch();
    });

    el.addEventListener("pointermove", (e) => {
      if (!this.ready) return;
      const r = el.getBoundingClientRect();
      if (e.pointerType === "mouse") {
        this.lean.tx = (e.clientX - r.left) / r.width * 2 - 1;
        this.lean.ty = (e.clientY - r.top) / r.height * 2 - 1;
      }
      const p = down.get(e.pointerId), now = performance.now();
      if (!p) {
        if (e.pointerType === "mouse" && now - (this.looked || 0) > 40 && !this.books.busy) {
          this.looked = now;
          this.hover(e.clientX, e.clientY);
        }
        return;
      }
      const dx = e.clientX - p.x, dy = e.clientY - p.y;
      p.x = e.clientX;
      p.y = e.clientY;
      if (down.size > 1) {
        const s = apart();
        this.approach((s - spread) * 0.008);
        spread = s;
        return;
      }
      const f = this.finger;
      f.moved += Math.abs(dx) + Math.abs(dy);
      if (f.moved < TAP || this.held.busy) return;
      this.trip = null;
      const k = this.stage.camera.fov * Math.PI / 180 / r.height, dt = Math.max(0.008, (now - f.last) / 1000);
      f.last = now;
      const turn = -dx * k * 1.1, tilt = dy * k * 0.9;
      this.to.turn += turn;
      this.to.tilt += tilt;
      this.drift.turn = mix(this.drift.turn, turn / dt, 0.45);
      this.drift.tilt = mix(this.drift.tilt, tilt / dt, 0.45);
    });

    const up = (e) => {
      if (!down.delete(e.pointerId) || down.size) return;
      const f = this.finger, now = performance.now();
      this.finger = null;
      if (f.moved < TAP && now - f.since < 500 && e.type === "pointerup") this.tap(e.clientX, e.clientY);
      else if (now - f.last > 80) this.drift = { turn: 0, tilt: 0 };       // it came to rest before letting go
    };
    el.addEventListener("pointerup", up);
    el.addEventListener("pointercancel", up);
    // a finger's tap is done by now; the click the browser sends after it would
    // land on the sheet that tap just opened, and close it again
    el.addEventListener("touchend", (e) => e.preventDefault(), { passive: false });
    el.addEventListener("pointerleave", () => {
      if (!this.ready) return;
      this.hovered = this.books.hot = null;
      this.quill.hot = false;
      this.on.hover(null);
    });
    el.addEventListener("wheel", (e) => {
      e.preventDefault();
      if (!this.ready || this.held.busy) return;
      this.on.touch();
      this.approach(-e.deltaY * 0.003);
    }, { passive: false });

    window.addEventListener("keydown", (e) => {
      if (!this.running || this.held?.busy || /^(INPUT|TEXTAREA|SELECT)$/.test(e.target?.tagName) || e.metaKey || e.ctrlKey || e.altKey) return;
      if (e.code === "Escape") { if (this.focused) this.leave(); else this.rest(); }
      if (!/^(Key[WASD]|Arrow(Up|Down|Left|Right)|Shift(Left|Right))$/.test(e.code)) return;
      this.keys.add(e.code);
      if (e.code.startsWith("Arrow")) e.preventDefault();
    });
    window.addEventListener("keyup", (e) => this.keys.delete(e.code));
    window.addEventListener("blur", () => this.keys.clear());
  }

  approach(amount) {
    if (this.focused) {                       // a little in or out, and well out means leaving
      const { back } = this.focused.pose(this.stage.camera), next = this.to.back - amount * 0.35;
      if (next > back + 0.3) { if (!this.trip) this.leave(); } else if (!this.trip) this.to.back = Math.max(back - 0.22, next);
      return;
    }
    if (this.trip?.home) return;              // the rest of the scroll that stepped back
    this.trip = null;
    this.to.back = clamp(this.to.back - amount, NEAR, FAR);
  }
}

// the rose: a tap on the flower or its stem, not on the shelves seen past it
class Flower {
  constructor([x, y, z]) {
    Object.assign(this, { place: "rose", at: { x, y, z }, foot: new Vector3(x, y, z), top: new Vector3(x, y + 0.42, z) });
  }

  distance(ray) {
    const p = new Vector3();
    return ray.distanceSqToSegment(this.foot, this.top, p) < 0.1 ** 2 ? p.distanceTo(ray.origin) - 0.1 : Infinity;
  }

  pose({ fov, aspect }) {
    const half = Math.tan(fov * Math.PI / 360), back = Math.max(0.235 / half, 0.17 / (half * aspect));
    const eye = this.at.y + 0.55, middle = this.at.y + 0.29;
    return { back, eye, tilt: Math.atan2(middle - eye, back), px: this.at.x, pz: this.at.z, rise: 0, glass: 0 };
  }
}

// a window: near enough to look out of it
class Window {
  constructor({ c, r, n, w, h }) {
    Object.assign(this, { place: "window", c: new Vector3(...c), r: new Vector3(...r), n: new Vector3(...n), w, h });
    this.plane = new THREE.Plane().setFromNormalAndCoplanarPoint(this.n, this.c);
  }

  distance(ray) {
    const p = ray.intersectPlane(this.plane, new Vector3());
    if (!p) return Infinity;
    const d = p.clone().sub(this.c);
    return Math.abs(d.dot(this.r)) < this.w / 2 && Math.abs(d.y) < this.h / 2 ? p.distanceTo(ray.origin) : Infinity;
  }

  // standing at the glass, so turning looks about rather than walking round
  pose({ fov, aspect }) {
    const half = Math.tan(fov * Math.PI / 360), away = clamp(Math.max(0.60 / half, this.w * 0.54 / (half * aspect)), 1.05, 1.9);
    return {
      turn: Math.atan2(-this.n.x, this.n.z), back: 0, eye: this.c.y + 0.1, tilt: 0.02,
      px: this.c.x + this.n.x * away, pz: this.c.z + this.n.z * away, rise: 0, glass: 1,
    };
  }
}

// the open ledger on a table: tap it for the whole list
class Ledger {
  constructor(table) {
    this.ledger = table.kind;
    this.sphere = new THREE.Sphere(new Vector3(...table.o).addScaledVector(new Vector3(...table.n), 0.2).add(new Vector3(0, 0.02, 0)), 0.17);
  }

  distance(ray) {
    const p = ray.intersectSphere(this.sphere, new Vector3());
    return p ? p.distanceTo(ray.origin) : Infinity;
  }
}
