/* room.js: fetches the baked room and turns it into meshes.
   room.bin is what tools/alcove/export.py wrote: one JSON header, then the
   vertex data quantised, delta coded and gzipped. */

import * as THREE from "../vendor/three.module.min.js";
import { ROOM_FS, ROOM_VS } from "./shaders.js";

const SHELL = 0, SHELVES = 1, PANELLING = 2;     // what a group of triangles belongs to
const here = (name) => new URL(name, import.meta.url).href;

async function bytes(name) {
  const res = await fetch(here(name));
  if (!res.ok) throw new Error(`${name}: ${res.status}`);
  return res.arrayBuffer();
}

async function picture(name) {
  const blob = new Blob([await bytes(name)], { type: "image/webp" });
  return createImageBitmap(blob, { premultiplyAlpha: "none", colorSpaceConversion: "none" });
}

async function texture(renderer, name, { tile = false, sharp = 8 } = {}) {
  const t = new THREE.Texture(await picture(name));
  t.flipY = false;
  t.wrapS = t.wrapT = tile ? THREE.RepeatWrapping : THREE.ClampToEdgeWrapping;
  t.anisotropy = sharp;
  t.minFilter = THREE.LinearMipmapLinearFilter;
  t.needsUpdate = true;
  renderer.initTexture(t);
  t.image.close?.();       // it lives on the GPU now
  return t;
}

async function cube(name) {
  const strip = await picture(name), n = strip.height;
  const faces = await Promise.all([0, 1, 2, 3, 4, 5].map((i) => createImageBitmap(strip, i * n, 0, n, n)));
  const t = new THREE.CubeTexture(faces);
  t.minFilter = THREE.LinearMipmapLinearFilter;
  t.generateMipmaps = true;
  t.needsUpdate = true;
  return t;
}

/* everything the room needs from the network. `small` picks the half-size
   light for phones; `done(share)` reports progress. */
export async function loadRoom(renderer, small, done = () => {}) {
  const light = small ? "_small" : "", tile = { tile: true, sharp: small ? 4 : 8 }, flat = { sharp: 4 };
  const jobs = {
    model: bytes("room.bin").then(unpack),
    day: texture(renderer, `light_day${light}.webp`, flat),
    night: texture(renderer, `light_night${light}.webp`, flat),
    mirrorDay: cube("mirror_day.webp"),
    mirrorNight: cube("mirror_night.webp"),
    orn: texture(renderer, "orn.webp", tile),
    wood: texture(renderer, "wood.webp", tile),
    marble: texture(renderer, "marble.webp", tile),
    floor: texture(renderer, "floor.webp", tile),
    fresco: texture(renderer, "fresco.webp", { tile: true, sharp: 4 }),
    panel: texture(renderer, "panel.webp", flat),
  };
  const names = Object.keys(jobs);
  let ready = 0;
  const got = await Promise.all(names.map((k) => jobs[k].then((v) => { done(++ready / names.length); return v; })));
  return Object.fromEntries(names.map((k, i) => [k, got[i]]));
}

async function unpack(zipped) {
  const stream = new Blob([zipped]).stream().pipeThrough(new DecompressionStream("gzip"));
  const raw = await new Response(stream).arrayBuffer();
  const length = new DataView(raw).getUint32(0, true);
  const head = JSON.parse(new TextDecoder().decode(new Uint8Array(raw, 4, length)));
  const n = head.vertices;
  let at = 4 + length;

  // a table of n rows, stored column by column as steps from the row before
  const table = (Stored, columns, Kept = Stored) => {
    const a = new Stored(raw, at, n * columns), out = new Kept(n * columns);
    const mask = Stored === Uint16Array ? 0xffff : 0xff;
    for (let k = 0; k < columns; k++) {
      let s = 0;
      for (let i = 0, j = k * n; i < n; i++, j++) {
        s = (s + a[j]) & mask;
        out[i * columns + k] = s;
      }
    }
    at += (a.byteLength + 3) & ~3;
    return out;
  };
  const place = table(Uint16Array, 3), where = table(Uint16Array, 2), lm = table(Uint16Array, 2);
  const normal = table(Uint8Array, 3, Int8Array), tint = table(Uint8Array, 3);

  const planes = new Uint8Array(raw, at, head.indices * 4), index = new Uint32Array(head.indices);
  for (let i = 0, s = 0, m = head.indices; i < m; i++) {
    const v = planes[i] | (planes[i + m] << 8) | (planes[i + 2 * m] << 16) | (planes[i + 3 * m] << 24);
    s += (v >>> 1) ^ -(v & 1);
    index[i] = s;
  }

  const position = new Float32Array(n * 3), uv = new Float32Array(n * 2);
  for (let i = 0; i < n * 3; i++) {
    const k = i % 3;
    position[i] = head.lo[k] + place[i] / 65535 * (head.hi[k] - head.lo[k]);
  }
  for (const [, , material, start, count] of head.groups) {
    const [a, b] = head.uv[material];
    for (let i = start; i < start + count; i++) {
      const v = index[i] * 2;
      uv[v] = a[0] + where[v] / 65535 * (b[0] - a[0]);
      uv[v + 1] = a[1] + where[v + 1] / 65535 * (b[1] - a[1]);
    }
  }
  const attributes = {
    position: new THREE.BufferAttribute(position, 3),
    normal: new THREE.BufferAttribute(normal, 3, true),
    uv: new THREE.BufferAttribute(uv, 2),
    lm: new THREE.BufferAttribute(lm, 2, true),
    tint: new THREE.BufferAttribute(tint, 3, true),
  };
  return { ...head, attributes, index: new THREE.BufferAttribute(index, 1) };
}

/* the meshes: one per material per bay, plus a coarse twin of each that only
   the reflection in the floor uses */
export class Room {
  constructor(assets, material) {
    const { model } = assets;
    this.group = new THREE.Group();
    this.parts = [];
    this.floor = [];
    const materials = model.materials.map((name) => material(ROOM_VS, ROOM_FS, {
      uMap: { value: assets[name] || (name === "cloth" ? assets.orn : null) },
    }, { side: THREE.DoubleSide }, `#define M_${name.toUpperCase()}`));

    for (const [part, bay, m, start, count, roughStart, roughCount] of model.groups) {
      const sphere = this.bounds(model, start, count);
      const mesh = (from, n) => {
        const g = new THREE.BufferGeometry();
        for (const k in model.attributes) g.setAttribute(k, model.attributes[k]);
        g.setIndex(model.index);
        g.setDrawRange(from, n);
        g.boundingSphere = sphere;
        const o = new THREE.Mesh(g, materials[m]);
        o.matrixAutoUpdate = false;
        this.group.add(o);
        return o;
      };
      const fine = mesh(start, count);
      if (model.materials[m] === "floor") {
        fine.renderOrder = 5;       // drawn last of the room, it covers most of the screen
        this.floor.push(fine);
        continue;
      }
      const rough = mesh(roughStart, roughCount);
      rough.visible = false;
      this.parts.push({ part, bay, fine, rough, shown: part !== SHELVES });
    }
  }

  bounds(model, start, count) {
    const p = model.attributes.position.array, ix = model.index.array, box = new THREE.Box3(), v = new THREE.Vector3();
    for (let i = start; i < start + count; i++) box.expandByPoint(v.fromArray(p, ix[i] * 3));
    return box.getBoundingSphere(new THREE.Sphere());
  }

  // these bays hold shelves, the rest keep their panelling
  open(bays) {
    for (const p of this.parts) {
      if (p.part !== SHELL) p.shown = (p.part === PANELLING) !== bays.includes(p.bay);
    }
  }

  // which version of the room the next pass draws
  show(reflected) {
    for (const p of this.parts) {
      p.fine.visible = p.shown && !reflected;
      p.rough.visible = p.shown && reflected;
    }
    for (const f of this.floor) f.visible = !reflected;
  }
}
