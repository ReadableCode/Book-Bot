/* held.js: the book in the reader's hands. It leaves its place, comes to
   the part of the screen the detail sheet leaves free, and goes back. */

import * as THREE from "../vendor/three.module.min.js";
import { ease } from "./books.js";
import { clothFrom, fetchCover, typesetCover } from "./covers.js";
import { LIGHT } from "./shaders.js";

const { Quaternion, Vector3 } = THREE;
const AWAY = 0.62;             // metres from the eye
const LIFT = 0.95;             // seconds up, and back
const SIDEWAYS = new Quaternion().setFromAxisAngle(new Vector3(0, 1, 0), -Math.PI / 2);     // the cover is modelled facing +x
const mix = (a, b, t) => a + (b - a) * t;

const VS = /* glsl */`
in float part;
out vec3 vPos, vNormal, vLocal;
out vec2 vUv;
flat out float vPart;
uniform vec3 uShape;
uniform float uHand;          // 0 on the shelf, 1 in the reader's hand
void main() {
  vec3 at = position * uShape;
  if (part < .5) at.z += uShape.x * .16 * (1. - position.x * position.x * 4.);
  vec4 w = modelMatrix * vec4(at, 1.);
  vPos = w.xyz; vNormal = mat3(modelMatrix) * normal; vLocal = position; vUv = uv; vPart = part;
  // off to one side a wide lens would shear it, so in hand it is drawn as if
  // straight ahead and then slid across to its place
  vec3 to = (viewMatrix * vec4(modelMatrix[3].xyz, 1.)).xyz;
  vec4 v = viewMatrix * w;
  v.xy -= to.xy * uHand;
  gl_Position = projectionMatrix * v;
  gl_Position.xy += vec2(projectionMatrix[0][0], projectionMatrix[1][1]) * to.xy / -to.z * uHand * gl_Position.w;
}`;

const FS = LIGHT + /* glsl */`
in vec3 vPos, vNormal, vLocal;
in vec2 vUv;
flat in float vPart;
out vec4 o;
uniform sampler2D uArt, uSpines;
uniform vec4 uCell;
uniform vec3 uCloth, uKey;
uniform float uKeyK, uRoom;
void main() {
  vec3 N = normalize(vNormal), V = normalize(uEye - vPos), R = reflect(-V, N), d = uKey - vPos;
  float r = dot(d, d), graze = 1. - max(dot(N, V), 0.);
  vec3 key = vec3(1., .86, .70) * uKeyK / (.35 + r);
  vec3 L = key * max(dot(N, d) / sqrt(r), 0.) * 1.35 + mirror(N, vPos, 5.) * uRoom * 2.4 + .05;
  float glint = max(dot(N, normalize(normalize(d) + V)), 0.);
  vec3 c;
  if (vPart < .5) {
    vec3 m = texture(uSpines, vec2(uCell.x + clamp(vUv.x, .02, .98) * uCell.z, uCell.y + (1. - vUv.y) * uCell.w)).rgb;
    vec3 gilt = GOLD * (mirror(R, vPos, 2.) * uRoom * 2.2 + key * (.3 + 2.4 * pow(glint, 42.)));
    c = mix(mix(uCloth, vec3(.12, .012, .010), m.b) * (.35 + 1.3 * m.g) * L, gilt, m.r);
  } else if (vPart < 1.5) {
    c = pow(texture(uArt, vec2(vUv.x, 1. - vUv.y)).rgb, vec3(2.2)) * L * (1. - .28 * smoothstep(.012, .0, abs(vUv.x - .045)));
    c += key * (.05 * pow(glint, 22.) + .02 * pow(glint, 6.)) + mirror(R, vPos, 2.2) * uRoom * (.03 + .5 * pow(graze, 5.));
  } else if (vPart < 2.5) {
    c = uCloth * L;
  } else {
    float board = max(smoothstep(.44, .47, abs(vLocal.x)), smoothstep(.45, .48, vLocal.z));
    c = mix(vec3(.62, .52, .36) * (.82 + .18 * sin(vLocal.x * 260.) * sin(vLocal.x * 91.)), uCloth, board) * L;
  }
  o = vec4(max(c, 0.), 1.);
}`;

export class Held {
  constructor({ books, material, geometry, spines, calm, headers }) {
    Object.assign(this, { books, spines, calm, headers });
    const value = (v) => ({ value: v });
    this.u = {
      uShape: value(new Vector3(1, 1, 1)), uArt: value(null), uSpines: spines.uniform, uCell: value(new THREE.Vector4()),
      uCloth: value(new Vector3()), uKey: value(new Vector3()), uKeyK: value(1), uRoom: value(1), uHand: value(0),
    };
    this.mesh = new THREE.Mesh(geometry, material(VS, FS, this.u, { side: THREE.DoubleSide }));
    this.mesh.frustumCulled = false;
    this.mesh.renderOrder = 20;
    this.mesh.visible = false;
    this.rec = null;
    this.spot = null;            // where on screen it is making for
  }

  get busy() { return !!this.rec; }

  // up off the shelf; `arrived` is called once it is in hand
  lift(rec, arrived) {
    if (this.rec) return;
    Object.assign(this, { rec, arrived, t: 0, way: 1, art: null });
    this.from = { pos: rec.pos.clone().addScaledVector(rec.lit.out, rec.hover * 0.06), turn: rec.turn.clone() };
    this.u.uShape.value.set(rec.th, rec.h, rec.w);
    this.u.uCloth.value.set(...rec.cloth);
    const cell = this.spines.cells.get(rec.b.id), { x, y } = this.spines.grid.value;
    if (cell === undefined) this.u.uCell.value.set(0, 0, 0, 0);
    else this.u.uCell.value.set((cell % x) / x, Math.floor(cell / x) / y, 1 / x, 1 / y);
    this.paint(typesetCover(rec.b, rec.cloth, rec.seed, 3));
    if (rec.b.cover_url) {
      fetchCover(rec.b.cover_url, this.headers(), (image) => {
        if (this.rec !== rec) return;
        this.u.uCloth.value.set(...clothFrom(image));
        this.paint(image);
      });
    }
    this.books.take(rec);
    this.mesh.visible = true;
  }

  paint(image) {
    this.u.uArt.value?.dispose();
    const t = this.u.uArt.value = new THREE.Texture(image);
    t.flipY = false;
    t.anisotropy = 8;
    t.minFilter = THREE.LinearMipmapLinearFilter;
    t.needsUpdate = true;
  }

  release() { if (this.rec) { this.way = -1; this.arrived = null; } }

  /* `free` is the part of the canvas nothing covers, as {x, y, w, h} in
     canvas fractions from the top left */
  tick(dt, time, camera, free, exposure) {
    if (!this.rec) return 0;
    this.t = Math.min(1, Math.max(0, this.t + this.way * (this.calm() ? 1 : dt / LIFT)));
    if (this.t >= 1 && this.arrived) { const f = this.arrived; this.arrived = null; f(); }
    if (this.t <= 0 && this.way < 0) {
      this.mesh.visible = false;
      this.books.give(this.rec);
      this.rec = null;
      this.spot = null;
      return 0;
    }
    const tall = 2 * Math.tan(camera.fov * Math.PI / 360) * AWAY, wide = tall * camera.aspect;
    const size = Math.min(free.h * tall * 0.80, free.w * wide * 0.76 * 1.5, tall * 0.74);
    const want = { x: (free.x + free.w / 2 - 0.5) * wide, y: (0.5 - free.y - free.h / 2) * tall, size };
    const k = this.spot ? 1 - Math.exp(-dt * 6) : 1;
    this.spot = this.spot ? Object.fromEntries(Object.keys(want).map((n) => [n, mix(this.spot[n], want[n], k)])) : want;

    const e = ease(this.t), sway = this.calm() ? 0 : 1, m = this.mesh, q = camera.quaternion;
    const axis = (x, y, z) => new Vector3(x, y, z).applyQuaternion(q), right = axis(1, 0, 0), up = axis(0, 1, 0), on = axis(0, 0, -1);
    const goal = camera.position.clone().addScaledVector(on, AWAY).addScaledVector(right, this.spot.x)
      .addScaledVector(up, this.spot.y + Math.sin(time * 1.1) * 0.003 * sway);
    // cover to the reader, spine turned a little into view
    const yaw = 0.28 + Math.sin(time * 0.6) * 0.08 * sway, pitch = -0.05 + Math.sin(time * 0.8) * 0.02 * sway;
    const face = q.clone().multiply(new Quaternion().setFromEuler(new THREE.Euler(pitch, yaw, 0, "YXZ"))).multiply(SIDEWAYS);
    const clear = this.from.pos.clone().addScaledVector(this.rec.lit.out, 0.42);     // straight out before it swings round
    m.position.copy(this.from.pos).lerp(clear, e).lerp(clear.lerp(goal, e), e);
    m.quaternion.copy(this.from.turn).slerp(face, ease((this.t - 0.12) / 0.88));
    m.scale.setScalar(mix(1, this.spot.size / this.rec.h, e));
    this.u.uKey.value.copy(camera.position).addScaledVector(up, 0.62).addScaledVector(right, this.spot.x - 0.45).addScaledVector(on, 0.12);
    this.u.uKeyK.value = 1.9 / exposure * e;
    this.u.uRoom.value = 0.8 + e;
    this.u.uHand.value = e;
    return e;
  }
}
