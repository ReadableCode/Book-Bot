/* props.js: everything in the room that moves or glows, and the brass
   plaques. The rest of the room was modelled and lit ahead of time. */

import * as THREE from "../vendor/three.module.min.js";
import { PLAQUE_FONT } from "./covers.js";
import { LIGHT, SHAFT } from "./shaders.js";

const { Vector3 } = THREE;
const mix = (a, b, t) => a + (b - a) * t;
const GLOW = {               // light added to the picture, never covering it
  transparent: true, depthWrite: false, blending: THREE.CustomBlending, blendSrc: THREE.OneFactor, blendDst: THREE.OneFactor,
};
const BOTH = { side: THREE.DoubleSide };

const NOISE = /* glsl */`
float hash(vec2 p) { return fract(sin(dot(p, vec2(41.3, 289.1))) * 43758.5); }
float noise(vec2 p) {
  vec2 i = floor(p), f = fract(p);
  f = f * f * (3. - 2. * f);
  return mix(mix(hash(i), hash(i + vec2(1, 0)), f.x), mix(hash(i + vec2(0, 1)), hash(i + vec2(1, 1)), f.x), f.y);
}`;

const WORLD_VS = /* glsl */`
out vec3 vPos, vNormal, vLook;
in vec3 look;
void main() {
  vec4 w = modelMatrix * vec4(position, 1.);
  vPos = w.xyz; vNormal = mat3(modelMatrix) * normal; vLook = look;
  gl_Position = projectionMatrix * viewMatrix * w;
}`;

function shape(position, index, extra = {}) {
  const g = new THREE.BufferGeometry();
  g.setAttribute("position", new THREE.Float32BufferAttribute(position, 3));
  for (const [k, [data, n]] of Object.entries(extra)) g.setAttribute(k, new THREE.Float32BufferAttribute(data, n));
  g.setIndex(index);
  return g;
}

function mesh(geometry, material, order) {
  const m = new THREE.Mesh(geometry, material);
  m.frustumCulled = false;
  m.renderOrder = order;
  return m;
}

/* ---------- outside ---------- */

// mountains, firs and falling snow, painted on the glass from outside
export function sky(windows, material) {
  const p = [], index = [];
  for (const w of windows) {
    const at = p.length / 3, c = new Vector3(...w.c).addScaledVector(new Vector3(...w.n), -0.05), r = new Vector3(...w.r);
    for (const [a, b] of [[-1, -1], [1, -1], [1, 1], [-1, 1]]) {
      p.push(c.x + r.x * a * (w.w / 2 + 0.02), c.y + b * (w.h / 2 + 0.02), c.z + r.z * a * (w.w / 2 + 0.02));
    }
    index.push(at, at + 1, at + 2, at, at + 2, at + 3);
  }
  return mesh(shape(p, index), material(`out vec3 vPos;
void main() { vPos = position; gl_Position = projectionMatrix * viewMatrix * modelMatrix * vec4(position, 1.); }`, LIGHT + NOISE + `
in vec3 vPos;
out vec4 o;
uniform vec3 uSkyLow, uSkyHigh;
uniform float uSnow, uSkyK;
void main() {
  vec3 d = normalize(vPos - uEye);
  float a = atan(d.x, -d.z);
  vec3 c = mix(uSkyLow, uSkyHigh, clamp(d.y * 1.6 + .25, 0., 1.));
  c *= .86 + .28 * noise(vec2(a * 3., d.y * 7.) + uTime * .01);
  float ridge = -.02 + .10 * noise(vec2(a * 5., 1.)) + .05 * noise(vec2(a * 17., 3.));
  c = mix(c, uSkyLow * .45, smoothstep(ridge + .02, ridge - .02, d.y));
  float firs = -.10 + .12 * noise(vec2(a * 34., 7.)) + .05 * noise(vec2(a * 120., 9.));
  c = mix(c, uSkyLow * .16, smoothstep(firs + .01, firs - .01, d.y));
  for (int i = 0; i < 3; i++) {
    float s = 14. + float(i) * 11.;
    vec2 q = vec2(a * s + sin(uTime * .3 + float(i)) * .4, d.y * s + uTime * (.9 - .2 * float(i))), k = floor(q);
    vec2 wander = vec2(hash(k), hash(k + 7.)) - .5;
    c += uSnow * smoothstep(.09, .0, length(fract(q) - .5 - wander * .7)) * .55 * (uSkyLow + .15 * uSkyHigh);
  }
  o = vec4(c * uSkyK * (.25 + .75 * uReveal), 1.);
}`, {}, BOTH), 1);
}

/* ---------- fire ---------- */

function facing(count, fields, square) {
  const g = new THREE.InstancedBufferGeometry();
  g.setAttribute("position", new THREE.Float32BufferAttribute(square, 3));
  g.setIndex([0, 1, 2, 0, 2, 3]);
  for (const [k, data] of Object.entries(fields)) g.setAttribute(k, new THREE.InstancedBufferAttribute(new Float32Array(data), 4));
  g.instanceCount = count;
  return g;
}

export function candles(flames, material) {
  const g = facing(flames.length, { aFlame: flames.flat() }, [-1, -1, 0, 1, -1, 0, 1, 1, 0, -1, 1, 0]);
  return mesh(g, material(`in vec4 aFlame;
out vec2 vAt;
out float vSeed;
uniform vec3 uEye;
void main() {
  vAt = position.xy;
  vSeed = fract(aFlame.x * 3.7 + aFlame.z * 5.1 + aFlame.y);
  vec3 c = aFlame.xyz + vec3(0., .028, 0.), d = uEye - c;
  vec3 r = normalize(vec3(d.z, 0., -d.x));
  vec3 p = c + r * position.x * .23 + vec3(0., position.y * .23, 0.) + normalize(d) * .02;
  gl_Position = projectionMatrix * viewMatrix * modelMatrix * vec4(p, 1.);
}`, `precision highp float;
in vec2 vAt;
in float vSeed;
out vec4 o;
uniform float uTime, uCandle;
void main() {
  vec2 p = vAt * .23;
  float t = uTime * (1. + vSeed * .3) + vSeed * 40., y = (p.y + .024) / .082;
  p.x -= (sin(t * 3.1) + .6 * sin(t * 7.7)) * .0032 * y * y;
  float w = .0131 * sqrt(clamp(y * 3.2, 0., 1.)) * pow(clamp(1. - y, 0., 1.), .62) * (1. + .08 * sin(t * 11.));
  float f = smoothstep(w, w * .35, abs(p.x)) * step(0., y) * step(y, 1.);
  vec3 heart = mix(vec3(1., .42, .08), vec3(1., .80, .45), smoothstep(w, 0., abs(p.x)));
  vec3 c = mix(vec3(.35, .45, 1.) * .7, heart, smoothstep(.02, .28, y)) * f * 9.;
  float r = length(vAt);
  c += vec3(1., .46, .14) * (.010 / (r * r + .028) - .0100) * step(r, 1.) * (1. + .10 * sin(t * 9.));
  o = vec4(max(c, 0.) * min(uCandle * 1.4, 1.3), 0.);
}`, {}, GLOW), 10);
}

export function hearth(at, material) {
  const g = facing(3, { aTongue: [-0.16, 0.1, 0.4, 0.5, 0, 0, 1, 0, 0.18, -0.1, 0.7, 0.8] }, [-1, 0, 0, 1, 0, 0, 1, 1, 0, -1, 1, 0]);
  return mesh(g, material(`in vec4 aTongue;
out vec2 vAt;
out float vSeed;
uniform vec3 uEye, uHearth;
void main() {
  vAt = position.xy;
  vSeed = aTongue.w;
  vec3 d = normalize(vec3(uEye.x - uHearth.x, 0., uEye.z - uHearth.z)), r = vec3(d.z, 0., -d.x);
  vec3 p = vec3(uHearth.x, .10, uHearth.z) + r * (aTongue.x + position.x * .62) * .62;
  p += vec3(0., position.y * .65 * (.75 + .25 * aTongue.z), 0.) + d * (.12 + aTongue.y);
  gl_Position = projectionMatrix * viewMatrix * modelMatrix * vec4(p, 1.);
}`, LIGHT + NOISE + `
in vec2 vAt;
in float vSeed;
out vec4 o;
float layers(vec2 p) { return noise(p) * .5 + noise(p * 2.1 + 3.) * .3 + noise(p * 4.3 + 9.) * .2; }
void main() {
  vec2 p = vAt;
  float t = uTime * 1.5 + vSeed * 9.;
  float n = layers(vec2(p.x * 2.6 + vSeed * 7., p.y * 2.2 - t)), sway = layers(vec2(p.x * 1.3, p.y * 1.1 - t * .6) + 5.) - .5;
  float body = 1. - abs(p.x + sway * .55 * p.y) * (1.25 + p.y * 1.1);
  float f = smoothstep(.12, .75, body * (1.25 - p.y * 1.15) * (.45 + n)) * smoothstep(0., .05, p.y);
  vec3 c = mix(vec3(.9, .12, .01), vec3(1., .42, .07), f) * f * 3.2 + vec3(1., .75, .35) * pow(f, 3.) * 4.;
  o = vec4(c * uFire, 0.);
}`, { uHearth: { value: new Vector3(...at) } }, GLOW), 9);
}

// dust in the air, seen only where light finds it
export function dust(count, material) {
  const g = new THREE.BufferGeometry();
  g.setAttribute("position", new THREE.BufferAttribute(new Float32Array(count * 3).map(() => Math.random()), 3));
  const points = new THREE.Points(g, material(LIGHT + SHAFT + `
uniform float uPixels;
out float vBright;
void main() {
  vec3 box = vec3(7., 5., 7.), p = position * box;
  p += vec3(sin(uTime * .11 + position.y * 40.) * .3 + uTime * .02,
    -uTime * .018 * (.5 + position.x) + sin(uTime * .17 + position.x * 50.) * .1, cos(uTime * .09 + position.z * 30.) * .3);
  p = mod(p - uEye + box * .5, box) - box * .5 + uEye;
  float d = distance(p, uEye);
  vBright = shaft(p) * uReveal * min(lum(uDay), 1.2) * 1.2 + .030 * uCandle;
  vBright *= smoothstep(3.5, 2., d) * smoothstep(.25, .6, d) * (.6 + .4 * sin(uTime * 1.7 + position.x * 90.));
  gl_Position = projectionMatrix * viewMatrix * vec4(p, 1.);
  gl_PointSize = clamp(uPixels * (.0022 + .0026 * fract(position.x * 77.)) / gl_Position.w, 1., uPixels * .012);
}`, `precision highp float;
in float vBright;
out vec4 o;
void main() {
  o = vec4(vec3(1., .90, .74) * vBright * smoothstep(1., .1, length(gl_PointCoord - .5) * 2.) * 1.6, 0.);
}`, {}, GLOW));
  points.frustumCulled = false;
  points.renderOrder = 11;
  return points;
}

/* ---------- the rose under glass ---------- */

// curved patches: petals, stem, leaves
class Patches {
  constructor(steps) { Object.assign(this, { steps, position: [], normal: [], look: [], index: [] }); }

  add(at, look) {
    const S = this.steps, first = this.position.length / 3;
    for (let j = 0; j <= S; j++) {
      for (let i = 0; i <= S; i++) {
        const u = i / S * 2 - 1, v = j / S, p = at(u, v);
        const n = at(u + 0.01, v).sub(p).cross(at(u, v + 0.01).sub(p)).normalize();
        this.position.push(p.x, p.y, p.z);
        this.normal.push(n.x, n.y, n.z);
        this.look.push(...look(u, v));
      }
    }
    for (let j = 0; j < S; j++) {
      for (let i = 0; i < S; i++) {
        const k = first + j * (S + 1) + i;
        this.index.push(k, k + 1, k + S + 2, k, k + S + 2, k + S + 1);
      }
    }
  }
}

function roseShape() {
  const s = new Patches(8), PETALS = 30;
  const swing = (a, r, x, y) => new Vector3(Math.cos(a) * r - Math.sin(a) * x, y, Math.sin(a) * r + Math.cos(a) * x);
  for (let i = 0; i < PETALS; i++) {           // tight in the middle, thrown open at the edge
    const o = i / (PETALS - 1), a = i * 2.39996 + 0.2, tilt = mix(0.02, 1.42, o ** 1.35), long = mix(0.050, 0.082, o);
    const wide = mix(0.020, 0.054, o ** 0.8), cup = mix(26, 8, o);
    s.add((u, v) => {
      let r = 0.003 + 0.013 * o, y = 0;
      for (let k = 0; k < 10; k++) {
        const q = (k + 0.5) / 10 * v, t = tilt * q ** 0.75 * (1.15 - 0.4 * q) + o * 1.5 * q ** 6;
        r += Math.sin(t) * long * v / 10;
        y += Math.cos(t) * long * v / 10;
      }
      const x = u * wide * Math.sin(Math.PI * (0.12 + 0.72 * v)) ** 0.75 * (1 + 0.05 * Math.sin(u * 9 + i));
      r -= x * x * cup * (1 - 0.35 * v);
      y += 0.004 * Math.sin(u * 5 + i * 2) * v * o - Math.abs(u) ** 3 * 0.008 * v;
      return swing(a, r, x, y + 0.34 - 0.012 * o);
    }, (u, v) => [mix(0.34, 0.95, v), o, 0]);
  }
  const stem = (t) => new Vector3(Math.sin(t * 2.2) * 0.012, 0.02 + t * 0.325, Math.sin(t * 3.1) * 0.006);
  s.add((u, v) => stem(v).add(new Vector3(Math.cos(u * Math.PI) * 0.0038, 0, Math.sin(u * Math.PI) * 0.0038)), () => [0.5, 0, 1]);
  for (const [t, a, l] of [[0.35, 0.4, 0.075], [0.55, 2.7, 0.065], [0.72, 4.6, 0.05]]) {
    s.add((u, v) => {
      const w = l * 0.32 * Math.sin(Math.PI * Math.min(1, 0.04 + v)) * (1 + 0.12 * Math.sin(v * 40)), r = v * l;
      return stem(t).add(swing(a, r, u * w, 0.6 * r - r * r * 7 + Math.abs(u) * w * 0.45));
    }, (u) => [0.6 + 0.4 * Math.abs(u), 0, 1]);
  }
  for (let i = 0; i < 5; i++) {
    s.add((u, v) => swing(i * 2 * Math.PI / 5, v * 0.040, u * 0.0112 * (1 - v), 0.342 - 0.022 * v * v), () => [0.6, 0, 1]);
  }
  for (const [x, z, a] of [[0.10, 0.05, 0.3], [-0.08, 0.09, 2.2], [-0.02, -0.12, 4]]) {     // three fallen petals
    s.add((u, v) => swing(a, (v - 0.5) * 0.06, u * 0.022 * Math.sin(Math.PI * (0.1 + 0.85 * v)),
      0.012 + 0.012 * (u * u + (2 * v - 1) ** 2)).add(new Vector3(x, 0, z)), (u, v) => [0.6 + 0.3 * v, 0.8, 0]);
  }
  return shape(s.position, s.index, { normal: [s.normal, 3], look: [s.look, 3] });
}

export function rose(at, material) {
  const group = new THREE.Group();
  group.position.set(...at);
  const flower = mesh(roseShape(), material(WORLD_VS, LIGHT + `
in vec3 vPos, vNormal, vLook;
out vec4 o;
void main() {
  vec3 N = normalize(vNormal), V = normalize(uEye - vPos);
  if (dot(N, V) < 0.) N = -N;
  float f = dot(N, V), leaf = step(.5, vLook.z);
  vec3 a = mix(mix(vec3(.10, .001, .006), vec3(.52, .008, .022), vLook.x * vLook.x), vec3(.035, .085, .028), leaf);
  float deep = mix(.10 + .90 * pow(vLook.x * 1.02, 2.6), 1., leaf);
  vec3 key = normalize(vec3(.45, .75, .55)), side = normalize(vec3(-.8, .35, .3));
  vec3 L = vec3(1., .74, .48) * pow(max(dot(N, key), 0.), 1.3) + vec3(.9, .45, .25) * .55 * max(dot(N, side), 0.) + .05;
  L = L * (.20 * uCandle + .22 * min(lum(uDay), 1.)) + mirror(N, vPos, 5.) * 1.3;
  vec3 c = a * L * deep * 1.15 + a * a * vec3(1., .4, .4) * pow(1. - f, 3.) * .10;
  c += vec3(1., .45, .40) * pow(max(dot(reflect(-V, N), key), 0.), 14.) * .012 * deep;
  o = vec4(c, 1.);
}`, {}, BOTH), 6);

  const dome = [];
  for (let i = 0; i <= 22; i++) {
    const t = i / 22;
    dome.push(new THREE.Vector2(t < 0.6 ? 0.185 : 0.185 * Math.sqrt(Math.max(0, 1 - ((t - 0.6) / 0.4) ** 2)), 0.004 + t * 0.56));
  }
  const glass = mesh(new THREE.LatheGeometry(dome, 48), material(WORLD_VS, LIGHT + `
in vec3 vPos, vNormal, vLook;
out vec4 o;
void main() {
  vec3 N = normalize(vNormal), V = normalize(uEye - vPos);
  if (dot(N, V) < 0.) N = -N;
  float graze = 1. - max(dot(N, V), 0.);
  vec3 R = reflect(-V, N), e = mirror(R, vPos, .6) * 2.2 + mirror(R, vPos, 3.) * .6;
  vec3 c = e * (.030 + .70 * pow(graze, 3.5)) + vec3(.75, .72, .70) * pow(graze, 6.) * .05;
  o = vec4(c + vec3(1., .2, .3) * pow(graze, 3.) * .012, 0.);
}`, {}, { ...GLOW, ...BOTH }), 12);

  const brass = material(WORLD_VS, LIGHT + `
in vec3 vPos, vNormal, vLook;
out vec4 o;
void main() {
  vec3 N = normalize(vNormal), V = normalize(uEye - vPos);
  if (dot(N, V) < 0.) N = -N;
  o = vec4(GOLD * (mirror(reflect(-V, N), vPos, 2.) * 1.5 + .03), 1.);
}`, {}, BOTH);
  const turned = (profile, n) => mesh(new THREE.LatheGeometry(profile.map((p) => new THREE.Vector2(...p)), n), brass, 6);
  const knob = turned([[0.022, 0.562], [0.010, 0.568], [0.017, 0.58], [0.014, 0.592], [0, 0.60]], 20);
  const foot = turned([[0.178, 0], [0.205, 0], [0.208, 0.010], [0.196, 0.020], [0.187, 0.024]], 48);

  const sparks = new THREE.BufferGeometry();
  sparks.setAttribute("position", new THREE.BufferAttribute(new Float32Array(270).map(() => Math.random()), 3));
  const magic = new THREE.Points(sparks, material(`uniform float uTime, uPixels;
out float vBright;
void main() {
  float t = fract(position.x + uTime * (.035 + .03 * position.z)), a = position.y * 6.283 + uTime * .5 + t * 5.;
  float r = (.03 + .11 * position.z) * (1. - .5 * t);
  vBright = sin(t * 3.1416) * (.5 + .5 * sin(uTime * 4. + position.x * 80.));
  gl_Position = projectionMatrix * viewMatrix * modelMatrix * vec4(cos(a) * r, .03 + t * .47, sin(a) * r, 1.);
  gl_PointSize = clamp(uPixels * .0062 / gl_Position.w, 1.5, 40.);
}`, `precision highp float;
in float vBright;
out vec4 o;
void main() {
  float r = length(gl_PointCoord - .5) * 2.;
  o = vec4((vec3(1., .35, .40) * smoothstep(1., 0., r) + vec3(1., .85, .8) * smoothstep(.3, 0., r)) * vBright * 2.2, 0.);
}`, {}, GLOW));
  magic.frustumCulled = false;
  magic.renderOrder = 13;
  group.add(flower, foot, knob, glass, magic);
  return { group, turn: (a) => { flower.rotation.y = a; } };
}

/* ---------- plaques ---------- */

const PX = 72, TALL = 0.05;        // one plaque: pixels and metres high

/* engraved brass on the shelf edges. Each entry is {text, at, right, up,
   most}: where its middle goes, its directions, and the widest it may be */
export class Plaques {
  constructor(material) {
    this.map = { value: null };
    this.mesh = mesh(new THREE.BufferGeometry(), material(`out vec2 vUv;
out vec3 vPos;
void main() { vUv = uv; vPos = position; gl_Position = projectionMatrix * viewMatrix * modelMatrix * vec4(position, 1.); }`,
    LIGHT + `
in vec2 vUv;
in vec3 vPos;
out vec4 o;
uniform sampler2D uMap;
void main() {
  vec3 c = pow(texture(uMap, vUv, -.5).rgb, vec3(2.2)), V = normalize(vPos - uEye);
  vec3 shine = mirror(vec3(V.x, .2 - V.y, -V.z), vPos, 3.);
  o = vec4(c * (.05 * uCandle + .12 * min(lum(uDay), 1.) * uReveal + min(shine * 1.3, vec3(1.2))), 1.);
}`, { uMap: this.map }, BOTH), 4);
  }

  engrave(list) {
    this.map.value?.dispose();
    this.mesh.geometry.dispose();
    this.mesh.visible = list.length > 0;
    if (!list.length) return;
    const c = document.createElement("canvas"), x = c.getContext("2d"), WIDE = 512;
    c.width = WIDE;
    c.height = PX * list.length;
    x.textAlign = "center";
    x.textBaseline = "middle";
    const p = [], uv = [], index = [];
    list.forEach(({ text, at, right, up, most }, i) => {
      const y = i * PX, limit = Math.min(WIDE, most / TALL * PX);
      let px = 42;
      do { x.font = PLAQUE_FONT(px); px -= 1; } while (px > 16 && x.measureText(text).width > limit - 34);
      const w = Math.round(Math.min(limit, Math.max(130, x.measureText(text).width + 40)));
      const g = x.createLinearGradient(0, y, 0, y + PX);
      [[0, "#b98f45"], [0.45, "#e9c878"], [1, "#8a642a"]].forEach(([t, v]) => g.addColorStop(t, v));
      x.fillStyle = g;
      x.fillRect(0, y, w, PX);
      x.strokeStyle = "rgba(50,30,8,.85)";
      x.lineWidth = 2;
      x.strokeRect(6, y + 6, w - 12, PX - 12);
      x.fillStyle = "#2a1705";
      x.fillText(text, w / 2, y + PX * 0.48, w - 22);
      const half = right.clone().multiplyScalar(w / PX * TALL / 2), rise = up.clone().multiplyScalar(TALL / 2), v = p.length / 3;
      for (const [a, b] of [[-1, -1], [1, -1], [1, 1], [-1, 1]]) {
        p.push(at.x + half.x * a + rise.x * b, at.y + half.y * a + rise.y * b, at.z + half.z * a + rise.z * b);
        uv.push((a + 1) / 2 * w / WIDE, (i + (1 - b) / 2) / list.length);
      }
      index.push(v, v + 1, v + 2, v, v + 2, v + 3);
    });
    this.mesh.geometry = shape(p, index, { uv: [uv, 2] });
    const t = this.map.value = new THREE.CanvasTexture(c);
    t.flipY = false;
    t.anisotropy = 8;
  }
}
