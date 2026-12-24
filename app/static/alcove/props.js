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

// the valley: stars and a moon, snowy mountains, a village with its lamps
// lit, firs, and snow falling. Frost grows in from the corners of the panes
export function sky(windows, material) {
  const p = [], pane = [], index = [];
  for (const w of windows) {
    const at = p.length / 3, c = new Vector3(...w.c).addScaledVector(new Vector3(...w.n), -0.05), r = new Vector3(...w.r);
    for (const [a, b] of [[-1, -1], [1, -1], [1, 1], [-1, 1]]) {
      p.push(c.x + r.x * a * (w.w / 2 + 0.02), c.y + b * (w.h / 2 + 0.02), c.z + r.z * a * (w.w / 2 + 0.02));
      pane.push(a, b);
    }
    index.push(at, at + 1, at + 2, at, at + 2, at + 3);
  }
  return mesh(shape(p, index, { pane: [pane, 2] }), material(`in vec2 pane;
out vec3 vPos;
out vec2 vPane;
void main() { vPos = position; vPane = pane; gl_Position = projectionMatrix * viewMatrix * modelMatrix * vec4(position, 1.); }`, LIGHT + NOISE + `
in vec3 vPos;
in vec2 vPane;
out vec4 o;
uniform vec3 uSkyLow, uSkyHigh;
uniform float uSnow, uSkyK;

float hills(float a) { return noise(vec2(a, 1.)) * .6 + noise(vec2(a * 2.3, 4.)) * .27 + noise(vec2(a * 6.1, 9.)) * .13; }

const float VILLAGE = -.72;

// a row of firs standing at height 'foot': x is how much tree, y how snowy
vec2 firs(float a, float y, float per, float foot, float tall, float seed, float gap) {
  vec2 tree = vec2(0.);
  for (int i = -1; i <= 1; i++) {
    float k = floor(a * per) + float(i), r = hash(vec2(k, seed)), x = a * per - k - .5 - (r - .5) * .7;
    if (abs((k + .5) / per - VILLAGE) < gap) continue;
    float h = tall * (.50 + .80 * hash(vec2(k, seed + 3.))), t = (y - foot + .012 * hash(vec2(k, seed + 5.))) / h;
    float tiers = 7. + floor(r * 3.), up = t * tiers - .35 * abs(x) * 2., tier = fract(up);
    float w = (1. - t) * (.20 + .26 * (1. - tier)) * (.9 + .3 * r);
    float on = max(smoothstep(.03, -.015, abs(x) - w) * step(t, 1.) * step(.07, t), step(abs(x), .025) * step(0., t) * step(t, .1));
    if (on > tree.x) tree = vec2(on, smoothstep(.62, .05, tier) * smoothstep(.07, .16, t) * (.45 + .55 * noise(vec2(x * 14. + k * 7., t * 40.))));
  }
  return tree;
}

void main() {
  vec3 d = normalize(vPos - uEye);
  float a = atan(d.x, -d.z), y = d.y, night = smoothstep(.40, .12, lum(uSkyLow));
  vec3 pale = uSkyLow * 1.25 + uSkyHigh * .5;                          // snow under this sky
  vec3 c = mix(uSkyLow, uSkyHigh, clamp(y * 1.6 + .25, 0., 1.));
  c *= (.84 + .32 * noise(vec2(a * 3. + uTime * .004, y * 9.))) * mix(1., .62, night);
  pale *= mix(1., .80, night);

  vec2 star = vec2(a, y) * 62., cell = floor(star);
  float spark = hash(cell + 3.);
  c += night * step(.90, spark) * smoothstep(.10, .0, length(fract(star) - .3 - .4 * vec2(hash(cell), hash(cell + 9.))))
    * (.7 + .3 * sin(uTime * (1. + spark * 3.) + spark * 90.)) * .8 * smoothstep(.05, .3, y);
  float moon = length(vec2(a - .70, y - .17));
  c += night * vec3(.62, .78, 1.) * (smoothstep(.022, .020, moon) * (1.7 - .8 * noise(vec2(a, y) * 130.)) + .0007 / (moon * moon + .0045));

  float far = -.02 + .19 * hills(a * 4. + 3.), near = -.05 + .13 * hills(a * 6. + 11.);
  float lit = smoothstep(.30, .72, noise(vec2(a * 46. + y * 34., y * 78.)));
  c = mix(c, mix(uSkyLow * .62, pale * .75, lit * smoothstep(.0, .09, y)), smoothstep(far + .004, far - .004, y));
  lit = smoothstep(.35, .70, noise(vec2(a * 60. - y * 48., y * 96. + 4.)));
  c = mix(c, mix(uSkyLow * .40, pale * .55, lit * smoothstep(-.05, .05, y)), smoothstep(near + .003, near - .003, y));
  c = mix(c, uSkyLow * 1.05, .55 * smoothstep(.06, -.05, y) * smoothstep(-.12, -.05, y));     // mist in the valley

  float field = -.065 + .02 * noise(vec2(a * 5., 21.));
  c = mix(c, pale * (.50 + .22 * noise(vec2(a * 22., y * 130.))), smoothstep(field + .003, field - .003, y));

  // the village, off to the left
  vec2 t = firs(a, y, 34., field - .004, .062, 1., .0);
  c = mix(c, mix(uSkyLow * .30, pale * .55, t.y * .8), t.x);
  for (int i = 0; i < 2; i++) {                        // two streets, one below the other
    float s = float(i), per = 27. - 6. * s, street = a * per + s * .4, house = floor(street), r = hash(vec2(house, 5. + s)), x = fract(street) - .5;
    float base = field - .012 - .034 * s + .010 * r, tall = 1. / per;
    float there = step(.22, r) * step(abs((house + .5) / per - VILLAGE), .155), wall = base + tall * (.30 + .28 * r);
    float roof = wall + tall * (.62 - abs(x) * 1.30), wide = .30 + .10 * hash(vec2(house, 8.));
    float stack = step(abs(x - .17), .045) * step(wall, y) * step(y, wall + tall * .60);
    c = mix(c, uSkyLow * .22, there * max(stack, step(abs(x), wide) * step(base, y) * step(y, wall)));
    c = mix(c, pale * (.85 - .25 * step(0., x)), there * step(abs(x), wide + .07) * step(wall, y) * step(y, roof));
    vec2 lamp = vec2((abs(x) - .14) / .055, (y - base - tall * .17) / (tall * .075));
    float glow = exp(-dot(lamp, lamp) * .09) * .38 + exp(-length(vec2(x, (y - base) * per)) * 5.) * .30;
    c += there * vec3(1., .50, .14) * (step(max(abs(lamp.x), abs(lamp.y)), 1.) * 2.8 + glow) * mix(.22, 1., night)
      * (.88 + .12 * sin(uTime * 2. + r * 60.));
    float puff = x - .17 - .10 * sin((y - wall) * per * 5. - uTime * .8 + r * 9.) * (y - wall) * per;      // chimney smoke
    c = mix(c, pale * .8, there * .30 * smoothstep(.10, .0, abs(puff)) * smoothstep(.55, .75, (y - wall) * per) * smoothstep(2.1, .8, (y - wall) * per));
  }

  float bank = -.225 + .035 * noise(vec2(a * 5., 2.));
  c = mix(c, pale * (.42 + .30 * noise(vec2(a * 8., y * 34.)) + .10 * noise(vec2(a * 90., y * 260.))), smoothstep(bank + .004, bank - .004, y));
  t = firs(a, y, 10., -.262, .27, 7., .13);
  c = mix(c, mix(uSkyLow * .10, pale * .62, t.y), t.x);

  for (int i = 0; i < 4; i++) {
    float s = 9. + float(i) * 10.;
    vec2 q = vec2(a * s + sin(uTime * .3 + float(i)) * .4, y * s + uTime * (.95 - .2 * float(i))), k = floor(q);
    vec2 wander = vec2(hash(k), hash(k + 7.)) - .5;
    c += uSnow * smoothstep(i == 0 ? .11 : .09, .0, length(fract(q) - .5 - wander * .7)) * (i == 0 ? .35 : .55) * (uSkyLow + .15 * uSkyHigh);
  }

  vec2 glass = fract((vPane * .5 + .5) * vec2(3., 6.)) - .5;
  float edge = max(abs(vPane.x), abs(vPane.y) * 1.02 - .02), fern = noise(vPos.xy * 95. + vPos.z * 60.) * .6 + noise(vPos.xy * 260.) * .4;
  float frost = smoothstep(.62, 1.05, length(glass * vec2(1., .9)) + .50 * (fern - .5) - glass.y * .16) + smoothstep(.80, 1.02, edge + .16 * (fern - .5));
  c = mix(c, pale * (.55 + .5 * fern), min(frost, 1.) * .55);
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
  for (let i = 0; i <= 6; i++) dome.push(new THREE.Vector2(0.185, 0.004 + i * 0.056));        // straight sides, round top
  for (let i = 1; i <= 24; i++) {
    const a = i / 48 * Math.PI;
    dome.push(new THREE.Vector2(0.185 * Math.cos(a), 0.340 + 0.224 * Math.sin(a)));
  }
  const glass = mesh(new THREE.LatheGeometry(dome, 72), material(WORLD_VS, LIGHT + `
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

/* ---------- the quill ---------- */

const HEART = 0.0024, PAGE = 0.079;          // size of what it draws, and how far across the ledger

// height of the open page x metres right of the fold (kit.py's open_book)
const pageAt = (x) => {
  const t = Math.min(1, Math.max(0, x / 0.148));
  return 0.018 + 0.0237 * Math.sin(Math.min(1, t * 1.25) * Math.PI) ** 0.7 * (1 - t * 0.55);
};
const heartAt = (t) => {
  const a = t * 2 * Math.PI, x = PAGE + 16 * Math.sin(a) ** 3 * HEART;
  return new Vector3(x, pageAt(x), 0.125 - (13 * Math.cos(a) - 5 * Math.cos(2 * a) - 2 * Math.cos(3 * a) - Math.cos(4 * a)) * HEART);
};

// a plume: look.x across, look.y along, look.z says which part it is
function plumeShape() {
  const s = new Patches(18), LONG = 0.30;
  const spine = (v) => new Vector3(0.030 * v * v, v * LONG, -0.050 * v ** 2.4);
  const vane = (v) => 0.046 * Math.sin(Math.PI * (0.06 + 0.86 * v ** 0.85)) ** 0.8 * (1 - 0.25 * v);
  for (const side of [-1, 1]) {
    s.add((u, v) => {
      const across = (u + 1) / 2, w = across * vane(v) * (side < 0 ? 0.8 : 1);
      return spine(0.24 + 0.76 * v).add(new Vector3(side * w, -0.45 * w * (1 - v), 0.35 * w * across + 0.004 * Math.sin(v * 21) * across));
    }, (u, v) => [(u + 1) / 2, v, 0]);
  }
  s.add((u, v) => spine(0.03 + 0.93 * v).add(new Vector3(Math.cos(u * Math.PI), 0, Math.sin(u * Math.PI)).multiplyScalar(0.0021 * (1 - 0.75 * v))),
    () => [0, 0, 1]);
  s.add((u, v) => spine(0.05 * v).add(new Vector3(Math.cos(u * Math.PI), 0, Math.sin(u * Math.PI)).multiplyScalar(0.0002 + 0.0026 * v)),
    () => [0, 0, 2]);
  return shape(s.position, s.index, { normal: [s.normal, 3], look: [s.look, 3] });
}

/* a quill in an inkpot by the wishlist. It stirs under the pointer, and
   write() has it draw a small heart on the open page, which then fades */
export function quill(table, material) {
  const group = new THREE.Group(), vec = (a) => new Vector3(...a);
  group.applyMatrix4(new THREE.Matrix4().makeBasis(vec(table.r), new Vector3(0, 1, 0), vec(table.n)).setPosition(vec(table.o)));
  const well = new Vector3(0.262, 0, 0.262), flame = new Vector3(0, 0.62, -0.27).applyMatrix4(group.matrix);
  const NEAR = LIGHT + `
uniform vec3 uFlame;
vec3 candleAt(vec3 p, vec3 N, float wrap) {
  vec3 d = uFlame - p;
  float r = dot(d, d);
  return vec3(1., .66, .36) * uCandle * .27 * max((dot(N, d) / sqrt(r) + wrap) / (1. + wrap), 0.) / (.12 + r)
    + (vec3(1., .93, .82) * min(lum(uDay), 1.) * .30 + uDay * .06) * uReveal * (.55 + .45 * N.y);
}`, near = { uFlame: { value: flame } };

  const pen = mesh(plumeShape(), material(WORLD_VS, NEAR + NOISE + `
in vec3 vPos, vNormal, vLook;
out vec4 o;
void main() {
  vec3 N = normalize(vNormal), V = normalize(uEye - vPos);
  if (dot(N, V) < 0.) N = -N;
  if (vLook.z > .5) {
    vec3 metal = GOLD * (mirror(reflect(-V, N), vPos, 2.) * 1.6 + .04);
    o = vec4(vLook.z > 1.5 ? metal : vec3(.80, .70, .52) * (candleAt(vPos, N, .6) + mirror(N, vPos, 5.)), 1.);
    return;
  }
  float x = vLook.x, barb = vLook.y * 34. - x * 3.2, tuft = floor(barb), r = hash(vec2(tuft, 3.));
  float down = smoothstep(.16, .0, vLook.y);                       // loose and fluffy near the quill
  if (x > .80 + .20 * r - down * .25 * abs(sin(barb * 9.))) discard;
  if (fract(barb) < .10 * step(.62, r) * smoothstep(.35, .9, x)) discard;    // where barbs have parted
  vec3 c = mix(vec3(.95, .86, .80), vec3(.88, .28, .38), smoothstep(.15, 1.05, vLook.y + x * .25) * .85);
  c *= .84 + .16 * sin(barb * 25.) * smoothstep(.02, .2, x);
  o = vec4(c * (candleAt(vPos, N, .9) + mirror(N, vPos, 5.) * 1.2 + roseLight(vPos, N)), 1.);
}`, near, BOTH), 6);
  pen.rotation.order = "YXZ";

  const turned = (profile, look) => mesh(new THREE.LatheGeometry(profile.map((p) => new THREE.Vector2(...p)), 32), material(WORLD_VS, NEAR + `
in vec3 vPos, vNormal, vLook;
out vec4 o;
void main() {
  vec3 N = normalize(vNormal), V = normalize(uEye - vPos), R;
  if (dot(N, V) < 0.) N = -N;
  R = reflect(-V, N);
  ${look}
}`, near, BOTH), 6);
  const pot = turned([[0, 0.001], [0.026, 0.001], [0.033, 0.008], [0.034, 0.018], [0.027, 0.030], [0.015, 0.036]], `
  float graze = pow(1. - max(dot(N, V), 0.), 3.);
  o = vec4(vec3(.05, .006, .014) * candleAt(vPos, N, .4) + mirror(R, vPos, 1.) * (.10 + .9 * graze) * 1.5, 1.);`);
  const collar = turned([[0.015, 0.035], [0.018, 0.036], [0.018, 0.042], [0.0145, 0.044], [0.012, 0.043], [0.011, 0.034]], `
  o = vec4(GOLD * (mirror(R, vPos, 2.) * 1.5 + candleAt(vPos, N, .3) * .3 + .02), 1.);`);
  pot.position.copy(well);
  collar.position.copy(well);

  const shade = mesh(new THREE.PlaneGeometry(0.17, 0.17).rotateX(-Math.PI / 2), material(`out vec2 vAt;
void main() { vAt = position.xz / .085; gl_Position = projectionMatrix * viewMatrix * modelMatrix * vec4(position, 1.); }`, `precision highp float;
in vec2 vAt;
out vec4 o;
void main() { o = vec4(0., 0., 0., .72 * pow(max(1. - length(vAt), 0.), 1.3)); }`, {}, { transparent: true, depthWrite: false }), 5);
  shade.position.copy(well).add(new Vector3(0.012, 0.0015, 0.014));

  const ink = { uDrawn: { value: 0 }, uInk: { value: 0 } }, p = [], look = [], index = [], STEPS = 96;
  for (let i = 0; i <= STEPS; i++) {
    const a = heartAt(i / STEPS), along = heartAt((i + 0.5) / STEPS).sub(heartAt((i - 0.5) / STEPS)).normalize();
    for (const side of [-1, 1]) {
      p.push(a.x - along.z * side * 0.0013, a.y + 0.0012, a.z + along.x * side * 0.0013);
      look.push(i / STEPS, 0, 0);
    }
    if (i) index.push(2 * i - 2, 2 * i - 1, 2 * i + 1, 2 * i - 2, 2 * i + 1, 2 * i);
  }
  const mark = mesh(shape(p, index, { normal: [p.map((_, i) => (i % 3 === 1 ? 1 : 0)), 3], look: [look, 3] }), material(WORLD_VS, NEAR + `
in vec3 vPos, vNormal, vLook;
out vec4 o;
uniform float uDrawn, uInk;
void main() {
  if (vLook.x > uDrawn) discard;
  o = vec4(vec3(.42, .010, .035) * (candleAt(vPos, vec3(0., 1., 0.), .5) + .05), uInk);
}`, { ...near, ...ink }, { ...BOTH, transparent: true, depthWrite: false }), 7);
  mark.visible = false;
  group.add(pen, pot, collar, shade, mark);

  const rest = well.clone().add(new Vector3(0.002, 0.014, 0)), top = new Vector3(), smooth = (a, b, v) => {
    const t = Math.min(1, Math.max(0, (v - a) / (b - a)));
    return t * t * (3 - 2 * t);
  };
  const GO = 0.35, DRAW = 1.35, BACK = 0.45, FADE = 3;
  let t = Infinity, stir = 0;
  return {
    group,
    ledger: "wishlist",
    hot: false,
    write() { if (t > GO + DRAW + BACK) t = 0; },
    distance(ray) {
      pen.updateWorldMatrix(true, false);
      const a = pen.localToWorld(new Vector3(0, 0.01, 0)), b = pen.localToWorld(new Vector3(0.02, 0.29, -0.03)), at = new Vector3();
      return ray.distanceSqToSegment(a, b, at) < 0.03 ** 2 ? at.distanceTo(ray.origin) - 0.03 : Infinity;
    },
    tick(dt, time, calm) {
      stir += ((this.hot ? 1 : 0) - stir) * (1 - Math.exp(-dt * 7));
      t += dt;
      const away = smooth(0, GO, t) * (1 - smooth(GO + DRAW, GO + DRAW + BACK, t)), drawn = Math.min(1, Math.max(0, (t - GO) / DRAW));
      const sway = calm ? 0 : 1, hop = Math.max(0, Math.sin(time * 9)) * stir * 0.010 * sway;
      pen.position.copy(rest).lerp(top.copy(heartAt(drawn)), away);
      pen.position.y += Math.sin(Math.PI * away) * 0.055 + hop * (1 - away);
      const busy = away * (drawn > 0 && drawn < 1 ? 1 : 0);
      pen.rotation.set(mix(-0.12, 0.42, away) + Math.sin(time * 31) * 0.05 * busy, mix(-0.5, 0.15, away) + Math.sin(time * 0.7) * 0.05 * sway,
        mix(-0.30, -0.62, away) + (Math.sin(time * 0.9) * 0.018 + Math.sin(time * 9) * 0.05 * stir + Math.sin(time * 23) * 0.05 * busy) * sway);
      mark.visible = t > GO && t < GO + DRAW + BACK + FADE;
      ink.uDrawn.value = drawn;
      ink.uInk.value = 0.92 * (1 - smooth(GO + DRAW + BACK + FADE * 0.4, GO + DRAW + BACK + FADE, t));
    },
  };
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
