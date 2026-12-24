/* stage.js: draws a frame. The room goes to a high-range picture, sunbeams
   and haze are worked out small and laid over it, bright things bloom, and
   the AgX curve brings it to the screen. Resolution follows the frame rate,
   so a slow phone gets a softer picture, never a slower one. */

import * as THREE from "../vendor/three.module.min.js";
import * as S from "./shaders.js";

const { Vector2, Vector3, Vector4 } = THREE;
const mix = (a, b, t) => a + (b - a) * t;

/* the light at three times of day; anything between is a blend.
   day, moon, candle and fire scale the traced light; mirrorDay and
   mirrorNight the reflections; shaft and haze the air; glass is what
   standing at a window does to the exposure */
const HOURS = [
  {
    day: [1.7, 1.56, 1.35], moon: [0.62, 0.62, 0.64], candle: 0.55, fire: 1.0, mirrorDay: 3.0, mirrorNight: 0.8,
    shaft: [0.030, 0.027, 0.022], haze: [0.0012, 0.0012, 0.0012], exposure: 3.3, glass: 0.40,
    skyLow: [0.80, 0.86, 0.95], skyHigh: [0.60, 0.74, 1.0], snow: 0.3, skyK: 1.9,
    shadowTint: [0.96, 1.0, 1.06], lightTint: [1.03, 1.0, 0.95],
  },
  {
    day: [0.95, 0.46, 0.18], moon: [0.05, 0.055, 0.09], candle: 0.95, fire: 1.5, mirrorDay: 1.83, mirrorNight: 1.0,
    shaft: [0.040, 0.018, 0.006], haze: [0.0016, 0.0012, 0.0010], exposure: 2.9, glass: 0.58,
    skyLow: [1.3, 0.50, 0.20], skyHigh: [0.30, 0.26, 0.42], snow: 0.1, skyK: 1.2,
    shadowTint: [0.96, 0.98, 1.06], lightTint: [1.05, 1.0, 0.93],
  },
  {
    day: [0.030, 0.052, 0.105], moon: [0.05, 0.085, 0.17], candle: 1.15, fire: 1.9, mirrorDay: 0.083, mirrorNight: 1.3,
    shaft: [0.0032, 0.0056, 0.0116], haze: [0.0010, 0.0009, 0.0011], exposure: 2.9, glass: 0.88,
    skyLow: [0.10, 0.17, 0.34], skyHigh: [0.020, 0.040, 0.105], snow: 1, skyK: 0.8,
    shadowTint: [0.94, 0.99, 1.10], lightTint: [1.05, 1.0, 0.92],
  },
];

export class Stage {
  constructor(canvas, small) {
    this.canvas = canvas;
    this.small = small;
    const r = this.renderer = new THREE.WebGLRenderer({ canvas, antialias: false, stencil: false, powerPreference: "high-performance" });
    r.outputColorSpace = THREE.LinearSRGBColorSpace;      // the last pass does its own colour
    r.setClearColor(0x000000, 1);
    r.info.autoReset = false;
    this.camera = new THREE.PerspectiveCamera(56, 1, 0.05, 40);
    this.scene = new THREE.Scene();
    this.world = new THREE.Group();        // everything the floor reflects
    this.scene.add(this.world);
    this.hour = 2;
    this.dim = 0;
    this.scale = 1;
    this.times = [];
    const v = (...a) => ({ value: new Vector3(...a) }), n = (x) => ({ value: x });
    this.u = {
      uEye: v(), uDay: v(), uMoon: v(), uDayMax: v(1, 1, 1), uNightMax: v(1, 1, 1), uBoxMin: v(-3.6, 0, -3.6), uBoxMax: v(3.6, 5.4, 3.6),
      uMirrorAt: v(0, 1.75, 0.2), uRose: n(new Vector4()), uLamp: n(new Vector4()), uTime: n(0), uCandle: n(1), uFire: n(1),
      uReveal: n(1), uLightDay: n(null), uLightNight: n(null), uMirror: n(null), uFloor: n(null), uFloorOn: n(0), uSize: n(new Vector2(1, 1)),
      uSun: v(0, 1, 0), uWinAt: n([]), uWinRight: n([]), uWinOut: n([]), uWinSize: n([]), uSkyLow: v(), uSkyHigh: v(), uSnow: n(1),
      uSkyK: n(1), uPixels: n(1),
    };
    this.material = (vertexShader, fragmentShader, uniforms = {}, options = {}, define = "") => new THREE.ShaderMaterial({
      glslVersion: THREE.GLSL3, vertexShader, fragmentShader: `${define}\n${fragmentShader}`, uniforms: { ...this.u, ...uniforms }, ...options,
    });
    this.passes();
  }

  // hand over the baked light once it has loaded
  light(assets) {
    const { model } = assets, u = this.u, vecs = (k) => model.windows.map((w) => new Vector3(...w[k]));
    u.uDayMax.value.set(...model.light.day);
    u.uNightMax.value.set(...model.light.night);
    u.uLightDay.value = assets.day;
    u.uLightNight.value = assets.night;
    u.uSun.value.set(...model.meta.sun).normalize();
    u.uRose.value.set(model.meta.rose[0], model.meta.rose[1] + 0.42, model.meta.rose[2], 0.016);
    Object.assign(u.uWinAt, { value: vecs("c") });
    Object.assign(u.uWinRight, { value: vecs("r") });
    Object.assign(u.uWinOut, { value: vecs("n") });
    Object.assign(u.uWinSize, { value: model.windows.map((w) => new Vector2(w.w, w.h)) });
    this.mirrorMax = [model.light.mirror_day, model.light.mirror_night];
    this.fold.uniforms.uDaySide.value = assets.mirrorDay;
    this.fold.uniforms.uNightSide.value = assets.mirrorNight;
    this.mirrorCube = new THREE.WebGLCubeRenderTarget(192, {
      type: THREE.HalfFloatType, generateMipmaps: true, minFilter: THREE.LinearMipmapLinearFilter,
    });
    u.uMirror.value = this.mirrorCube.texture;
  }

  passes() {
    const n = (x) => ({ value: x }), g = new THREE.BufferGeometry();
    g.setAttribute("position", new THREE.Float32BufferAttribute([-1, -1, 0, 3, -1, 0, -1, 3, 0], 3));
    this.screen = new THREE.Mesh(g);
    this.screen.frustumCulled = false;
    this.flat = new THREE.Scene();
    this.flat.add(this.screen);
    this.flatCamera = new THREE.Camera();
    const pass = (fragment, uniforms, more = {}, define = "") => new THREE.ShaderMaterial({
      glslVersion: THREE.GLSL3, vertexShader: S.SCREEN_VS, fragmentShader: `precision highp float;\n${define}\n${fragment}`, uniforms,
      depthTest: false, depthWrite: false, ...more,
    });
    this.haze = pass(S.HAZE_FS, { ...this.u, uDepth: n(null), uInverse: n(new THREE.Matrix4()), uShaft: n(new Vector3()), uHaze: n(new Vector3()) },
      {}, `#define STEPS ${this.small ? 9 : 16}`);
    this.soften = pass(S.HAZE_BLUR_FS, { uTex: n(null) });
    this.fold = pass(S.MIRROR_FS, { uDaySide: n(null), uNightSide: n(null), uDayK: n(new Vector3()), uNightK: n(new Vector3()), uSide: n(0) });
    this.down = pass(S.GLOW_DOWN_FS, { uTex: n(null), uStep: n(new Vector2()), uCut: n(0) });
    this.up = pass(S.GLOW_UP_FS, { uTex: n(null), uStep: n(new Vector2()) }, {
      transparent: true, blending: THREE.CustomBlending, blendSrc: THREE.OneFactor, blendDst: THREE.OneFactor,
    });
    this.final = pass(S.FINAL_FS, {
      uTex: n(null), uGlow: n(null), uHazeTex: n(null), uDepth: n(null), uHazeSize: n(new Vector2()), uExposure: n(3), uTime: this.u.uTime,
      uAspect: n(1), uFade: n(0), uShadowTint: n(new Vector3(1, 1, 1)), uLightTint: n(new Vector3(1, 1, 1)),
    });
  }

  run(material, target) {
    this.screen.material = material;
    this.renderer.setRenderTarget(target);
    this.renderer.render(this.flat, this.flatCamera);
  }

  /* ---------- size ---------- */

  resize() {
    const box = this.canvas.parentElement, w = box.clientWidth, h = box.clientHeight;
    if (!w || !h) return;
    const cap = this.small ? 1.15e6 : 4.2e6;
    const d = Math.min(devicePixelRatio || 1, 2, Math.sqrt(cap / (w * h))) * this.scale, W = Math.round(w * d), H = Math.round(h * d);
    if (this.main && W === this.main.width && H === this.main.height) return;
    this.renderer.setPixelRatio(1);
    this.renderer.setSize(W, H, false);
    this.camera.aspect = w / h;
    // on a very wide window, less tall rather than stretched at the sides
    this.camera.fov = w / h < 0.8 ? 66 : w / h < 1.25 ? 62 : Math.min(54, Math.atan(1.09 * h / w) * 360 / Math.PI);
    this.camera.updateProjectionMatrix();
    for (const t of [this.main, this.hazeA, this.hazeB, this.below, ...(this.glow || [])]) { t?.depthTexture?.dispose(); t?.dispose(); }
    const target = (a, b, o = {}) => new THREE.WebGLRenderTarget(Math.max(1, a | 0), Math.max(1, b | 0), {
      type: THREE.HalfFloatType, depthBuffer: false, ...o,
    });
    this.main = target(W, H, { depthBuffer: true, samples: d > 1.45 ? 2 : 4, depthTexture: new THREE.DepthTexture(W, H, THREE.UnsignedIntType) });
    const q = this.small ? 4 : 3, r = this.small ? 3.2 : 2.6, sharp = { minFilter: THREE.NearestFilter, magFilter: THREE.NearestFilter };
    this.hazeA = target(W / q, H / q, sharp);
    this.hazeB = target(W / q, H / q, sharp);
    this.below = target(W / r, H / r, { depthBuffer: true, generateMipmaps: true, minFilter: THREE.LinearMipmapLinearFilter });
    this.glow = [2, 3, 4, 5, 6, 7].map((i) => target(W >> i, H >> i));
  }

  // a step down when frames run long, back up once they have been short for a while
  pace(ms, now) {
    if (ms > 200) return;
    this.times.push(ms);
    if (this.times.length < 50) return;
    const middle = this.times.sort((a, b) => a - b)[25];
    this.times = [];
    if (middle > 21 && this.scale > 0.5) {
      this.scale = Math.max(0.5, this.scale * 0.86);
      this.slowed = now;
      this.resize();
    } else if (middle < 14 && this.scale < 1 && now - (this.slowed || 0) > 9000) {
      this.scale = Math.min(1, this.scale * 1.08);
      this.resize();
    }
  }

  /* ---------- light ---------- */

  // `lit` is how far the candles are, 0 to 1, while the room wakes up
  setHour(lit, glass = 0) {
    const i = Math.min(1, Math.floor(this.hour)), f = this.hour - i, A = HOURS[i], B = HOURS[i + 1], u = this.u;
    const dim = 1 - 0.6 * this.dim, one = (k) => mix(A[k], B[k], f);
    const three = (uniform, k, s = 1) => uniform.value.set(...A[k].map((v, j) => mix(v, B[k][j], f) * s));
    three(u.uDay, "day", dim);
    three(u.uMoon, "moon", dim);
    u.uCandle.value = one("candle") * dim * lit;
    u.uFire.value = one("fire") * dim;
    three(this.haze.uniforms.uShaft, "shaft", dim);
    three(this.haze.uniforms.uHaze, "haze", dim);
    three(u.uSkyLow, "skyLow");
    three(u.uSkyHigh, "skyHigh");
    u.uSnow.value = one("snow");
    u.uSkyK.value = one("skyK") * dim;
    three(this.final.uniforms.uShadowTint, "shadowTint");
    three(this.final.uniforms.uLightTint, "lightTint");
    this.exposure = this.final.uniforms.uExposure.value = one("exposure") * mix(1, one("glass"), glass);
    this.foldMirror(one("mirrorDay") * u.uReveal.value, one("mirrorNight") * dim * mix(0.3, 1, lit));
  }

  // redraws the reflection cube, but only when its light has changed
  foldMirror(day, night) {
    const d = u3(this.u.uDay.value, day * this.mirrorMax[0]), n = night * this.mirrorMax[1], now = [...d, n];
    if (this.folded?.every((v, i) => Math.abs(v - now[i]) <= 0.004 * Math.max(now[i], 0.02))) return;
    this.folded = now;
    this.fold.uniforms.uDayK.value.set(...d);
    this.fold.uniforms.uNightK.value.setScalar(n);
    this.screen.material = this.fold;
    for (let side = 0; side < 6; side++) {
      this.fold.uniforms.uSide.value = side;
      this.mirrorCube.texture.generateMipmaps = side === 5;
      this.renderer.setRenderTarget(this.mirrorCube, side);
      this.renderer.render(this.flat, this.flatCamera);
    }
  }

  /* ---------- a frame ---------- */

  /* `show(reflected)` lets the view swap in the coarse room for the floor;
     `hands` is what the floor should not reflect */
  draw(show, hands) {
    const { renderer: r, camera, u, main } = this;
    if (!main) return;
    r.info.reset();
    u.uEye.value.copy(camera.position);
    u.uSize.value.set(main.width, main.height);
    u.uPixels.value = main.height / (2 * Math.tan(camera.fov * Math.PI / 360));

    // the room upside down, for the polished floor to show
    const seen = hands.map((o) => o.visible);
    hands.forEach((o) => { o.visible = false; });
    show(true);
    this.world.scale.y = -1;
    this.world.updateMatrixWorld(true);
    u.uEye.value.y *= -1;
    u.uFloor.value = null;
    u.uFloorOn.value = 0;
    r.setRenderTarget(this.below);
    r.render(this.scene, camera);
    this.world.scale.y = 1;
    this.world.updateMatrixWorld(true);
    u.uEye.value.y *= -1;
    u.uFloor.value = this.below.texture;
    u.uFloorOn.value = 1;
    hands.forEach((o, i) => { o.visible = seen[i]; });
    show(false);
    r.setRenderTarget(main);
    r.render(this.scene, camera);

    const h = this.haze.uniforms;
    h.uDepth.value = main.depthTexture;
    h.uInverse.value.multiplyMatrices(camera.projectionMatrix, camera.matrixWorldInverse).invert();
    this.run(this.haze, this.hazeA);
    this.soften.uniforms.uTex.value = this.hazeA.texture;
    this.run(this.soften, this.hazeB);

    let from = main;
    this.glow.forEach((to, i) => {
      const d = this.down.uniforms, k = i ? 0.5 : 1;
      d.uTex.value = from.texture;
      d.uStep.value.set(k / from.width, k / from.height);
      d.uCut.value = i ? 0 : 0.22;
      this.run(this.down, to);
      from = to;
    });
    r.autoClear = false;
    for (let i = this.glow.length - 1; i > 0; i--) {
      const { texture, width, height } = this.glow[i];
      this.up.uniforms.uTex.value = texture;
      this.up.uniforms.uStep.value.set(1 / width, 1 / height);
      this.run(this.up, this.glow[i - 1]);
    }
    r.autoClear = true;

    const f = this.final.uniforms;
    f.uTex.value = main.texture;
    f.uGlow.value = this.glow[0].texture;
    f.uHazeTex.value = this.hazeB.texture;
    f.uDepth.value = main.depthTexture;
    f.uHazeSize.value.set(this.hazeA.width, this.hazeA.height);
    f.uAspect.value = camera.aspect;
    this.run(this.final, null);
  }
}

const u3 = (v, k) => [v.x * k, v.y * k, v.z * k];
