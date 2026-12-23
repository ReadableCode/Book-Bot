/* shaders.js: how the shelves room is lit.
   The light was traced ahead of time (tools/alcove) into two pictures, one
   for daylight and one holding candle, fire and moon light in a channel
   each. Time of day is a blend of those, so nothing is lit twice at run
   time and no shadow is ever computed on the phone. */

export const LIGHT = /* glsl */`
precision highp float;
precision highp sampler2D;
precision highp sampler2DArray;
uniform vec3 uEye, uDay, uMoon, uDayMax, uNightMax, uBoxMin, uBoxMax, uMirrorAt;
uniform vec4 uRose, uLamp;
uniform float uTime, uCandle, uFire, uReveal;
uniform sampler2D uLightDay, uLightNight;
uniform samplerCube uMirror;

const vec3 GOLD = vec3(1., .64, .24);

vec3 decode(vec3 c) { return pow(c, vec3(2.4)); }
float lum(vec3 c) { return dot(c, vec3(.3, .59, .11)); }

float flicker(vec3 p) {
  float s = floor(p.x * .4) + floor(p.z * .4) * 3.;
  return 1. + .05 * sin(uTime * 8. + s) + .035 * sin(uTime * 21. + s * 2.3);
}

// the traced light at a point; dim candle light turns redder, as it does
vec3 lightAt(vec2 at, vec3 p) {
  vec3 day = decode(texture(uLightDay, at).rgb) * uDayMax * uDay * uReveal;
  vec3 n = decode(texture(uLightNight, at).rgb) * uNightMax;
  vec3 candle = n.r * uCandle * flicker(p) * mix(vec3(1., .50, .19), vec3(1., .67, .37), smoothstep(0., .35, n.r));
  float leap = 1. + .13 * sin(uTime * 7.1) + .10 * sin(uTime * 12.7 + 1.);
  vec3 fire = n.g * uFire * leap * mix(vec3(1., .33, .07), vec3(1., .50, .18), smoothstep(0., .5, n.g));
  return day + candle + fire + n.b * uMoon;
}

// the two small lights that move: the rose, and the reader's own lamp
vec3 roseLight(vec3 p, vec3 N) {
  vec3 d = uRose.xyz - p;
  float r = dot(d, d);
  return vec3(1., .16, .24) * uRose.w * max(dot(N, d) / sqrt(r) * .6 + .4, 0.) / (r + .06);
}
vec3 lampLight(vec3 p, vec3 N) {
  vec3 d = uLamp.xyz - p;
  float r = dot(d, d);
  return vec3(1., .66, .36) * uLamp.w * max(dot(N, d) / sqrt(r) * .75 + .25, 0.) / (.9 + r);
}

// the room seen in something shiny, corrected for where the shiny thing is
vec3 mirror(vec3 R, vec3 p, float blur) {
  vec3 a = (uBoxMax - p) / R, b = (uBoxMin - p) / R, m = max(a, b);
  vec3 q = p + R * max(min(min(m.x, m.y), m.z), 0.) - uMirrorAt;
  return textureLod(uMirror, q, blur).rgb;
}
`;

/* ---------- the room ---------- */

export const ROOM_VS = /* glsl */`
in vec2 lm;
in vec3 tint;
out vec3 vPos, vNormal, vTint;
out vec2 vUv, vLm;
void main() {
  vPos = position; vNormal = normal; vUv = uv; vLm = lm; vTint = tint * 2.55;
  gl_Position = projectionMatrix * viewMatrix * modelMatrix * vec4(position, 1.);
}`;

export const ROOM_FS = LIGHT + /* glsl */`
in vec3 vPos, vNormal, vTint;
in vec2 vUv, vLm;
layout(location = 0) out vec4 o;
uniform sampler2D uMap, uFloor;
uniform vec2 uSize;
uniform float uFloorOn;

float hash(vec2 p) { return fract(sin(dot(p, vec2(12.9898, 78.233))) * 43758.5453); }

mat3 tangents(vec3 N, vec3 p, vec2 uv) {
  vec3 a = dFdx(p), b = dFdy(p);
  vec2 s = dFdx(uv), t = dFdy(uv);
  vec3 x = cross(b, N), y = cross(N, a);
  vec3 T = x * s.x + y * t.x, B = x * s.y + y * t.y;
  float k = inversesqrt(max(max(dot(T, T), dot(B, B)), 1e-20));
  return mat3(T * k, B * k, N);
}

void main() {
  vec3 N = normalize(vNormal), V = normalize(uEye - vPos);
  if (dot(N, V) < 0.) N = -N;
  vec3 L = lightAt(vLm, vPos) + roseLight(vPos, N) + lampLight(vPos, N), c;
  float open = clamp(lum(L) * 6. + .05, 0., 1.25);     // dark corners mirror less

#if defined(M_GOLD) || defined(M_ORN)
  // gilding: a mirror with a little body, worn down to the wood in the cuts
  float depth = 1., gilt = 1.;
  #ifdef M_ORN
    vec4 m = texture(uMap, vUv, -.6);
    gilt = smoothstep(.25, .7, m.a);
    depth = m.b;
    vec2 n = m.rg * 2. - 1.;
    vec3 t = normalize(vec3(n.x, -n.y, max(.25, sqrt(max(0., 1. - dot(n, n))))));
    N = normalize(mix(N, tangents(N, vPos, vUv) * t, gilt));
  #endif
  vec3 R = reflect(-V, N);
  float graze = 1. - max(dot(N, V), 0.);
  float wear = .82 + .18 * sin(vPos.x * 41. + sin(vPos.y * 37.) * 2. + vPos.z * 33.);
  vec3 shine = mirror(R, vPos, 2.3) * open * 1.5;
  vec3 gold = GOLD * mix(.9, 1., wear) * (shine * (.75 + .55 * pow(graze, 3.)) + L * .42 * (.8 + .22 * N.y));
  gold *= mix(.10, 1.25, smoothstep(.18, .72, depth)) * vTint;
  vec3 wood = vec3(.040, .021, .011) * vTint * L * 3.2 * (.4 + .6 * depth) + mirror(R, vPos, 3.5) * open * .05;
  c = mix(wood, gold, gilt);

#elif defined(M_MIRROR)
  // old mirror glass: every pane hangs a little crooked, foxed at the edges
  vec2 pane = floor(vUv), f = fract(vUv);
  N = normalize(N + (vec3(hash(pane), hash(pane + 7.), hash(pane + 13.)) - .5) * .05);
  float rim = min(min(f.x, 1. - f.x), min(f.y, 1. - f.y));
  float fox = hash(floor(vUv * 31.)) * .5 + hash(floor(vUv * 83.)) * .5;
  float silver = mix(.45, .92, smoothstep(.0, .22, rim + fox * .10)) * (.90 + .10 * fox);
  c = mirror(reflect(-V, N), vPos, 1.1) * vec3(.78, .74, .66) * silver + L * vec3(.012, .011, .009);

#elif defined(M_CLOTH)
  // silk damask behind the books: the figure shows only by how it shines
  float figure = smoothstep(.2, .7, texture(uMap, (vec2(1536., 128.) + fract(vUv * vec2(4.2, 4.2)) * 512.) / 2048.).a);
  float weave = .92 + .08 * sin(vPos.y * 2600.) * sin((vPos.x + vPos.z) * 2600.);
  float graze = 1. - max(dot(N, V), 0.);
  c = mix(vec3(.022, .060, .058), vec3(.036, .088, .082), figure) * weave * L * vTint;
  c += vec3(.05, .13, .12) * L * pow(graze, 2.) * mix(.5, 1., figure);

#else
  vec4 m = vec4(1.);
  vec3 colour;
  float gloss = .4;
  #if defined(M_WOOD) || defined(M_MARBLE) || defined(M_FLOOR) || defined(M_FRESCO) || defined(M_PANEL)
    m = texture(uMap, vUv);
    colour = pow(m.rgb, vec3(2.2));
    gloss = m.a;
  #elif defined(M_LEATHER)
    colour = vec3(.085, .030, .018) * (.85 + .3 * sin(vPos.x * 300.) * sin(vPos.z * 290.));
  #elif defined(M_BRICK)
    vec2 b = vec2(vPos.x + vPos.z, vPos.y) * vec2(8., 16.);
    b.x += .5 * mod(floor(b.y), 2.);
    vec2 f = abs(fract(b) - .5);
    colour = mix(vec3(.055, .035, .028), vec3(.20, .085, .05) * (.7 + .5 * hash(floor(b))), step(f.x, .46) * step(f.y, .42));
    gloss = .05;
  #else
    colour = vec3(.52, .47, .39);
    gloss = .25;
  #endif
  colour *= vTint;
  vec3 R = reflect(-V, N);
  float graze = 1. - max(dot(N, V), 0.), F = .04 + .96 * pow(graze, 5.);
  c = colour * L;
  #if defined(M_FLOOR)
    vec2 s = gl_FragCoord.xy / uSize + vec2(gloss - .6, fract(gloss * 7.) - .5) * .0035;
    vec3 below = uFloorOn > .5 ? textureLod(uFloor, s, (1. - gloss) * 5. + .6).rgb : mirror(R, vPos, 1.5) * open;
    c += below * (.055 + .62 * pow(graze, 3.2)) * smoothstep(.12, .7, gloss);
  #elif defined(M_FRESCO) || defined(M_PANEL)
    c += GOLD * m.a * (mirror(R, vPos, 3.) * open * .8 + L * .35);
  #elif defined(M_WOOD)
    c += mirror(R, vPos, 2.6) * open * (F * 1.1 + .012) * gloss * 1.6;
  #elif defined(M_MARBLE)
    c += mirror(R, vPos, 1.6) * open * F * .9;
  #else
    c += mirror(R, vPos, 3.) * open * F * gloss;
    #ifdef M_PLAIN
      c += colour * colour * vec3(1., .52, .2) * uCandle * .25 * step(1.4, vTint.r);   // wax glows
    #endif
  #endif
#endif
  o = vec4(max(c, 0.), 1.);
}`;

/* ---------- books ---------- */

export const BOOK_VS = /* glsl */`
in float part;                 // 0 spine, 1 front board, 2 back board, 3 pages
in vec4 aPos;                  // centre; w: how tightly its neighbours press
in vec4 aTurn;                 // rotation
in vec4 aSize;                 // thickness, height, width; w: 0..1 off the shelf
in vec4 aTone;                 // cloth colour; w: which spine
in vec4 aLit;                  // lightmap place of the centre; zw: lightmap per metre
in vec4 aFace;                 // xy: the shelf's rightward direction; z: which cover; w: seed
uniform vec2 uGrid;
out vec3 vPos, vNormal, vLocal, vTone, vCover;
out vec2 vUv, vLm;
flat out vec4 vInfo;           // part, tightness, seed, faces up
out float vAir;

vec3 turn(vec3 v, vec4 q) { return v + 2. * cross(q.xyz, cross(q.xyz, v) + q.w * v); }

void main() {
  vec3 at = position * aSize.xyz;
  if (part < .5) at.z += aSize.x * .16 * (1. - position.x * position.x * 4.);    // rounded spine
  at = turn(at, aTurn);
  vPos = aPos.xyz + at;
  vNormal = turn(normal, aTurn);
  vLocal = position;
  vTone = aTone.rgb;
  vAir = aSize.w;
  vInfo = vec4(part, aPos.w, aFace.w, aLit.z == 0. ? 1. : 0.);
  vUv = vec2((mod(aTone.w, uGrid.x) + clamp(uv.x, .02, .98)) / uGrid.x,
             (floor(aTone.w / uGrid.x) + 1. - uv.y) / uGrid.y);
  vCover = vec3(uv.x, 1. - uv.y, aFace.z);
  vLm = aLit.xy + vec2(dot(at.xz, aFace.xy) * aLit.z, at.y * aLit.w);
  gl_Position = projectionMatrix * viewMatrix * modelMatrix * vec4(vPos, 1.);
}`;

export const BOOK_FS = LIGHT + /* glsl */`
in vec3 vPos, vNormal, vLocal, vTone, vCover;
in vec2 vUv, vLm;
flat in vec4 vInfo;
in float vAir;
layout(location = 0) out vec4 o;
uniform sampler2D uSpines;
uniform sampler2DArray uCovers;
uniform float uAlpha;

void main() {
  vec3 N = normalize(vNormal), V = normalize(uEye - vPos), R = reflect(-V, N);
  float graze = 1. - max(dot(N, V), 0.);
  // light on the shelf falls from in front and above; a book in the air is lit by the whole room
  vec3 front = vInfo.w > .5 ? vec3(0., 1., 0.) : normalize(vec3(-vPos.x, .9, -vPos.z));
  vec3 L = lightAt(vLm, vPos) * (.34 + .72 * max(dot(N, front), 0.));
  L *= 1.7;      // the shelves are what the reader came to see
  L = mix(L, mirror(N, vPos, 6.) * 3.4 + .035 * uCandle * (.6 + .4 * N.y), smoothstep(0., .35, vAir));
  L += roseLight(vPos, N) + lampLight(vPos, N);
  float open = clamp(lum(L) * 6. + .03, 0., 1.2);
  float tight = vInfo.y * (1. - vAir);
  vec3 c;

  if (vInfo.x < .5) {
    vec3 m = texture(uSpines, vUv, -.35).rgb;           // r: gilt, g: relief, b: leather label
    float x = clamp(vLocal.x * 2., -1., 1.);
    float edge = 1. - .72 * pow(abs(x), 5.) * tight;
    float pick = fract(vInfo.z * 31.);
    vec3 label = pick < .5 ? vec3(.18, .014, .010) : pick < .8 ? vec3(.018, .012, .010) : vec3(.014, .045, .030);
    c = mix(vTone, label, m.b * .92) * (.30 + 1.45 * m.g) * L * (1.1 - .3 * x * x) * edge;
    c += mirror(R, vPos, 4.) * open * (.018 + .10 * pow(graze, 4.)) * edge;
    vec3 gilt = GOLD * (mirror(R, vPos, 2.6) * open * 1.35 + L * .62) * edge;
    c = mix(c, gilt, clamp(m.r * 1.15, 0., 1.));
  } else if (vInfo.x < 1.5) {
    vec3 art = vTone;
    if (vCover.z >= 0.) art = pow(texture(uCovers, vCover, -.5).rgb, vec3(2.2));
    float hinge = 1. - .35 * smoothstep(.012, .0, abs(vCover.x - .045));
    c = art * L * hinge + mirror(R, vPos, 2.8) * open * (.030 + .5 * pow(graze, 5.));
    c *= mix(1., smoothstep(.0, 1., vLocal.z + .5) * .6 + .1, tight);
  } else if (vInfo.x < 2.5) {
    c = vTone * L * .8 + mirror(R, vPos, 4.) * open * .02;
    c *= mix(1., smoothstep(.0, 1., vLocal.z + .5) * .6 + .1, tight);
  } else {
    float board = max(smoothstep(.40, .46, abs(vLocal.x)), smoothstep(.43, .47, vLocal.z));
    vec3 pages = vec3(.50, .41, .28) * (.75 + .25 * sin(vLocal.x * 160.));
    c = mix(pages, vTone, board) * L * mix(1., .25 + .55 * smoothstep(-.3, .5, vLocal.z), tight);
  }
  if (uAlpha < 1.) c = c * vec3(.86, .95, 1.1) + vec3(.030, .044, .066) * (.35 + pow(graze, 2.));     // moonlit, not quite there
  o = vec4(max(c, 0.), uAlpha);
}`;

// the brass stand under a book that faces out
export const STAND_VS = /* glsl */`
in vec4 aFoot, aSpan;          // where it stands, w: 0..1 how much of it is there; right, w: width
out vec3 vPos, vNormal;
void main() {
  vec3 r = aSpan.xyz, n = vec3(-r.z, 0., r.x);
  vec3 at = vec3(position.x * aSpan.w + sign(position.x) * uv.x, position.yz) * aFoot.w;
  vPos = aFoot.xyz + r * at.x + vec3(0., at.y, 0.) + n * at.z;
  vNormal = r * normal.x + vec3(0., normal.y, 0.) + n * normal.z;
  gl_Position = projectionMatrix * viewMatrix * modelMatrix * vec4(vPos, 1.);
}`;
export const STAND_FS = LIGHT + /* glsl */`
in vec3 vPos, vNormal;
out vec4 o;
void main() {
  vec3 N = normalize(vNormal), V = normalize(uEye - vPos);
  if (dot(N, V) < 0.) N = -N;
  o = vec4(GOLD * (mirror(reflect(-V, N), vPos, 2.) * 1.2 + lampLight(vPos, N) + .02 * uCandle), 1.);
}`;

// soft shadow a book leaves on the shelf under it and the cloth behind it
export const SHADE_VS = /* glsl */`
in vec4 aAt, aRight, aUp;      // centre and strength; half sides, w: softness
out vec2 vP;
flat out vec4 vS;
void main() {
  float s = aRight.w;
  float w = length(aRight.xyz), h = length(aUp.xyz);
  vP = position.xy * vec2(w + s, h + s);
  vS = vec4(w, h, s, aAt.w);
  vec3 p = aAt.xyz + aRight.xyz / w * vP.x + aUp.xyz / h * vP.y;
  gl_Position = projectionMatrix * viewMatrix * modelMatrix * vec4(p, 1.);
}`;
export const SHADE_FS = /* glsl */`
precision highp float;
in vec2 vP;
flat in vec4 vS;
out vec4 o;
void main() {
  vec2 a = smoothstep(vS.xy + vS.z, max(vS.xy - vS.z, vec2(-1.)), abs(vP));
  o = vec4(vec3(1. - vS.w * a.x * a.y), 1.);
}`;

/* ---------- sunbeams ---------- */

// how much sun reaches a point through either window, bars included
export const SHAFT = /* glsl */`
uniform vec3 uSun, uWinAt[2], uWinRight[2], uWinOut[2];
uniform vec2 uWinSize[2];
float shaft(vec3 p) {
  float s = 0.;
  for (int i = 0; i < 2; i++) {
    float k = -dot(uSun, uWinOut[i]);
    if (k < .02) continue;
    float t = dot(p - uWinAt[i], uWinOut[i]) / k;
    vec3 h = p + uSun * t - uWinAt[i];
    vec2 q = vec2(dot(h, uWinRight[i]), h.y), a = abs(q) / uWinSize[i] * 2.;
    float bars = .7 + .3 * smoothstep(0., .12, abs(fract(q.x / uWinSize[i].x * 3.) - .5));
    s += smoothstep(1.05, .75, a.x) * smoothstep(1.03, .85, a.y) * step(0., t) * bars;
  }
  return s;
}`;

/* ---------- after the picture is drawn ---------- */

export const SCREEN_VS = /* glsl */`
out vec2 vUv;
void main() { vUv = position.xy * .5 + .5; gl_Position = vec4(position.xy, 0., 1.); }`;

// day and night reflections folded into one cube, only while the light changes
export const MIRROR_FS = /* glsl */`
in vec2 vUv;
out vec4 o;
uniform samplerCube uDaySide, uNightSide;
uniform vec3 uDayK, uNightK;
uniform float uSide;
void main() {
  vec2 p = vUv * 2. - 1.;
  int f = int(uSide + .5);
  vec3 d = f == 0 ? vec3(1., -p.y, -p.x) : f == 1 ? vec3(-1., -p.y, p.x) : f == 2 ? vec3(p.x, 1., p.y)
    : f == 3 ? vec3(p.x, -1., -p.y) : f == 4 ? vec3(p.x, -p.y, 1.) : vec3(-p.x, -p.y, -1.);
  o = vec4(pow(texture(uDaySide, d).rgb, vec3(2.4)) * uDayK + pow(texture(uNightSide, d).rgb, vec3(2.4)) * uNightK, 1.);
}`;

export const HAZE_FS = LIGHT + SHAFT + /* glsl */`
in vec2 vUv;
out vec4 o;
uniform sampler2D uDepth;
uniform mat4 uInverse;
uniform vec3 uShaft, uHaze;
float drift(vec3 p) {
  return .5 + .5 * sin(p.x * 1.7 + uTime * .10 + sin(p.y * 1.3 - uTime * .07) * 1.4) * sin(p.y * 1.1 + p.z * 1.5 + uTime * .05);
}
void main() {
  float z = texture(uDepth, vUv).r;
  vec4 w = uInverse * vec4(vUv * 2. - 1., z * 2. - 1., 1.);
  vec3 e = w.xyz / w.w - uEye;
  float far = z > .99999 ? .01 : min(length(e), 26.);
  e = normalize(e);
  float jitter = fract(52.9829189 * fract(dot(gl_FragCoord.xy, vec2(.06711056, .00583715))));
  float ds = far / float(STEPS), clear = 1.;
  float toSun = .55 + .9 * pow(max(dot(e, uSun), 0.), 5.);
  vec3 s = vec3(0.);
  for (int i = 0; i < STEPS; i++) {
    vec3 p = uEye + e * (float(i) + jitter) * ds;
    float dust = .55 + .9 * drift(p);
    s += (uShaft * shaft(p) * uReveal * toSun + uHaze * (.5 + .5 * uReveal)) * dust * ds * clear;
    clear *= exp(-ds * .010 * dust);
  }
  o = vec4(s, 1. / (1. - z + 1e-4));
}`;

export const HAZE_BLUR_FS = /* glsl */`
in vec2 vUv;
out vec4 o;
uniform sampler2D uTex;
void main() {
  ivec2 p = ivec2(gl_FragCoord.xy), last = textureSize(uTex, 0) - 1;
  vec4 c = texelFetch(uTex, p, 0);
  vec3 s = vec3(0.);
  float total = 0.;
  for (int y = -1; y < 3; y++) for (int x = -1; x < 3; x++) {
    vec4 q = texelFetch(uTex, clamp(p + ivec2(x, y), ivec2(0), last), 0);
    float w = 1. / (.04 + abs(q.a - c.a) / c.a);
    s += q.rgb * w;
    total += w;
  }
  o = vec4(s / total, c.a);
}`;

export const GLOW_DOWN_FS = /* glsl */`
in vec2 vUv;
out vec4 o;
uniform sampler2D uTex;
uniform vec2 uStep;
uniform float uCut;
void main() {
  vec3 c = vec3(0.);
  for (int y = 0; y < 2; y++) for (int x = 0; x < 2; x++) {
    vec3 s = min(texture(uTex, vUv + (vec2(x, y) * 2. - 1.) * uStep).rgb, vec3(24.));
    c += s / (1. + max(s.r, max(s.g, s.b)) * uCut);
  }
  c *= .25;
  float m = max(c.r, max(c.g, c.b)), k = max(1. - m * uCut, .04);
  c /= k;
  if (uCut > 0.) c *= smoothstep(.55, 1.9, m / k);
  o = vec4(c, 1.);
}`;

export const GLOW_UP_FS = /* glsl */`
in vec2 vUv;
out vec4 o;
uniform sampler2D uTex;
uniform vec2 uStep;
void main() {
  vec3 c = texture(uTex, vUv).rgb * 4.;
  c += (texture(uTex, vUv + vec2(uStep.x, 0.)).rgb + texture(uTex, vUv - vec2(uStep.x, 0.)).rgb
      + texture(uTex, vUv + vec2(0., uStep.y)).rgb + texture(uTex, vUv - vec2(0., uStep.y)).rgb) * 2.;
  for (int y = -1; y < 2; y += 2) for (int x = -1; x < 2; x += 2) c += texture(uTex, vUv + vec2(x, y) * uStep).rgb;
  o = vec4(c / 16., 1.);
}`;

export const FINAL_FS = /* glsl */`
in vec2 vUv;
out vec4 o;
uniform sampler2D uTex, uGlow, uHazeTex, uDepth;
uniform vec2 uHazeSize;
uniform float uExposure, uTime, uAspect, uFade;
uniform vec3 uShadowTint, uLightTint;

// the AgX curve: bright flames go pale instead of clipping to orange
vec3 agx(vec3 v) {
  const mat3 a = mat3(.842479062253094, .0423282422610123, .0423756549057051, .0784335999999992, .878468636469772,
    .0784336, .0792237451477643, .0791661274605434, .879142973793104);
  const mat3 b = mat3(1.19687900512017, -.0528968517574562, -.0529716355144438, -.0980208811401368, 1.15190312990417,
    -.0980434501171241, -.0990297440797205, -.0989611768448433, 1.15107367264116);
  v = clamp(log2(max(a * v, 1e-10)), -12.47393, 4.026069);
  v = (v + 12.47393) / 16.5;
  vec3 x2 = v * v, x4 = x2 * x2;
  v = 15.5 * x4 * x2 - 40.14 * x4 * v + 31.96 * x4 - 6.868 * x2 * v + .4298 * x2 + .1191 * v - .00232;
  v = pow(max(v, 0.), vec3(1.22));
  v = mix(vec3(dot(v, vec3(.2126, .7152, .0722))), v, 1.22);
  return max(b * v, 0.);
}

// the haze was drawn small; put it back without smearing it over edges
vec3 hazeAt() {
  float z0 = 1. / (1. - texture(uDepth, vUv).r + 1e-4);
  vec2 g = vUv * uHazeSize - .5, f = fract(g);
  ivec2 b = ivec2(floor(g)), last = ivec2(uHazeSize) - 1;
  vec3 c = vec3(0.);
  float total = 0.;
  for (int i = 0; i < 4; i++) {
    ivec2 d = ivec2(i & 1, i >> 1);
    vec4 s = texelFetch(uHazeTex, clamp(b + d, ivec2(0), last), 0);
    vec2 k = mix(1. - f, f, vec2(d));
    float w = k.x * k.y / (.02 + abs(s.a - z0) / z0) + 1e-4;
    c += s.rgb * w;
    total += w;
  }
  return c / total;
}

void main() {
  vec3 c = texture(uTex, vUv).rgb * .985 + hazeAt() + texture(uGlow, vUv).rgb * .085;
  vec2 q = (vUv - .5) * vec2(min(uAspect, 1.), min(1. / uAspect, 1.));
  c = agx(c * uExposure * (1. - dot(q, q) * .95));
  c *= mix(uShadowTint, uLightTint, smoothstep(0., .7, dot(c, vec3(.3, .6, .1))));
  float grain = fract(sin(dot(gl_FragCoord.xy + fract(uTime) * 61., vec2(12.9898, 78.233))) * 43758.5453);
  o = vec4((c + (grain - .5) * .022) * uFade, 1.);
}`;
