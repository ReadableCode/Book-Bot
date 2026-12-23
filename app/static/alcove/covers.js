/* covers.js: the pictures on the books.
   Real covers come through /api/cover, because WebGL may not use an image
   the catalog serves without a CORS header. A book without a cover gets one
   typeset here, and every spine is lettered here. */

const W = 256, H = 384;          // one cover in the texture array

const authorOf = (b) => (b.authors || "").split(",")[0].trim();
const surname = (b) => authorOf(b).split(/\s+/).at(-1) || "";

/* ---------- fonts ---------- */

const FACES = [
  { css: (px) => `600 ${px}px "Alcove Cormorant", serif`, big: 42 },
  { css: (px) => `400 ${px}px "Alcove Fell", serif`, big: 41 },
  { css: (px) => `600 ${px}px "Alcove Cinzel", serif`, big: 33 },
];
export const PLAQUE_FONT = (px) => `600 ${px}px "Alcove Cormorant", serif`;

const FONTS = [
  ["Alcove Cormorant", "cormorant-sc-600.woff2"], ["Alcove Cormorant", "cormorant-sc-600-ext.woff2", true],
  ["Alcove Fell", "im-fell-english-sc.woff2"],
  ["Alcove Cinzel", "cinzel-600.woff2"], ["Alcove Cinzel", "cinzel-600-ext.woff2", true],
];
const EXTENDED = "U+0100-02BA, U+0300-036F, U+1E00-1E9F, U+1EF2-1EFF";

export function loadFonts() {
  return Promise.all(FONTS.map(([family, file, extended]) => {
    const url = new URL(`fonts/${file}`, import.meta.url).href;
    const face = new FontFace(family, `url(${url})`, extended ? { unicodeRange: EXTENDED } : {});
    document.fonts.add(face);
    return face.load().catch(() => {});       // a plain serif still reads fine
  }));
}

/* ---------- fetching ---------- */

/* the addresses worth trying for a cover: the picture the rest of the app
   shows, and the same one larger. Google sometimes answers a larger size
   with another page of the book, so that one has to prove itself. */
function addresses(raw) {
  try {
    const u = new URL(raw);
    if (u.hostname === "covers.openlibrary.org") {
      u.pathname = u.pathname.replace(/-[SM](\.jpg)$/i, "-L$1");
      return { sure: u.href };
    }
    if (/(^|\.)books\.google(usercontent)?\.com$/.test(u.hostname) && u.searchParams.has("zoom")) {
      u.searchParams.delete("edge");
      u.searchParams.set("zoom", "1");
      const sure = u.href;
      u.searchParams.set("zoom", "3");
      return { sure, larger: u.href };
    }
    return { sure: raw };
  } catch {
    return {};
  }
}

let waiting = [], busy = 0;
const queue = (job) => new Promise((resolve) => { waiting.push({ job, resolve }); next(); });
function next() {
  while (busy < 6 && waiting.length) {
    const { job, resolve } = waiting.shift();
    busy++;
    job().catch(() => null).then((v) => { busy--; resolve(v); next(); });
  }
}

const fetchImage = (src, headers) => queue(async () => {
  const res = await fetch(`/api/cover?src=${encodeURIComponent(src)}`, { headers });
  return res.ok ? createImageBitmap(await res.blob()) : null;
});

// a few numbers that say what a picture broadly looks like
function gist(image) {
  const c = new OffscreenCanvas(12, 18), x = c.getContext("2d", { willReadFrequently: true });
  x.imageSmoothingQuality = "high";
  x.drawImage(image, 0, 0, 12, 18);
  const p = x.getImageData(0, 0, 12, 18).data, v = [];
  for (let i = 0; i < p.length; i++) if (i % 4 !== 3) v.push(p[i]);
  const mean = v.reduce((a, b) => a + b, 0) / v.length;
  const length = Math.hypot(...v.map((n) => n - mean)) || 1;
  return v.map((n) => (n - mean) / length);
}

/* hands over each picture as it arrives: the sure one first, then the
   larger one if it shows the same cover */
export async function fetchCover(raw, headers, give, small = false) {
  const { sure, larger } = addresses(raw);
  const first = sure && await fetchImage(sure, headers);
  if (!first) return;
  give(first);
  if (!larger || small) return;
  const known = gist(first), second = await fetchImage(larger, headers);
  if (second && gist(second).reduce((s, v, i) => s + v * known[i], 0) > 0.7) give(second);
}

/* ---------- colour ---------- */

const linear = (v) => Math.pow(v / 255, 2.2);
const css = (c, k = 1) => `rgb(${c.map((v) => Math.round(255 * Math.min(1, v * k) ** (1 / 2.2))).join()})`;

// bookcloth for a book whose cover has not arrived, or never will
const CLOTHS = [
  [0.110, 0.020, 0.016], [0.150, 0.060, 0.022], [0.020, 0.055, 0.032], [0.018, 0.034, 0.070], [0.016, 0.058, 0.064],
  [0.052, 0.018, 0.042], [0.085, 0.040, 0.020], [0.060, 0.062, 0.022], [0.120, 0.024, 0.040], [0.034, 0.030, 0.028],
];
export const clothOf = (seed) => CLOTHS[Math.floor(seed * CLOTHS.length) % CLOTHS.length];

/* the colour the rest of the binding would be: the cover's own strongest
   colour, held to what dyed cloth can do so gilt lettering reads on it */
export function clothFrom(image) {
  const c = new OffscreenCanvas(24, 36), x = c.getContext("2d", { willReadFrequently: true });
  x.drawImage(image, 0, 0, 24, 36);
  const p = x.getImageData(0, 0, 24, 36).data, bins = new Map();
  for (let i = 0; i < p.length; i += 4) {
    const key = (p[i] >> 5) << 6 | (p[i + 1] >> 5) << 3 | p[i + 2] >> 5;
    const most = Math.max(p[i], p[i + 1], p[i + 2]), least = Math.min(p[i], p[i + 1], p[i + 2]);
    const weight = 0.25 + (most - least) / 255;
    const b = bins.get(key) || [0, 0, 0, 0];
    b[0] += p[i] * weight; b[1] += p[i + 1] * weight; b[2] += p[i + 2] * weight; b[3] += weight;
    bins.set(key, b);
  }
  const best = [...bins.values()].reduce((a, b) => (b[3] > a[3] ? b : a));
  const colour = [0, 1, 2].map((i) => linear(best[i] / best[3]));
  const light = colour[0] * 0.3 + colour[1] * 0.59 + colour[2] * 0.11;
  const wanted = Math.min(0.075, Math.max(0.018, light));
  return colour.map((v) => (light + (v - light) * 0.8) * (wanted / Math.max(light, 0.004)) + 0.003);
}

/* ---------- drawing ---------- */

// one canvas per size, drawn on again and again
const sheets = new Map();
function sheetOf(scale) {
  if (!sheets.has(scale)) {
    const c = document.createElement("canvas");
    c.width = W * scale;
    c.height = H * scale;
    sheets.set(scale, c);
  }
  const x = sheets.get(scale).getContext("2d");
  x.setTransform(scale, 0, 0, scale, 0, 0);
  return x;
}

// a cover fitted to the book: trimmed a little if it must be, never squashed
export function fitCover(image, cloth) {
  const x = sheetOf(1), shape = image.width / image.height, want = W / H;
  x.imageSmoothingQuality = "high";
  x.fillStyle = css(cloth);
  x.fillRect(0, 0, W, H);
  const cover = Math.abs(shape / want - 1) < 0.16;
  const k = (cover ? Math.max : Math.min)(W / image.width, H / image.height);
  x.drawImage(image, (W - image.width * k) / 2, (H - image.height * k) / 2, image.width * k, image.height * k);
  return x.canvas;
}

function wrap(x, text, width) {
  const lines = [];
  for (const word of text.split(/\s+/)) {
    const longer = lines.length ? `${lines.at(-1)} ${word}` : word;
    if (lines.length && x.measureText(longer).width <= width) lines[lines.length - 1] = longer;
    else lines.push(word);
  }
  return lines;
}

// title and author stamped in gilt on cloth
export function typesetCover(b, cloth, seed, scale = 1) {
  const x = sheetOf(scale), face = FACES[Math.floor(seed * 7) % FACES.length], gilt = "#d8b063";
  x.fillStyle = css(cloth);
  x.fillRect(0, 0, W, H);
  for (let i = 0; i < 900; i++) {
    x.fillStyle = `rgba(${i % 2 ? "255,240,210" : "0,0,0"},.05)`;
    x.fillRect((i * 97.3) % W, (i * 61.7) % H, 1, 3);
  }
  x.strokeStyle = gilt;
  x.lineWidth = 2;
  x.strokeRect(15, 15, W - 30, H - 30);
  x.lineWidth = 0.8;
  x.strokeRect(20.5, 20.5, W - 41, H - 41);
  x.fillStyle = gilt;
  x.textAlign = "center";
  x.textBaseline = "middle";
  let px = 40, lines;
  do {
    x.font = face.css(px);
    lines = wrap(x, b.title || "Untitled", W - 66);
    px -= 2;
  } while (px > 15 && (lines.length * px * 1.12 > H * 0.46 || lines.some((l) => x.measureText(l).width > W - 58)));
  const middle = H * 0.36;
  lines.forEach((l, i) => x.fillText(l, W / 2, middle + (i - (lines.length - 1) / 2) * px * 1.14));
  x.save();
  x.translate(W / 2, H * 0.69);
  x.rotate(Math.PI / 4);
  x.fillRect(-4, -4, 8, 8);
  x.restore();
  x.fillRect(W / 2 - 46, H * 0.69 - 0.6, 34, 1.2);
  x.fillRect(W / 2 + 12, H * 0.69 - 0.6, 34, 1.2);
  px = 21;
  do { x.font = face.css(px--); } while (px > 11 && x.measureText(authorOf(b)).width > W - 60);
  x.fillText(authorOf(b), W / 2, H * 0.81);
  return x.canvas;
}

/* a spine as three masks: red is gilt, green is how far the cloth stands up,
   blue is a leather label. The shader does the colouring. */
export function drawSpine(x, X, Y, w, h, b, seed) {
  const k = Math.floor(seed * 13) % FACES.length, face = FACES[k], s = h / 512, plain = b.format !== "hardcover";
  const special = b.format === "special edition";
  const rule = (y, t, a = 1) => { x.fillStyle = `rgba(255,130,0,${a})`; x.fillRect(X, Y + y * h, w, Math.max(1, t * s)); };
  x.save();
  x.beginPath();
  x.rect(X, Y, w, h);
  x.clip();
  x.fillStyle = "rgb(0,128,0)";
  x.fillRect(X, Y, w, h);
  for (let i = 0; i < 40; i++) {          // rubbing and fade
    x.fillStyle = `rgba(0,${(i * 7 + k) % 2 ? 170 : 80},0,.10)`;
    x.fillRect(X + (i * 37.7 + seed * 99) % w, Y + (i * 89.3 + seed * 500) % h, 1 + (i % 3), 3 + (i * 5) % 26);
  }
  for (const y of special ? [0.085, 0.175, 0.79, 0.93] : plain ? [] : [0.085, 0.93]) {     // raised bands
    const g = x.createLinearGradient(0, Y + y * h - 7 * s, 0, Y + y * h + 7 * s);
    [[0, 128], [0.3, 235], [0.62, 140], [0.85, 18], [1, 128]].forEach(([at, v]) => g.addColorStop(at, `rgb(0,${v},0)`));
    x.fillStyle = g;
    x.fillRect(X, Y + y * h - 7 * s, w, 14 * s);
    rule(y - 0.021, 1.6);
    rule(y + 0.019, 1.6);
  }
  rule(0.014, 3.2);
  rule(0.03, 1.2);
  rule(0.963, 1.2);
  rule(0.98, 3.2);

  const top = special ? 0.20 : plain ? 0.055 : 0.115, split = 0.735, foot = special ? 0.775 : plain ? 0.945 : 0.905;
  if (special) {
    x.fillStyle = "rgb(0,128,255)";
    x.fillRect(X, Y + top * h, w, (split - top) * h);
    rule(top, 1.6);
    rule(split - 0.003, 1.6);
  } else rule(split + 0.004, 1.4, 0.9);
  x.textAlign = "center";
  x.textBaseline = "middle";
  x.fillStyle = "rgb(255,150,0)";
  const letter = (text, from, to, big, small) => {
    const room = (to - from) * h - 12 * s;
    let px = big * s, t = text;
    do { x.font = face.css(px); px -= s; } while (px > small * s && x.measureText(t).width > room);
    while (t.length > 3 && x.measureText(t).width > room) t = t.replace(/.\u2026?$/, "\u2026");
    x.save();
    x.translate(X + w / 2 + s, Y + (from + to) / 2 * h);
    x.rotate(Math.PI / 2);
    x.fillText(t, 0, 0, room);
    x.restore();
  };
  const title = (b.title || "untitled").split(/[:(]/)[0].trim().replace(/^(The|A|An) (?=.{18})/, "");
  letter(title, top, split, face.big, 20);
  letter(surname(b), split + 0.01, foot, 24, 13);
  x.restore();
}

export const COVER_SIZE = [W, H];
