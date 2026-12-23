"""The room's textures: carved ornament from stamped strokes, stone, walnut,
a painted ceiling and a painted chart, all generated."""

import os

import cv2
import numpy as np
from scipy.ndimage import gaussian_filter

rng = np.random.default_rng(7)
OUT = "."


# ---------- noise ----------
def vnoise(h, w, fx, fy, seed, tile=True):
    r = np.random.default_rng(seed)
    g = r.random((fy, fx)).astype(np.float32)
    y = np.arange(h, dtype=np.float32) / h * fy
    x = np.arange(w, dtype=np.float32) / w * fx
    y0 = y.astype(int)
    x0 = x.astype(int)
    ty = y - y0
    tx = x - x0
    ty = ty * ty * ty * (ty * (ty * 6 - 15) + 10)
    tx = tx * tx * tx * (tx * (tx * 6 - 15) + 10)
    y1 = (y0 + 1) % fy
    x1 = (x0 + 1) % fx
    a = g[y0][:, x0]
    b = g[y0][:, x1]
    c = g[y1][:, x0]
    d = g[y1][:, x1]
    return (a * (1 - tx) + b * tx) * (1 - ty)[:, None] + (c * (1 - tx) + d * tx) * ty[:, None]


def fbm(h, w, fx, fy, seed, octv=6, gain=0.5):
    s = np.zeros((h, w), np.float32)
    a = 1
    t = 0
    for o in range(octv):
        s += a * vnoise(h, w, fx * 2**o, fy * 2**o, seed + o * 17)
        t += a
        a *= gain
    return s / t


def warp(img, dx, dy):
    h, w = img.shape[:2]
    yy, xx = np.mgrid[0:h, 0:w].astype(np.float32)
    return cv2.remap(img, (xx + dx) % w, (yy + dy) % h, cv2.INTER_LINEAR, borderMode=cv2.BORDER_WRAP)


def sm(a, b, x):
    t = np.clip((x - a) / (b - a), 0, 1)
    return t * t * (3 - 2 * t)


def mix(a, b, t):
    return a + (b - a) * t[..., None] if np.ndim(a) != 2 else a + (b - a) * t


def hexc(s):
    s = s.lstrip("#")
    return np.array([int(s[i : i + 2], 16) / 255 for i in (0, 2, 4)], np.float32)


def save(name, img, q=None):
    a = np.clip(img, 0, 1)
    a = (a * 255 + 0.5).astype(np.uint8)
    if a.ndim == 3:
        a = cv2.cvtColor(a, cv2.COLOR_RGBA2BGRA if a.shape[2] == 4 else cv2.COLOR_RGB2BGR)
    cv2.imwrite(os.path.join(OUT, f"{name}.png"), a)
    print(name, a.shape)


# ---------- carving: stroke stamps ----------
class Carve:
    def __init__(s, w, h):
        s.w, s.h = w, h
        s.z = np.zeros((h, w), np.float32)
        s.m = np.zeros((h, w), np.float32)

    def stroke(s, pts, wid, hgt, prof="leaf", k=0.0):
        """pts (n,2) px; wid(n) half width px; hgt(n) px; nearest-segment distance raster"""
        pts = np.asarray(pts, np.float32)
        wid = np.broadcast_to(np.asarray(wid, np.float32), (len(pts),))
        hgt = np.broadcast_to(np.asarray(hgt, np.float32), (len(pts),))
        pad = wid.max() + 3
        x0, y0 = np.floor(pts.min(0) - pad).astype(int)
        x1, y1 = np.ceil(pts.max(0) + pad).astype(int)
        x0 = max(x0, 0)
        y0 = max(y0, 0)
        x1 = min(x1, s.w)
        y1 = min(y1, s.h)
        if x1 <= x0 or y1 <= y0:
            return
        yy, xx = np.mgrid[y0:y1, x0:x1].astype(np.float32)
        best = np.full(xx.shape, 1e9, np.float32)
        bt = np.zeros_like(best)
        side = np.zeros_like(best)
        for i in range(len(pts) - 1):
            a = pts[i]
            d = pts[i + 1] - a
            L = float(d @ d) + 1e-9
            t = np.clip(((xx - a[0]) * d[0] + (yy - a[1]) * d[1]) / L, 0, 1)
            ex = xx - a[0] - t * d[0]
            ey = yy - a[1] - t * d[1]
            q = ex * ex + ey * ey
            u = q < best
            best[u] = q[u]
            bt[u] = i + t[u]
            side[u] = np.sign(ex * d[1] - ey * d[0])[u]
        i = np.arange(len(pts))
        r = np.sqrt(best)
        W = np.interp(bt, i, wid)
        H = np.interp(bt, i, hgt)
        n = np.clip(r / np.maximum(W, 0.01), 0, 1)
        if prof == "leaf":  # cupped leaf with a raised mid-vein and edge roll
            z = H * (
                np.sqrt(np.clip(1 - n**2.6, 0, 1)) * (0.72 + 0.28 * np.abs(np.cos(n * 3.0)))
                + 0.18 * np.exp(-((n * 7) ** 2))
            )
        elif prof == "tube":
            z = H * np.sqrt(np.clip(1 - n * n, 0, 1))
        elif prof == "channel":
            z = H * np.sqrt(np.clip(1 - n**4, 0, 1)) * (0.62 + 0.38 * sm(0.25, 0.7, n))
        else:
            z = H * (1 - n)
        z[r > W] = 0
        Z = s.z[y0:y1, x0:x1]
        np.maximum(Z, z, out=Z)
        M = s.m[y0:y1, x0:x1]
        np.maximum(M, np.clip(W - r + 0.5, 0, 1), out=M)

    def leaf(s, x, y, ang, L, W, curl=0, H=20, lobes=4, n=26):
        t = np.linspace(0, 1, n)
        th = ang + curl * t**1.4
        st = L / (n - 1)
        c = np.stack([x + np.cumsum(np.cos(th)) * st, y + np.cumsum(np.sin(th)) * st], 1)
        w = W * np.sin(np.pi * np.clip(t, 0.02, 0.985) ** 0.62) * (0.78 + 0.22 * np.abs(np.sin(lobes * np.pi * t)))
        h = H * (0.55 + 0.45 * np.sin(np.pi * t)) + H * 0.35 * t
        s.stroke(c, np.maximum(w, 0.6), h)
        for i in range(4, n - 5, 5):  # side lobes give the acanthus its serration
            for sg in (-1, 1):
                a = th[i] + sg * 1.0
                long = w[i] * 1.35
                q = np.linspace(0, 1, 7)
                bend = a - sg * q * 0.5
                s.stroke(
                    np.stack([c[i, 0] + np.cos(bend) * long * q, c[i, 1] + np.sin(bend) * long * q], 1),
                    np.maximum(long * 0.40 * np.sin(np.pi * np.clip(q**1.25, 0.05, 0.93)), 0.8),
                    h[i] * 0.90,
                )
        return c[-1], th[-1]

    def scroll(s, x, y, ang, R, turns, hand, W, H=22, leaves=5, L=None):
        """acanthus volute: starts at x,y heading ang, winds inward"""
        n = int(46 * turns) + 12
        t = np.linspace(0, 1, n)
        r = R * (1 - t) ** 1.15 + R * 0.07
        dth = np.full(n, 2 * np.pi * turns / n)
        th = ang + hand * np.cumsum(dth)
        step = r * dth
        c = np.stack([x + np.cumsum(np.cos(th) * step), y + np.cumsum(np.sin(th) * step)], 1)
        s.stroke(c, W * (1 - 0.55 * t), H * (1 - 0.15 * t), "channel")
        e = c[-1]
        s.stroke(np.array([e, e + 0.1]), W * 1.25, H * 1.25, "tube")
        for k in range(leaves):
            i = int((0.04 + 0.62 * k / max(leaves, 1)) * n)
            size = (L or R * 0.75) * (1 - 0.5 * k / leaves)
            s.leaf(c[i, 0], c[i, 1], th[i] - hand * 0.55, size, size * 0.24, -hand * 0.9 + hand * 1.5, H * 0.92, 3)
        return c, th

    def rosette(s, x, y, R, n=6, H=26):
        for k in range(n):
            s.leaf(x, y, 2 * np.pi * k / n + 0.3, R, R * 0.36, 0.25, H * 0.8, 2, 14)
        for k in range(n):
            s.leaf(x, y, 2 * np.pi * (k + 0.5) / n + 0.3, R * 0.62, R * 0.26, 0.2, H, 2, 12)
        s.stroke(np.array([[x, y], [x + 0.1, y]]), R * 0.2, H * 1.3, "tube")

    def shell(s, x, y, R, a0, a1, n=9, H=26):
        for k in range(n):
            a = a0 + (a1 - a0) * (k + 0.5) / n
            q = np.linspace(0.12, 1, 12)
            f = 1 - 0.10 * abs(2 * (k + 0.5) / n - 1)
            s.stroke(
                np.stack([x + np.cos(a) * R * q * f, y + np.sin(a) * R * q * f], 1),
                R * abs(a1 - a0) / n * 0.52 * q * 1.0,
                H * (0.55 + 0.45 * q),
                "tube",
            )
        s.stroke(np.array([[x, y], [x + 0.1, y]]), R * 0.17, H * 1.2, "tube")

    def bead(s, x, y, r, H):
        s.stroke(np.array([[x, y], [x + 0.1, y]]), r, H, "tube")

    def mirror(s):
        s.z = np.maximum(s.z, s.z[:, ::-1])
        s.m = np.maximum(s.m, s.m[:, ::-1])


def panel():  # tapered estipite panel, 512x2048
    c = Carve(512, 2048)
    cx = 256
    c.shell(cx, 150, 150, -np.pi * 0.95, -np.pi * 0.05, 9, 34)
    for k in range(6):
        yy = 300 + k * 285
        s = 1 - 0.105 * k
        c.scroll(cx + 14 * s, yy + 190 * s, -np.pi * 0.42, 118 * s, 1.15, 1, 17 * s, 24, 4, 120 * s)
        c.leaf(cx, yy + 215 * s, -np.pi / 2 - 0.05, 200 * s, 40 * s, 0.0, 30, 5)
        c.leaf(cx + 10, yy + 120 * s, -0.35, 150 * s, 30 * s, -0.9, 22, 4)
        c.rosette(cx, yy + 226 * s, 52 * s, 6, 34)
        c.leaf(cx + 30 * s, yy + 235 * s, 0.55, 150 * s, 30 * s, -0.8, 24, 4)
        c.leaf(cx + 95 * s, yy + 30 * s, -1.2, 110 * s, 24 * s, 0.8, 22, 3)
        c.shell(cx, yy + 18 * s, 46 * s, -np.pi * 0.95, -np.pi * 0.05, 7, 30)
        for b in range(3):
            c.bead(cx, yy + (262 + b * 22) * s, (10 - b * 1.8) * s, 20)
    c.mirror()
    return c


def frieze(w=1536, h=256, n=6):  # running rinceau, tiles in x
    c = Carve(w * 3, h)
    T = w / n
    t = np.linspace(0, 3 * w, 1400)
    c.stroke(np.stack([t, h / 2 + np.sin(t / T * np.pi) * h * 0.33], 1), 8, 20, "channel")
    for k in range(-1, 3 * n + 1):
        x = k * T
        hd = 1 if k % 2 == 0 else -1
        a = np.linspace(0, 1, 60)
        th = hd * (np.pi * 0.5) + hd * a * np.pi * 2.5
        r = h * 0.30 * (1 - a) ** 0.8 + h * 0.05
        c.stroke(
            np.stack([x + T * 0.5 - np.cos(th * hd) * 0 + np.cos(th) * r, h / 2 - hd * h * 0.03 + np.sin(th) * r], 1),
            8 * (1 - 0.4 * a),
            24,
            "channel",
        )
        c.rosette(x + T * 0.5, h / 2 - hd * h * 0.03, h * 0.15, 6, 32)
        for j, (da, l) in enumerate([(0.5, 0.34), (1.5, 0.30), (2.6, 0.28), (3.7, 0.26)]):
            q = hd * (np.pi * 0.5) + hd * da
            c.leaf(
                x + T * 0.5 + np.cos(q) * h * 0.27,
                h / 2 - hd * h * 0.03 + np.sin(q) * h * 0.27,
                q + hd * 0.9,
                h * l,
                h * 0.075,
                hd * 0.9,
                20,
                4,
            )
        c.leaf(x + T * 0.98, h / 2, -hd * 0.9, h * 0.44, h * 0.09, hd * 1.1, 22, 4)
        c.leaf(x + T * 0.02, h / 2, np.pi - hd * 0.9, h * 0.40, h * 0.08, hd * 1.1, 20, 4)
    o = Carve(w, h)
    o.z = c.z[:, w : 2 * w]
    o.m = c.m[:, w : 2 * w]
    return o


def cartouche(S=1024):  # crowned cartouche with garlands
    c = Carve(S, S)
    cx = S / 2
    t = np.linspace(-np.pi / 2, np.pi / 2, 60)
    ox = cx + np.cos(t) * 190
    oy = 520 + np.sin(t) * 235
    c.stroke(np.stack([ox, oy], 1), 30, 44, "channel")
    c.stroke(np.stack([cx + np.cos(t) * 148, 520 + np.sin(t) * 190], 1), 9, 30, "tube")
    yy, xx = np.mgrid[0:S, 0:S]
    e = ((xx - cx) / 150) ** 2 + ((yy - 520) / 195) ** 2
    dome = np.sqrt(np.clip(1 - e, 0, 1)) * 26 + 8
    c.z = np.where(e < 1, np.maximum(c.z, dome), c.z)
    c.m = np.where(e < 1, 1, c.m)
    c.scroll(cx + 40, 300, -0.35, 120, 1.4, 1, 26, 46, 5, 150)
    c.scroll(cx + 190, 430, -0.5, 105, 1.5, 1, 24, 40, 5, 170)
    c.scroll(cx + 175, 650, 0.9, 120, 1.5, -1, 26, 42, 5, 170)
    c.scroll(cx + 60, 770, 0.35, 95, 1.4, -1, 20, 38, 4, 130)
    c.leaf(cx + 30, 790, 1.15, 190, 44, -0.7, 36, 5)
    c.leaf(cx, 770, np.pi / 2, 210, 48, 0, 44, 5)
    c.leaf(cx + 230, 380, -0.9, 220, 48, 1.2, 34, 5)
    c.leaf(cx + 260, 600, 0.2, 210, 46, -1.3, 34, 5)
    c.leaf(cx + 230, 720, 0.9, 200, 44, -1.2, 32, 5)
    c.shell(cx, 560, 120, -np.pi * 0.92, -np.pi * 0.08, 9, 46)
    for k in range(5):  # crown
        a = -np.pi / 2 + (k - 2) * 0.34
        c.leaf(cx + (k - 2) * 36, 250, a, 150 - abs(k - 2) * 18, 24, (k - 2) * 0.12, 46, 3)
        c.bead(
            cx + (k - 2) * 36 + np.cos(a) * (150 - abs(k - 2) * 18), 250 + np.sin(a) * (150 - abs(k - 2) * 18), 15, 44
        )
    c.stroke(np.array([[cx - 105, 262], [cx + 105, 262]]), 20, 46, "channel")
    for k in range(7):
        c.bead(cx - 90 + k * 30, 262, 9, 58)
    q = np.linspace(0, 1, 16)  # hanging garland
    for i in range(15):
        gx = cx + 330 + 60 * np.sin(q[i] * 2.2)
        gy = 470 + q[i] * 430
        c.rosette(gx, gy, 44 - 14 * abs(q[i] - 0.4), 5, 34)
        c.leaf(gx, gy, 0.3 + i, 70, 16, 0.6, 24, 3)
        c.leaf(gx, gy, np.pi - 0.3 + i, 70, 16, -0.6, 24, 3)
    c.mirror()
    return c


def crest(w=1024, h=384):  # low bookcase crest
    c = Carve(w, h)
    cx = w / 2
    b = h - 120
    c.shell(cx, b - 60, 150, -np.pi, 0, 11, 44)
    c.scroll(cx + 60, b - 20, -0.25, 88, 1.5, 1, 20, 38, 4, 130)
    c.scroll(cx + 240, b - 6, -0.35, 66, 1.5, 1, 16, 32, 4, 110)
    c.leaf(cx + 130, b - 40, -0.9, 150, 34, 1.1, 32, 5)
    c.leaf(cx + 300, b - 20, -0.55, 140, 28, 0.7, 28, 4)
    c.leaf(cx + 390, b - 8, -0.15, 110, 20, 0.25, 22, 4)
    c.stroke(np.array([[cx - 470, b + 14], [cx + 470, b + 14]]), 13, 26, "channel")
    c.mirror()
    return c


def strip(kind, w=1536, h=128):
    c = Carve(w, h)
    if kind == "egg":
        n = 12
        T = w / n
        for k in range(-1, n + 1):
            x = (k + 0.5) * T
            t = np.linspace(-0.15 * np.pi, 1.15 * np.pi, 30)
            c.stroke(np.stack([x + np.cos(t) * T * 0.38, h * 0.40 + np.sin(t) * h * 0.44], 1), 5.5, 22, "tube")
            c.stroke(np.array([[x, h * 0.30], [x, h * 0.52]]), [T * 0.24, T * 0.19], 34, "tube")
            c.leaf(x + T / 2, h * 0.08, np.pi / 2, h * 0.86, 9, 0, 20, 2, 12)
    if kind == "guil":
        n = 16
        T = w / n
        t = np.linspace(-T, w + T, 1200)
        for ph in (0, np.pi):
            c.stroke(np.stack([t, h / 2 + np.sin(t / T * np.pi + ph) * h * 0.30], 1), 9, 24, "channel")
        for k in range(n + 1):
            c.rosette((k + 0.5) * T, h / 2, h * 0.17, 6, 26)
    if kind == "leaf":
        n = 16
        T = w / n
        for k in range(-1, n + 1):
            c.leaf((k + 0.5) * T, h * 0.98, -np.pi / 2, h * 0.93, T * 0.36, 0, 28, 5, 22)
        for k in range(-1, n + 2):
            c.leaf(k * T, h * 0.98, -np.pi / 2, h * 0.72, T * 0.2, 0, 16, 3, 16)
    if kind == "bead":
        n = 8
        T = w / n
        for k in range(n):
            c.bead((k + 0.5) * T, h / 2, T * 0.42, 24)
    return c


def nrm(z, s=1.0):
    z = gaussian_filter(z, 0.7)
    gy, gx = np.gradient(z)
    n = np.stack([-gx * s, gy * s, np.ones_like(z)], -1)
    return n / np.linalg.norm(n, axis=-1, keepdims=True)


def ornament():
    A = np.zeros((2048, 2048, 4), np.float32)
    hmap = np.zeros((2048, 2048), np.float32)
    mask = np.zeros_like(hmap)

    def put(c, x, y):
        hmap[y : y + c.h, x : x + c.w] = c.z
        mask[y : y + c.h, x : x + c.w] = c.m

    ct = cartouche()
    cr = crest()
    np.savez_compressed(os.path.join(OUT, "relief.npz"), cart=ct.z, cartm=ct.m, crest=cr.z, crestm=cr.m)
    put(panel(), 0, 0)
    put(ct, 512, 0)
    put(cr, 512, 1024)  # 1024x384
    put(frieze(), 512, 1408)
    put(strip("egg"), 512, 1664)
    put(strip("guil"), 512, 1792)
    put(strip("leaf"), 512, 1920)
    bd = strip("bead", 512, 64)
    put(bd, 1536, 0)
    sq = Carve(512, 512)
    sq.rosette(256, 256, 215, 8, 60)
    for k in range(4):
        sq.scroll(
            256 + np.cos(k * np.pi / 2 + 0.78) * 200,
            256 + np.sin(k * np.pi / 2 + 0.78) * 200,
            k * np.pi / 2,
            34,
            1.3,
            1,
            9,
            20,
            2,
            60,
        )
    put(sq, 1536, 128)
    n = nrm(hmap, 0.55)
    cav = np.clip(0.5 + (hmap - gaussian_filter(hmap, 9)) / 26, 0, 1)
    A[..., 0:2] = n[..., :2] * 0.5 + 0.5
    A[..., 2] = cav
    A[..., 3] = mask
    save("orn", A)
    # preview
    L = np.array([-0.5, 0.6, 0.62])
    d = np.clip((n * L).sum(-1), 0, 1)
    save(
        "orn_preview",
        (d * 0.8 + 0.1)[..., None]
        * hexc("#e2b661")
        * (cav[..., None] * 0.9 + 0.25)
        * np.where(mask > 0, 1, 0.25)[..., None],
    )


# ---------- tiling materials: rgb albedo + a gloss ----------
def walnut():  # dark carved walnut, grain runs along v
    H = W = 1024
    g = fbm(H, W, 5, 1, 3, 5)
    w = fbm(H, W, 3, 2, 9, 4)
    base = warp(np.repeat(vnoise(1, W, 26, 1, 5), H, 0), (g - 0.5) * 190, 0 * g)
    ring = np.sin((base * 9 + w * 7) * np.pi) * 0.5 + 0.5
    fine = fbm(H, W, 170, 3, 21, 3)
    pore = fbm(H, W, 260, 7, 33, 2)
    c = mix(hexc("#23130b"), hexc("#54301a"), sm(0.1, 0.95, ring * 0.65 + fine * 0.35))
    c = mix(c, hexc("#6e4222")[None, None] * np.ones_like(c), (sm(0.62, 0.95, w) * 0.35))
    c *= (1 - 0.55 * sm(0.62, 0.78, pore))[..., None]
    gl = 0.62 + 0.18 * (ring - 0.5) - 0.35 * sm(0.62, 0.78, pore) + 0.12 * (fbm(H, W, 4, 4, 77, 4) - 0.5)
    save("wood", np.dstack([c, gl]))


def stone(H, W, s, a, b, vein, sc=3, vs=1.0):
    n = fbm(H, W, sc, sc, s, 6)
    q = fbm(H, W, sc, sc, s + 5, 6)
    r = fbm(H, W, sc, sc, s + 11, 6)
    m = warp(n, (q - 0.5) * 300, (r - 0.5) * 300)
    v = 1 - np.abs(warp(fbm(H, W, sc, sc, s + 23, 6), (r - 0.5) * 420, (q - 0.5) * 420) - 0.5) * 2
    v2 = 1 - np.abs(warp(fbm(H, W, sc * 2, sc * 2, s + 31, 5), (q - 0.5) * 260, (n - 0.5) * 260) - 0.5) * 2
    c = mix(hexc(a), hexc(b), sm(0.3, 0.7, m))
    return mix(
        c, np.ones_like(c) * hexc(vein), np.clip(sm(0.93, 0.995, v) * 0.75 + sm(0.95, 1, v2) * 0.35, 0, 1) * vs
    )


def marble():
    c = stone(1024, 1024, 40, "#cfc4b0", "#b3a48b", "#7d6a4f")
    save("marble", np.dstack([c, np.full((1024, 1024), 0.7, np.float32)]))


def floor():  # 9.6 x 9.9 m inlaid room floor: interlaced rings, scrolls, border
    N = 3072
    yy, xx = np.mgrid[0:N, 0:N].astype(np.float32)
    u = (xx / N - 0.5) * 9.6
    v = (yy / N - 0.5) * 9.9
    cream = stone(N, N, 101, "#c9bba0", "#ab9a7c", "#75634a", 5)
    dark = stone(N, N, 131, "#3a342e", "#241f1b", "#8d7d66", 5)
    och = stone(N, N, 161, "#8f6a3d", "#73502c", "#c7a878", 6)
    grn = stone(N, N, 191, "#3c4a45", "#26332f", "#93a294", 5)
    rose = stone(N, N, 211, "#7b4a3c", "#5c3329", "#b98d78", 6)

    def aa(d, w=0.0035):
        return np.clip(0.5 - d / w, 0, 1)

    def band(d, r, w):
        return aa(np.abs(d - r) - w / 2)

    img = cream.copy()
    r = np.hypot(u, v)
    th = np.arctan2(v, u)

    def lay(m, c):
        nonlocal img
        img = img + (c - img) * m[..., None]

    # field of overlapping circles, the film floor's great swirls
    for cx, cy, R in (
        [(sx * 2.55, sy * 2.75, 1.95) for sx in (-1, 1) for sy in (-1, 1)]
        + [(0, sy * 3.35, 1.05) for sy in (-1, 1)]
        + [(sx * 3.45, 0, 1.02) for sx in (-1, 1)]
    ):
        d = np.hypot(u - cx, v - cy)
        a = np.arctan2(v - cy, u - cx)
        inside = aa(d - R)
        lay(inside, cream)
        lay(band(d, R - 0.10, 0.20), dark)
        lay(band(d, R - 0.24, 0.035), och)
        # swirl blades
        k = 8 if R > 1.5 else 6
        ph = (a * k / (2 * np.pi) + np.log(np.maximum(d, 0.05)) * 1.15 * (1 if cx * cy >= 0 else -1)) % 1
        lay(
            aa(d - (R - 0.36)) * aa((np.abs(ph - 0.5) - 0.25) * d * 2 * np.pi / k, 0.006),
            np.where(
                (((a * k / (2 * np.pi) + np.log(np.maximum(d, 0.05)) * 1.15 * (1 if cx * cy >= 0 else -1)) // 1) % 2)[
                    ..., None
                ]
                > 0,
                grn,
                rose,
            )
            * 0.0
            + dark,
        )
        lay(band(d, R * 0.34, 0.05), och)
        lay(aa(d - R * 0.31), grn)
        s = np.abs(np.cos(a * 4)) * R * 0.29
        lay(aa(d - s * 0.95), cream)
        lay(aa(d - R * 0.07), och)
    R = 1.72
    lay(aa(r - R - 0.12), cream)
    lay(aa(r - R), dark)
    lay(band(r, R - 0.09, 0.05), och)
    lay(aa(r - R + 0.2), cream)
    for k, (R0, c1) in enumerate([(1.48, och), (1.32, dark)]):  # compass rose
        n = 16 if k == 0 else 8
        a = (th * n / (2 * np.pi)) % 1
        tip = R0 * (1 - np.abs(a - 0.5) * 2) * 1.0 + R0 * 0.38 * np.abs(a - 0.5) * 2
        half = a > 0.5
        lay(aa(r - tip), np.where(half[..., None], c1, cream * 0.86 if k else dark))
    lay(band(r, 0.50, 0.05), och)
    lay(aa(r - 0.47), grn)
    a = (th * 8 / (2 * np.pi)) % 1
    lay(aa(r - (0.42 * (1 - np.abs(a - 0.5) * 2) + 0.16 * np.abs(a - 0.5) * 2)), cream)
    lay(aa(r - 0.10), rose)
    eu = 4.8 - np.abs(u)
    ev = 4.95 - np.abs(v)
    e = np.minimum(eu, ev)  # border under the cases
    lay(aa(0.0 + (e - 0.78)), dark)
    lay(band(e, 0.70, 0.03), och)
    lay(band(e, 0.52, 0.20) * aa(np.abs(((np.where(eu < ev, v, u)) / 0.24) % 1 - 0.5) - 0.42, 0.02), cream)
    joint = np.minimum(np.abs((u / 1.2 + 0.5) % 1 - 0.5) * 1.2, np.abs((v / 1.2375 + 0.5) % 1 - 0.5) * 1.2375)
    img = img * (1 - 0.45 * aa(joint - 0.0018, 0.003))[..., None]
    wear = fbm(N, N, 6, 6, 7, 6)
    img *= (0.80 + 0.4 * wear)[..., None]
    gl = 0.80 - 0.35 * sm(0.45, 0.8, fbm(N, N, 9, 9, 71, 6)) - 0.4 * aa(joint - 0.002, 0.004)
    save("floor", np.dstack([img, gl]))


def kuwahara(img, r):  # painterly brush filter
    f = img.astype(np.float32)
    m = []
    v = []
    k = np.ones((r + 1, r + 1), np.float32) / (r + 1) ** 2
    for ax in ((0, 0), (r, 0), (0, r), (r, r)):
        a = cv2.filter2D(f, -1, k, anchor=ax, borderType=cv2.BORDER_REFLECT)
        b = cv2.filter2D(f * f, -1, k, anchor=ax, borderType=cv2.BORDER_REFLECT)
        m.append(a)
        v.append((b - a * a).sum(-1))
    i = np.argmin(np.stack(v), 0)
    return np.take_along_axis(np.stack(m), i[None, ..., None], 0)[0]


def ceiling():  # celestial ceiling: ultramarine night, tiepolo cloud, gilded constellations
    N = 2048
    n = fbm(N, N, 3, 3, 301, 7)
    a = fbm(N, N, 3, 3, 317, 6)
    b = fbm(N, N, 3, 3, 331, 6)
    cl = warp(n, (a - 0.5) * 620, (b - 0.5) * 620)
    cl2 = warp(fbm(N, N, 5, 5, 351, 6), (b - 0.5) * 420, (a - 0.5) * 420)
    yy, xx = np.mgrid[0:N, 0:N].astype(np.float32) / N - 0.5
    r = np.hypot(xx, yy)
    edge = sm(0.24, 0.62, r + (a - 0.5) * 0.25)
    c = mix(hexc("#10264a"), hexc("#2d5f86"), sm(0.25, 0.75, b))
    c = mix(c, np.ones_like(c) * hexc("#0a1730"), sm(0.35, 0, r) * 0.55)
    cm = sm(0.50, 0.72, cl * 0.75 + edge * 0.26)
    lit = np.clip(0.5 + (cl - np.roll(np.roll(cl, 26, 0), 18, 1)) * 5, 0, 1)
    cloud = mix(hexc("#5a3a33"), hexc("#c99a6b"), lit)
    cloud = mix(cloud, np.ones_like(c) * hexc("#efd9b0"), sm(0.72, 1, lit) * 0.8)
    cloud = mix(cloud, np.ones_like(c) * hexc("#7c4a44"), sm(0.5, 0.8, cl2) * 0.45)
    c = mix(c, cloud, cm * 0.9)
    c = kuwahara(c, 9)
    c = kuwahara(c, 5)
    c += (fbm(N, N, 260, 60, 9, 2) - 0.5)[..., None] * 0.05
    gold = np.zeros((N * 2, N * 2), np.uint8)

    def P(x, y):
        return int((x + 0.5) * 2 * N * 16), int((y + 0.5) * 2 * N * 16)

    def L(p, q, w=3):
        cv2.line(gold, P(*p), P(*q), 255, w, cv2.LINE_AA, 4)

    for R, w in ((0.405, 7), (0.392, 3), (0.30, 4), (0.293, 2), (0.16, 3)):
        cv2.circle(gold, P(0, 0), int(R * 2 * N * 16), 255, w, cv2.LINE_AA, 4)
    for k in range(72):
        t = k / 72 * 2 * np.pi
        q = 0.392 if k % 6 else 0.372
        L((np.cos(t) * q, np.sin(t) * q), (np.cos(t) * 0.405, np.sin(t) * 0.405), 3 if k % 6 else 6)
    for k in range(12):
        t = (k + 0.5) / 12 * 2 * np.pi
        L((np.cos(t) * 0.16, np.sin(t) * 0.16), (np.cos(t) * 0.293, np.sin(t) * 0.293), 2)
    for ox, oy, R in ((0.07, 0.05, 0.235), (-0.05, -0.06, 0.21)):
        cv2.ellipse(
            gold,
            P(ox, oy),
            (int(R * 2 * N * 16), int(R * 0.62 * 2 * N * 16)),
            32 if ox > 0 else -40,
            0,
            360,
            255,
            3,
            cv2.LINE_AA,
            4,
        )
    CON = {
        "ursa": (
            [(0, 0), (0.9, 0.25), (1.6, 0.55), (2.4, 0.9), (2.55, 1.75), (3.9, 1.65), (4.1, 0.75)],
            [(0, 1), (1, 2), (2, 3), (3, 4), (4, 5), (5, 6), (6, 3)],
        ),
        "orion": (
            [(0, 0), (1.7, 0.2), (0.65, 1.7), (0.95, 1.62), (1.25, 1.54), (0.35, 3.2), (1.9, 3.0), (0.9, -0.7)],
            [(0, 2), (1, 4), (2, 3), (3, 4), (2, 5), (4, 6), (0, 7), (7, 1), (0, 1), (5, 6)],
        ),
        "cyg": (
            [(0, 0), (1.1, 1), (2.3, 2.1), (3.5, 3.2), (0.2, 2.1), (2.1, -0.2), (-0.6, 2.9)],
            [(0, 1), (1, 2), (2, 3), (1, 4), (1, 5), (4, 6)],
        ),
        "leo": (
            [(0, 0), (0.4, -0.9), (1.1, -1.3), (1.6, -0.9), (0.9, -0.5), (3, -0.3), (4, 0.4), (3.1, 0.7)],
            [(0, 4), (4, 1), (1, 2), (2, 3), (4, 5), (5, 6), (6, 7), (7, 5), (0, 7)],
        ),
        "cas": ([(0, 0), (0.8, 1), (1.6, 0.4), (2.5, 1.2), (3.2, 0.2)], [(0, 1), (1, 2), (2, 3), (3, 4)]),
        "sco": (
            [
                (0, 0),
                (0.4, 0.9),
                (1, 1.6),
                (1.5, 2.6),
                (1.7, 3.6),
                (2.5, 4.1),
                (3.3, 3.6),
                (3.2, 2.9),
                (-0.6, -0.5),
                (-0.7, 0.4),
            ],
            [(0, 1), (1, 2), (2, 3), (3, 4), (4, 5), (5, 6), (6, 7), (0, 8), (0, 9)],
        ),
        "lyr": ([(0, 0), (0.5, 0.6), (1.1, 2), (0.4, 2.2), (-0.1, 0.8)], [(0, 1), (1, 2), (2, 3), (3, 4), (4, 1)]),
    }
    stars = []
    for i, (nm, ox, oy, sc, rot) in enumerate(
        [
            ("ursa", -0.13, -0.27, 0.044, 0.3),
            ("orion", 0.16, 0.02, 0.045, 0.35),
            ("cyg", -0.27, 0.06, 0.042, -0.3),
            ("leo", 0.07, -0.21, 0.040, 0.5),
            ("cas", -0.10, 0.23, 0.044, -0.2),
            ("sco", 0.20, 0.22, 0.034, -0.9),
            ("lyr", -0.03, -0.03, 0.045, 0.2),
            ("cas", -0.42, -0.36, 0.04, 0.8),
            ("leo", 0.30, -0.40, 0.04, 0.1),
            ("cyg", 0.38, 0.36, 0.036, 0.4),
            ("ursa", -0.44, 0.38, 0.036, -0.4),
        ]
    ):
        p, e = CON[nm]
        p = [
            (ox + (x * np.cos(rot) - y * np.sin(rot)) * sc, oy + (x * np.sin(rot) + y * np.cos(rot)) * sc)
            for x, y in p
        ]
        for q in e:
            L(p[q[0]], p[q[1]], 2)
        stars += [(x, y, 9 if j % 3 else 13) for j, (x, y) in enumerate(p)]
    R2 = np.random.default_rng(5)
    stars += [
        (x, y, s)
        for x, y, s in zip(R2.uniform(-0.5, 0.5, 420), R2.uniform(-0.5, 0.5, 420), R2.choice([3, 3, 3, 4, 5, 7], 420))
    ]
    for x, y, s in stars:
        t = np.arange(16) * np.pi / 8 + 0.2
        rr = np.where(np.arange(16) % 2 == 0, s * 1.5, s * 0.45)
        rr[::4] *= 1.5
        cv2.fillPoly(
            gold,
            [
                np.stack([(x + 0.5) * 2 * N + np.cos(t) * rr, (y + 0.5) * 2 * N + np.sin(t) * rr], 1)
                .round()
                .astype(np.int32)
            ],
            255,
            cv2.LINE_AA,
        )
    g = cv2.resize(gold, (N, N), interpolation=cv2.INTER_AREA).astype(np.float32) / 255
    g *= 0.55 + 0.6 * fbm(N, N, 30, 30, 91, 4)
    c = c * (1 - g[..., None] * 0.85) + hexc("#e0ac4c") * g[..., None] * 0.95
    cr = 1 - np.abs(warp(fbm(N, N, 40, 40, 411, 3), (a - 0.5) * 50, (b - 0.5) * 50) - 0.5) * 2
    c *= (1 - 0.22 * sm(0.975, 1, cr))[..., None]
    c *= (0.78 + 0.42 * fbm(N, N, 4, 4, 421, 6))[..., None]
    save("fresco", np.dstack([c, np.clip(g, 0, 1)]))


def chart():  # blue + gilt astronomical panel over the fire
    N = 1024
    a = fbm(N, N, 4, 4, 501, 6)
    b = fbm(N, N, 4, 4, 511, 6)
    c = mix(hexc("#0d2350"), hexc("#1f4d86"), sm(0.3, 0.7, warp(a, (b - 0.5) * 200, (a - 0.5) * 200)))
    c = kuwahara(c, 5)
    g = np.zeros((N * 2, N * 2), np.uint8)
    C = (N, N)
    for R, w in ((820, 10), (790, 4), (640, 8), (610, 3), (430, 6), (250, 5), (236, 2)):
        cv2.circle(g, C, R, 255, w, cv2.LINE_AA)
    for k in range(120):
        t = k * np.pi / 60
        q = (790, 820) if k % 5 else (745, 820)
        cv2.line(
            g,
            tuple(int(N + np.cos(t) * v) for v in (q[0],)) + (int(N + np.sin(t) * q[0]),),
            (int(N + np.cos(t) * q[1]), int(N + np.sin(t) * q[1])),
            255,
            3 if k % 5 else 7,
            cv2.LINE_AA,
        )
    for k in range(12):
        t = k * np.pi / 6
        cv2.line(
            g,
            (int(N + np.cos(t) * 250), int(N + np.sin(t) * 250)),
            (int(N + np.cos(t) * 610), int(N + np.sin(t) * 610)),
            255,
            3,
            cv2.LINE_AA,
        )
        cv2.circle(g, (int(N + np.cos(t + 0.26) * 525), int(N + np.sin(t + 0.26) * 525)), 46, 255, 4, cv2.LINE_AA)
        cv2.circle(
            g,
            (int(N + np.cos(t + 0.26) * 525), int(N + np.sin(t + 0.26) * 525)),
            16 if k % 2 else 24,
            255,
            -1,
            cv2.LINE_AA,
        )
    for ox, oy, R in ((120, 60, 470), (-90, -120, 430)):
        cv2.ellipse(g, (N + ox, N + oy), (R, int(R * 0.6)), 30 if ox > 0 else -45, 0, 360, 255, 4, cv2.LINE_AA)
    for k in range(24):
        t = k * np.pi / 12
        r2 = 226 if k % 2 else 150
        cv2.line(g, C, (int(N + np.cos(t) * r2), int(N + np.sin(t) * r2)), 255, 9 if k % 2 == 0 else 5, cv2.LINE_AA)
    cv2.circle(g, C, 90, 255, -1, cv2.LINE_AA)
    for x, y, s in zip(rng.integers(0, 2 * N, 300), rng.integers(0, 2 * N, 300), rng.integers(2, 7, 300)):
        cv2.circle(g, (int(x), int(y)), int(s), 255, -1, cv2.LINE_AA)
    g = (
        cv2.resize(g, (N, N), interpolation=cv2.INTER_AREA).astype(np.float32)
        / 255
        * (0.6 + 0.5 * fbm(N, N, 20, 20, 3, 4))
    )
    c = c * (1 - g[..., None]) + hexc("#d9a648") * g[..., None]
    save("panel", np.dstack([c, g]))


def build(folder):
    """Write every texture, and the carving heights the model is cut from."""
    global OUT
    OUT = folder
    for make in (ornament, walnut, marble, floor, ceiling, chart):
        make()
