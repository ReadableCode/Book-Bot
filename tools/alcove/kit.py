"""Modelling kit for the shelves room.

Every surface is a rectangular grid patch, so each one gets its own
rectangle in the lightmap and nothing needs unwrapping. Units are metres,
y is up, and a Frame's local z points out into the room.
"""

import numpy as np
from scipy.ndimage import gaussian_filter, maximum_filter

MATERIALS = ["wood", "orn", "gold", "marble", "floor", "fresco", "panel", "plain", "leather", "brick", "cloth",
             "mirror"]

# where a patch belongs: always there, or one of the two fillings of a bay
SHELL, SHELVES, PANELLING, PROBE = 0, 1, 2, 3

# pictures in the ornament atlas (textures.py), as x, y, width, height in pixels
ATLAS = 2048
CARTOUCHE = (512, 0, 1024, 1024)
CREST = (512, 1024, 1024, 384)
PILASTER = (0, 60, 512, 1920)
ROSETTE = (1536, 128, 512, 512)
SCROLL = (512, 1408, 768, 256)
STRIPS = {"scroll": (1408, 256), "egg": (1664, 128), "guilloche": (1792, 128), "leaf": (1920, 128)}

arr = np.array
PI = np.pi


def rot_y(a):
    c, s = np.cos(a), np.sin(a)
    return arr([[c, 0, s], [0, 1, 0], [-s, 0, c]])


class Frame:
    """A place to build in: local x along the wall, y up, z out into the room."""

    def __init__(self, origin, yaw=0.0, rotation=None):
        self.o = arr(origin, float)
        self.R = rot_y(yaw) if rotation is None else rotation

    def point(self, p):
        return np.asarray(p, float) @ self.R.T + self.o

    def direction(self, v):
        return self.R @ arr(v, float)

    def at(self, x, y, z, yaw=0.0):
        return Frame(self.point([x, y, z]), rotation=self.R @ rot_y(yaw))


class Scene:
    def __init__(self, relief):
        self.patches = []
        self.rows = []      # shelf rows books can stand on
        self.flames = []    # x, y, z, brightness
        self.windows = []
        self.relief = relief
        self.part = (SHELL, 0)

    # ---- the one primitive everything else is made of

    def grid(self, points, mat, out, uv=None, d=1.0, tint=(1, 1, 1), mask=None, name=None, uvs=1.0, grain=0):
        """points is (rows, columns, 3); out is the side that faces the room.
        d scales the lightmap density, grain=1 turns the texture sideways."""
        p = np.asarray(points, float)
        m, n = p.shape[:2]
        normal = np.cross(np.gradient(p, axis=1), np.gradient(p, axis=0))
        normal = normal / np.maximum(np.linalg.norm(normal, axis=-1, keepdims=True), 1e-9)
        out = np.asarray(out, float)
        out = np.broadcast_to(out, p.shape) if out.ndim < 3 else out
        flip = (normal * out).sum() < 0
        du = np.linalg.norm(np.diff(p, axis=1), axis=-1)
        dv = np.linalg.norm(np.diff(p, axis=0), axis=-1)
        if uv is None:
            u = np.concatenate([np.zeros((m, 1)), np.cumsum(du, 1)], 1)
            v = np.concatenate([np.zeros((1, n)), np.cumsum(dv, 0)], 0)
            uv = np.stack([v, u] if grain else [u, v], -1) * uvs + (len(self.patches) * 0.377) % 1
        self.patches.append(dict(
            P=p, N=-normal if flip else normal, uv=np.asarray(uv, float), mat=mat, flip=flip,
            lu=du.sum(1).mean(), lv=dv.sum(0).mean(), d=d, tint=tint, mask=mask, name=name, part=self.part))
        return len(self.patches) - 1

    # ---- shapes

    def quad(self, f, a, b, c, e, mat, out, nu=2, nv=2, **k):
        """Corners in order: bottom left, bottom right, top right, top left."""
        u = np.linspace(0, 1, nu)[None, :, None]
        v = np.linspace(0, 1, nv)[:, None, None]
        a, b, c, e = (arr(t, float) for t in (a, b, c, e))
        p = (a * (1 - u) + b * u) * (1 - v) + (e * (1 - u) + c * u) * v
        return self.grid(f.point(p), mat, f.direction(out), **k)

    def rect(self, f, x0, x1, y0, y1, z, mat, **k):
        """An upright rectangle facing the room."""
        return self.quad(f, (x0, y0, z), (x1, y0, z), (x1, y1, z), (x0, y1, z), mat, (0, 0, 1), **k)

    def box(self, f, centre, size, mat, faces="xXyYzZ", **k):
        """Lower-case face letters are the negative sides."""
        w, h, d = arr(size, float) / 2
        sides = {
            "Z": ((-w, -h, d), (w, -h, d), (w, h, d), (-w, h, d), (0, 0, 1)),
            "z": ((w, -h, -d), (-w, -h, -d), (-w, h, -d), (w, h, -d), (0, 0, -1)),
            "X": ((w, -h, d), (w, -h, -d), (w, h, -d), (w, h, d), (1, 0, 0)),
            "x": ((-w, -h, -d), (-w, -h, d), (-w, h, d), (-w, h, -d), (-1, 0, 0)),
            "Y": ((-w, h, d), (w, h, d), (w, h, -d), (-w, h, -d), (0, 1, 0)),
            "y": ((-w, -h, -d), (w, -h, -d), (w, -h, d), (-w, -h, d), (0, -1, 0)),
        }
        for face in faces:
            *corners, out = sides[face]
            self.quad(f, *[arr(p) + centre for p in corners], mat, out, **k)

    def lathe(self, f, centre, profile, mat, seg=12, **k):
        """profile is [(radius, y)] from the bottom up."""
        pr = arr(profile, float)
        t = np.linspace(0, 2 * PI, seg + 1)
        r, y = pr[:, None, 0], np.repeat(pr[:, 1:2], seg + 1, 1)
        p = np.stack([r * np.cos(t), y, r * np.sin(t)], -1)
        dy, dr = np.gradient(pr[:, 1]), np.gradient(pr[:, 0])
        length = np.hypot(dy, dr) + 1e-9
        side = np.stack([np.cos(t), 0 * t, np.sin(t)], -1)[None]
        out = side * (dy / length)[:, None, None] + arr([0, 1, 0]) * (-dr / length)[:, None, None]
        return self.grid(f.point(p + arr(centre, float)), mat, out @ f.R.T, **k)

    def disc(self, f, centre, radius, mat, k=0.5, **kw):
        """A flat top with planar texture mapping."""
        r, t = np.linspace(radius, 0, 7), np.linspace(0, 2 * PI, 41)
        p = arr([[(q * np.cos(a), 0, q * np.sin(a)) for a in t] for q in r]) + arr(centre, float)
        return self.grid(f.point(p), mat, f.direction([0, 1, 0]), uv=p[..., [0, 2]] * k + 0.5, **kw)

    def tube(self, f, points, radius, mat, seg=6, **k):
        c = arr(points, float)
        tangent = np.gradient(c, axis=0)
        tangent /= np.linalg.norm(tangent, axis=1, keepdims=True) + 1e-9
        radius = np.broadcast_to(arr(radius, float), (len(c),))
        up = arr([0, 1, 0.0]) if abs(tangent[0, 1]) < 0.9 else arr([1.0, 0, 0])
        side = np.cross(tangent[0], up)
        sides = [side / np.linalg.norm(side)]
        for t in tangent[1:]:
            q = sides[-1] - t * (sides[-1] @ t)
            sides.append(q / (np.linalg.norm(q) + 1e-9))
        sides = arr(sides)
        other = np.cross(tangent, sides)
        t = np.linspace(0, 2 * PI, seg + 1)[None, :, None]
        out = sides[:, None] * np.cos(t) + other[:, None] * np.sin(t)
        return self.grid(f.point(c[:, None] + out * radius[:, None, None]), mat, out @ f.R.T, **k)

    def sweep(self, f, path, profile, mat, closed=False, grain=1, **k):
        """Run a moulding along [(x, z)] with mitred corners. The profile is
        [(out, y)], out being to the left of travel."""
        p, pr = arr(path, float), arr(profile, float)
        n = len(p)
        mitre = np.zeros((n, 2))
        for i in range(n):
            d1 = p[i] - p[i - 1] if closed or i > 0 else None
            d2 = p[(i + 1) % n] - p[i] if closed or i < n - 1 else None
            d1, d2 = (d2 if d1 is None else d1), (d1 if d2 is None else d2)
            n1, n2 = (arr([d[1], -d[0]]) / np.linalg.norm(d) for d in (d1, d2))
            m = (n1 + n2) / np.linalg.norm(n1 + n2)
            mitre[i] = m / max(m @ n1, 0.3)
        if closed:
            p, mitre = np.vstack([p, p[:1]]), np.vstack([mitre, mitre[:1]])
        g = np.gradient(pr, axis=0)
        # one patch per straight run, so the shading stays hard at corners
        for i in range(len(p) - 1):
            q = np.zeros((len(pr), 2, 3))
            for j in (0, 1):
                xz = p[i + j] + mitre[i + j] * pr[:, :1]
                q[:, j] = np.stack([xz[:, 0], pr[:, 1], xz[:, 1]], 1)
            run = (p[i + 1] - p[i]) / np.linalg.norm(p[i + 1] - p[i])
            out = np.stack([run[1] * g[:, 1], -g[:, 0], -run[0] * g[:, 1]], 1)[:, None].repeat(2, 1)
            self.grid(f.point(q), mat, out @ f.R.T, grain=grain, **k)

    # ---- gilt ornament

    def bead(self, f, a, b, r):
        """A half-round gilt bead between two points."""
        a, b = arr(a, float), arr(b, float)
        t, z = (b - a) / np.linalg.norm(b - a), arr([0, 0, 1.0])
        side = np.cross(t, z)
        turn = np.linspace(0, PI, 4)
        out = arr([side * np.cos(k) + z * np.sin(k) for k in turn])
        self.grid(f.point(arr([p + out * r for p in (a, b)])), "gold", arr([out] * 2) @ f.R.T, d=0.45)

    def frame(self, f, x0, x1, y0, y1, z, r=0.009):
        """A bead round an upright rectangle."""
        for a, b in (((x0, y0), (x1, y0)), ((x1, y0), (x1, y1)), ((x1, y1), (x0, y1)), ((x0, y1), (x0, y0))):
            self.bead(f, (*a, z), (*b, z), r)

    def ribbon(self, f, p0, p1, h, y, strip, tilt=0.0, **k):
        """A running ornament between two plan points, split at tile repeats."""
        top, height = STRIPS[strip]
        p0, p1 = arr(p0, float), arr(p1, float)
        run = p1 - p0
        length = np.linalg.norm(run)
        repeats = max(1, round(length / (1536 / height * h) * 2)) / 2
        out = arr([run[1], 0, -run[0]]) / length
        v0, v1 = (top + height - 1) / ATLAS, (top + 1) / ATLAS
        for i in range(int(np.ceil(repeats))):
            a, b = i / repeats, min((i + 1) / repeats, 1)
            u0, u1 = 512 / ATLAS, (512 + 1536 * (b - a) * repeats) / ATLAS
            q0, q1 = p0 + run * a, p0 + run * b
            low = arr([[q0[0], y, q0[1]], [q1[0], y, q1[1]]])
            self.grid(f.point(arr([low, low + out * tilt + [0, h, 0]])), "orn", f.direction(out),
                      uv=arr([[[u0, v0], [u1, v0]], [[u0, v1], [u1, v1]]]), **k)

    def picture(self, f, a, b, c, e, out, box, **k):
        """An ornament from the atlas on a flat quad."""
        x, y, w, h = box
        uv = arr([[[x + 1, y + h - 1], [x + w - 1, y + h - 1]], [[x + 1, y + 1], [x + w - 1, y + 1]]]) / ATLAS
        return self.quad(f, a, b, c, e, "orn", out, uv=uv, **k)

    def carve(self, f, centre, w, h, key, box, n=(72, 72), depth=0.10, **k):
        """Free-standing relief: a displaced mesh cut to its silhouette."""
        height, mask = self.relief[key], self.relief[key + "m"]
        rows, cols = height.shape
        iy = np.linspace(rows - 1, 0, n[0]).astype(int)
        ix = np.linspace(0, cols - 1, n[1]).astype(int)
        z = gaussian_filter(height, 3)[iy][:, ix]
        m = maximum_filter(mask, 7)[iy][:, ix] > 0.3
        x, y = np.meshgrid((np.linspace(0, 1, n[1]) - 0.5) * w, (np.linspace(0, 1, n[0]) - 0.5) * h)
        bx, by, bw, bh = box
        u, v = np.meshgrid(bx + ix / cols * bw, by + iy / rows * bh)
        keep = m[:-1, :-1] | m[1:, 1:] | m[1:, :-1] | m[:-1, 1:]
        return self.grid(f.point(np.stack([x, y, z / 60 * depth], -1) + arr(centre, float)), "orn",
                         f.direction([0, 0, 1]), uv=np.stack([u, v], -1) / ATLAS, mask=keep, **k)

    # ---- light

    def candle(self, f, c, h=0.16, power=1.0, r=0.013):
        c = arr(c, float)
        self.lathe(f, c, [(0.006, -0.02), (0.03, 0), (0.05, 0.012), (0.052, 0.018), (0.02, 0.016), (0.02, 0.05),
                          (0.0135, 0.052)], "gold", 8, d=0.5)
        self.lathe(f, c + [0, 0.05, 0], [(r, 0), (r, h * 0.9), (r * 0.93, h), (r * 0.5, h * 0.985), (0, h * 0.98)],
                   "plain", 7, tint=(1.5, 1.32, 1.02), d=0.6)
        self.flames.append((*f.point(c + [0, 0.05 + h, 0]), power))

    def candelabrum(self, f, c, h=0.55, arms=5, power=1.0, k=1.0):
        g = f.at(*c)
        self.lathe(g, (0, 0, 0), [
            (0.11 * k, 0), (0.115 * k, 0.015), (0.07 * k, 0.035), (0.03 * k, 0.06), (0.022 * k, 0.12),
            (0.045 * k, 0.17), (0.02 * k, 0.22), (0.018 * k, h * 0.62), (0.04 * k, h * 0.70), (0.03 * k, h * 0.78),
            (0.018 * k, h * 0.9), (0.02 * k, h)], "gold", 14)
        self.candle(g, (0, h, 0), 0.15, power)
        t = np.linspace(0, 1, 13)
        for j in range(arms - 1):
            arm = g.at(0, 0, 0, 2 * PI * j / (arms - 1) + 0.4)
            y = h * 0.74 - 0.09 * np.sin(t * PI) * k + 0.10 * t**2
            self.tube(arm, np.stack([0.02 + 0.17 * k * t, y, 0 * t], 1), 0.0095 * k, "gold", d=0.7)
            self.candle(arm, (0.19 * k, h * 0.74 + 0.10, 0), 0.13, power)

    def sconce(self, f, c, power=1.0):
        """A two-branch wall light."""
        g = f.at(*c)
        self.lathe(Frame(g.o, rotation=g.R @ arr([[1, 0, 0], [0, 0, -1], [0, 1, 0.0]])), (0, 0, 0),
                   [(0.050, 0), (0.054, 0.008), (0.040, 0.016), (0.022, 0.022), (0.018, 0.034), (0, 0.040)],
                   "gold", 14, d=0.7)
        self.lathe(g, (0, -0.11, 0.012), [(0, -0.05), (0.014, -0.035), (0.020, 0), (0.012, 0.05), (0.018, 0.10)],
                   "gold", 8, d=0.5)
        t = np.linspace(0, 1, 13)
        for sx in (-1, 1):
            x = sx * 0.105 * np.sin(t * PI / 2)
            y = -0.02 - 0.065 * np.sin(t * PI) + 0.055 * t**2
            z = 0.03 + 0.085 * np.sin(t * PI * 0.62)
            self.tube(g, np.stack([x, y, z], 1), 0.0085 - 0.002 * t, "gold", d=0.6)
            self.candle(g, (x[-1], y[-1] + 0.012, z[-1]), 0.11, power, 0.0115)

    def chandelier(self, f, c, radius=1.05, arms=12, chain=3.0, power=1.0):
        g = f.at(*c)
        self.lathe(g, (0, 0, 0), [
            (0, -0.52), (0.03, -0.50), (0.02, -0.46), (0.05, -0.43), (0.16, -0.33), (0.19, -0.22), (0.16, -0.11),
            (0.05, -0.02), (0.035, 0.04), (0.08, 0.09), (0.09, 0.14), (0.045, 0.20), (0.03, 0.34), (0.055, 0.40),
            (0.12, 0.47), (0.12, 0.53), (0.05, 0.62), (0.028, 0.72), (0.045, 0.80), (0.03, 0.9), (0.012, 1.0)],
            "gold", 20, d=1.2)
        self.tube(g, [(0, 0.95, 0), (0, chain, 0)], 0.011, "gold", 5, d=0.3)
        for y in np.arange(1.15, chain, 0.55):
            self.lathe(g, (0, y, 0), [(0.0, -0.05), (0.028, -0.02), (0.028, 0.02), (0, 0.05)], "gold", 8, d=0.5)
        t, a = np.linspace(0, 1, 17), np.linspace(0, 1, 12)
        curl, r = -0.5 + a * 5.2, 0.095 * (1 - a * 0.75)
        for k in range(arms):
            arm = g.at(0, 0, 0, 2 * PI * k / arms)
            y = 0.10 - 0.20 * np.sin(t * PI * 0.95) * (1 - t * 0.2) + 0.16 * t**3
            self.tube(arm, np.stack([0.05 + (radius - 0.05) * t, y, 0 * t], 1), 0.017 - 0.007 * t, "gold", d=0.8)
            self.tube(arm, np.stack([radius * 0.60 + np.cos(curl) * r, 0.08 + np.sin(curl) * r, 0 * a], 1), 0.009,
                      "gold", 5, d=0.5)
            self.tube(arm, np.stack([radius * 0.86 + np.cos(curl + 2.4) * r * 0.7, np.sin(curl + 2.4) * r * 0.7,
                                     0 * a], 1), 0.007, "gold", 5, d=0.4)
            self.candle(arm, (radius, y[-1], 0), 0.16, power)

    # ---- joinery

    def pilaster(self, f, x, y0, y1, z, k=1.0):
        """A tapering gilt pilaster that widens towards the top."""
        g = f.at(x, 0, z)
        w, h = 0.17 * k, y1 - y0
        b, c = y0 + 0.19 * h, y0 + 0.80 * h
        self.box(g, (0, y0 + 0.05, 0), (w * 2.5, 0.10, w * 2.5), "wood", "xXzZY")
        self.lathe(g, (0, 0, 0), [
            (w * 1.05, y0 + 0.10), (w * 1.15, y0 + 0.14), (w * 0.82, y0 + 0.18), (w * 0.75, y0 + 0.24),
            (w * 1.22, b - 0.12), (w * 1.22, b - 0.06), (w * 0.7, b - 0.02), (w * 0.6, b)], "gold", 14)
        a0, a1 = w * 0.46, w * 0.98
        for yaw in (0, PI / 2, -PI / 2, PI):
            s = g.at(0, 0, 0, yaw)
            self.quad(s, (-a0, b, a0), (a0, b, a0), (a1, c, a1), (-a1, c, a1), "wood", (0, 0, 1))
            if yaw != PI:
                u0, u1, lift = a0 * 0.86, a1 * 0.86, 0.004
                self.picture(s, (-u0, b + 0.02, a0 + lift), (u0, b + 0.02, a0 + lift), (u1, c - 0.03, a1 + lift),
                             (-u1, c - 0.03, a1 + lift), (0, 0, 1), PILASTER)
        self.box(g, (0, c + 0.02, 0), (a1 * 2.3, 0.04, a1 * 2.3), "gold")
        t = np.linspace(0, 1, 15)
        turn, r = t * 2.25 * PI, 0.062 * k * (1 - t * 0.72)
        for sx in (-1, 1):  # volutes
            curl = np.stack([sx * (a1 * 0.95 + np.cos(turn) * r), c + 0.12 + np.sin(turn) * r, 0 * t], 1)
            for zz in (-a1 * 0.7, a1 * 0.7):
                self.tube(g, curl + [0, 0, zz], 0.017 * k * (1 - 0.3 * t), "gold", 5, d=0.6)
            self.tube(g, [(sx * a1 * 0.95, c + 0.12, -a1 * 0.72), (sx * a1 * 0.95, c + 0.12, a1 * 0.72)], 0.034 * k,
                      "gold", 8, d=0.6)
        self.box(g, (0, c + 0.115, 0), (a1 * 1.75, 0.15, a1 * 1.5), "wood", "xXzZ")
        u, z1 = a1 * 0.8, a1 * 0.76
        self.picture(g, (-u, c + 0.045, z1), (u, c + 0.045, z1), (u, c + 0.185, z1), (-u, c + 0.185, z1), (0, 0, 1),
                     ROSETTE)
        self.sweep(g, [(a1, a1), (-a1, a1), (-a1, -a1), (a1, -a1)],
                   [(0.0, c + 0.19), (0.03, c + 0.21), (0.035, c + 0.25), (0.06, c + 0.28), (0.06, y1)], "wood",
                   closed=True)

    def window(self, f, w, y0, y1, depth, cols, rows, wall):
        """Splayed reveal and glazing bars. The opening itself is left clear;
        the page draws the sky behind it."""
        i, z0, h = w * 0.88, wall - depth, y1 - y0
        stone = dict(tint=(0.95, 0.92, 0.86), uvs=0.5)
        o2, i2, yb, yt = w / 2, i / 2, y0 + 0.05, y1 - 0.05
        self.quad(f, (-o2, y0, wall), (-i2, yb, z0), (-i2, yt, z0), (-o2, y1, wall), "marble", (1, 0, 0), **stone)
        self.quad(f, (o2, y0, wall), (i2, yb, z0), (i2, yt, z0), (o2, y1, wall), "marble", (-1, 0, 0), **stone)
        self.quad(f, (-o2, y1, wall), (o2, y1, wall), (i2, yt, z0), (-i2, yt, z0), "marble", (0, -1, 0), **stone)
        self.quad(f, (-o2, y0, wall), (o2, y0, wall), (i2, yb, z0), (-i2, yb, z0), "marble", (0, 1, 0), **stone)
        bar = dict(tint=(0.62, 0.58, 0.5), d=0.5)
        for c in range(cols + 1):
            t = 0.05 if c in (0, cols) else 0.026
            self.box(f, (-i2 + i * c / cols, (y0 + y1) / 2, z0 + 0.02), (t, h - 0.1, 0.045), "plain", "xXZ", **bar)
        for r in range(rows + 1):
            t = 0.05 if r in (0, rows) else 0.024
            self.box(f, (0, yb + (h - 0.1) * r / rows, z0 + 0.022), (i, t, 0.04), "plain", "yYZ", **bar)
        for sx in (-1, 1):
            self.box(f, (sx * (o2 + 0.1), (y0 + y1 + 0.1) / 2, wall + 0.03), (0.12, h + 0.1, 0.06), "gold", "xXZ",
                     d=0.8)
        self.box(f, (0, y1 + 0.1, wall + 0.03), (w + 0.32, 0.12, 0.06), "gold", "xXyYZ", d=0.8)
        self.windows.append(dict(
            c=f.point([0, (y0 + y1) / 2, z0]).round(4).tolist(), r=f.direction([1, 0, 0]).round(4).tolist(),
            n=f.direction([0, 0, 1]).round(4).tolist(), w=round(i, 3), h=round(h - 0.1, 3)))

    def open_book(self, f, c, yaw=0.0, k=1.0):
        """The ledger on each table."""
        g = f.at(*c, yaw)
        t = np.linspace(0, 1, 9)
        for sx in (-1, 1):
            x = sx * t * 0.20 * k
            y = 0.016 + 0.032 * k * np.sin(np.clip(t * 1.25, 0, 1) * PI) ** 0.7 * (1 - t * 0.55)
            page = arr([[(a, b, z) for a, b in zip(x, y)] for z in (0.15 * k, -0.15 * k)])
            self.grid(g.point(page), "plain", g.direction([0, 1, 0]), tint=(1.45, 1.27, 0.98), d=1.6)
            self.box(g, (sx * 0.105 * k, 0.004, 0), (0.215 * k, 0.008, 0.32 * k), "leather", "xXyYzZ",
                     tint=(1.2, 0.7, 0.6))


# ---- lightmap packing


def pack(patches, size, density, pad=2):
    """Rows of rectangles, tallest first. None if they do not fit."""
    items = []
    for i, p in enumerate(patches):
        w, h = (min(size // 2, max(2, int(np.ceil(p[side] * density * p["d"])) + 1)) for side in ("lu", "lv"))
        items.append((h, w, i))
    items.sort(reverse=True)
    x = y = pad
    row = 0
    out = [None] * len(patches)
    for h, w, i in items:
        if x + w + pad > size:
            x, y, row = pad, y + row + pad, 0
        if y + h + pad > size:
            return None
        out[i] = (x, y, w, h)
        x += w + pad
        row = max(row, h)
    return out


def best_pack(patches, size):
    lo, hi, best = 4.0, 160.0, None
    for _ in range(13):
        mid = (lo + hi) / 2
        rects = pack(patches, size, mid)
        if rects:
            lo, best = mid, rects
        else:
            hi = mid
    return best, lo


def triangles(q, keep=None, flip=False):
    a, b, c, d = q[:-1, :-1], q[:-1, 1:], q[1:, 1:], q[1:, :-1]
    t = np.stack([a, b, c, a, c, d], -1).reshape(-1, 6)
    t = (t if keep is None else t[keep.ravel()]).reshape(-1, 3)
    return t[:, ::-1] if flip else t


def finish(scene, size):
    """Give every patch its lightmap rectangle and join them into one mesh.
    Triangles are tagged with their material and with the part they belong to."""
    rects, density = best_pack(scene.patches, size)
    out = {k: [] for k in ("v", "n", "uv", "lm", "tint", "i", "m", "part", "bay")}
    base = 0
    for p, (x, y, w, h) in zip(scene.patches, rects):
        p["rect"] = (x, y, w, h)
        m, n = p["P"].shape[:2]
        au = np.concatenate([[0], np.cumsum(np.linalg.norm(np.diff(p["P"], axis=1), axis=-1).mean(0))])
        av = np.concatenate([[0], np.cumsum(np.linalg.norm(np.diff(p["P"], axis=0), axis=-1).mean(1))])
        u = (x + 0.5 + au / max(au[-1], 1e-9) * (w - 1)) / size
        v = (y + 0.5 + av / max(av[-1], 1e-9) * (h - 1)) / size
        p["lm"] = np.stack(np.meshgrid(u, v), -1)
        t = triangles(np.arange(m * n).reshape(m, n) + base, p["mask"], p["flip"])
        out["v"].append(p["P"].reshape(-1, 3))
        out["n"].append(p["N"].reshape(-1, 3))
        out["uv"].append(p["uv"].reshape(-1, 2))
        out["lm"].append(p["lm"].reshape(-1, 2))
        out["tint"].append(np.broadcast_to(p["tint"], (m * n, 3)))
        out["i"].append(t)
        out["m"].append(np.full(len(t), MATERIALS.index(p["mat"])))
        out["part"].append(np.full(len(t), p["part"][0]))
        out["bay"].append(np.full(len(t), p["part"][1]))
        base += m * n
    whole = {k: np.concatenate(v).astype("i4" if k in ("i", "m", "part", "bay") else "f4") for k, v in out.items()}
    print(f"{len(scene.patches)} patches, {len(whole['v'])} vertices, {len(whole['i'])} triangles, "
          f"{density:.0f} texels a metre, {sum(r[2] * r[3] for r in rects) / size**2:.0%} of the map used")
    return whole
