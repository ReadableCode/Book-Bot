"""The shelves room: a fourteen-sided firelit apse with the rose at its centre.

Seen from the door, bay 0 is straight ahead, 1 to 6 run round to the right
and -1 to -6 to the left. Bays 2 and -2 are windows and bay 7 is the
fireplace. Bays -1, 0 and 1 always hold books; the other eight are baked
twice, once with shelves and once with panelling, and the page puts shelves
in only as many as the library needs.
"""

import numpy as np
from kit import CARTOUCHE, CREST, PANELLING, PI, PROBE, SCROLL, SHELL, SHELVES, Frame, Scene, arr

SIDES = 14
RADIUS = 3.55               # centre to the front of the cases
DEPTH = 0.45                # wall to the front of a case
BACK = 0.20                 # wall to the back of a shelf
HEIGHT = 3.02               # floor to cornice
STEP = 2 * PI / SIDES
BAY = 2 * RADIUS * np.tan(STEP / 2)
CASE = BAY - 0.17           # case width between the pilasters

COUNTER = 0.69              # top of the cupboards
SHELF_TOP = 2.47            # underside of the crown
ROWS = 4                    # shelves in a bay
PLANK = 0.034
STILE = 0.07

WINDOWS = (-2, 2)
ALWAYS = (-1, 0, 1)         # bays that hold books however few there are
SPARE = (-6, -5, -4, -3, 3, 4, 5, 6)
TABLES = (("wishlist", -1.75, -0.9), ("reading", 1.75, -0.9))
TABLE_TOP = 0.762
ROSE = (0.0, 0.805, -0.2)
SUN = (0.80, 0.52, -0.30)


def bay_frame(k):
    a = k * STEP
    r = RADIUS + DEPTH
    return Frame((np.sin(a) * r, 0, -np.cos(a) * r), yaw=-a)


def build(relief):
    s = Scene(relief)
    shell(s)
    for k in (*ALWAYS, *SPARE):
        case(s, bay_frame(k))
        s.part = (SHELVES, k)
        shelves(s, bay_frame(k), k)
        if k in SPARE:
            s.part = (PANELLING, k)
            panelling(s, bay_frame(k), mirror=abs(k) in (4, 6))
        s.part = (SHELL, 0)
    for k in WINDOWS:
        window_bay(s, bay_frame(k))
    fire = fireplace(s, Frame((0, 0, RADIUS + DEPTH - 0.05), yaw=PI), BAY - 0.10)
    rose_table(s)
    tables = [reading_table(s, *t) for t in TABLES]
    s.meta = dict(radius=RADIUS, step=STEP, case=CASE, always=ALWAYS, spare=SPARE, sun=SUN, rose=ROSE, fire=fire,
                  tables=tables)
    return s


def shell(s):
    """Floor, pilasters, cornice, dome and chandelier."""
    room = Frame((0, 0, 0))
    x, z = np.meshgrid(np.linspace(-1, 1, 17), np.linspace(1, -1, 17))
    s.grid(np.stack([x * 5.0, 0 * x, z * 5.0], -1), "floor", (0, 1, 0),
           uv=np.stack([x * 0.46 + 0.5, -z * 0.46 + 0.5], -1), d=2.2)
    for k in range(-6, 8):
        f = bay_frame(k)
        s.box(f, (BAY / 2, HEIGHT / 2, DEPTH - 0.03), (0.17, HEIGHT, 0.16), "wood", "xXZ")
        s.pilaster(f, BAY / 2, 0, HEIGHT, 0.70, 0.92)
        if k not in (6, 7):     # the fireplace has its own candles
            s.sconce(f, (BAY / 2, 1.72, 0.815), 0.55)
    corner = [(np.sin((k + 0.5) * STEP) * RADIUS, -np.cos((k + 0.5) * STEP) * RADIUS) for k in range(SIDES)][::-1]
    cornice(s, room, corner, HEIGHT)
    s.sweep(room, corner, [(-0.25, HEIGHT), (0.33, HEIGHT)], "wood", closed=True)

    q, t = np.meshgrid(np.linspace(0, 1, 13), np.linspace(0, 2 * PI, 57), indexing="ij")
    r = np.cos(q * PI / 2)
    s.grid(np.stack([r * RADIUS * np.cos(t), HEIGHT + 0.84 + 2.0 * np.sin(q * PI / 2), r * RADIUS * np.sin(t)], -1),
           "fresco", (0, -1, 0), uv=0.5 + 0.46 * np.stack([r * np.cos(t), r * np.sin(t)], -1))
    s.chandelier(room, (0, 3.45, 0), 0.85, 10, 2.4)


def cornice(s, f, path, y):
    s.sweep(f, path, [(0, y), (0.02, y + 0.02), (0.02, y + 0.11), (0.06, y + 0.15), (0.06, y + 0.18), (0.03, y + 0.20),
                      (0.03, y + 0.45), (0.07, y + 0.48), (0.10, y + 0.52), (0.22, y + 0.60), (0.24, y + 0.66),
                      (0.24, y + 0.72), (0.30, y + 0.76), (0.30, y + 0.80), (0.0, y + 0.84)], "wood", closed=True,
            tint=(1.1, 1.02, 0.95))
    p = arr([*path, path[0]], float)
    for a, b in zip(p[:-1], p[1:]):
        d = (b - a) / np.linalg.norm(b - a)
        n = arr([d[1], -d[0]])
        for out, h, up, strip, tilt in ((0.034, 0.21, 0.22, "scroll", 0), (0.024, 0.075, 0.025, "leaf", 0),
                                        (0.125, 0.085, 0.515, "egg", 0.10), (0.304, 0.04, 0.757, "guilloche", 0)):
            s.ribbon(f, a + (n + d) * out, b + (n - d) * out, h, y + up, strip, tilt=tilt)


def case(s, f):
    """What a bay has whether it holds books or panelling: the cupboard and
    counter below, the crown and carved crest above, a stile at each side."""
    w = CASE / 2
    front = [(w, DEPTH), (-w, DEPTH)]
    s.sweep(f, front, [(0.05, 0), (0.05, 0.075), (0.028, 0.10), (0.0, 0.115)], "wood")
    s.rect(f, -w, w, 0.10, COUNTER - 0.05, DEPTH, "wood")
    for x0, x1 in ((-w + 0.06, -0.025), (0.025, w - 0.06)):     # cupboard doors
        y0, y1, z = 0.155, COUNTER - 0.095, DEPTH + 0.004
        s.frame(f, x0, x1, y0, y1, z, 0.010)
        s.frame(f, x0 + 0.032, x1 - 0.032, y0 + 0.032, y1 - 0.032, z, 0.005)
        mid, half = (x0 + x1) / 2, (y1 - y0) / 2 - 0.045
        s.picture(f, (mid - half * 1.25, y0 + 0.045, z), (mid + half * 1.25, y0 + 0.045, z),
                  (mid + half * 1.25, y1 - 0.045, z), (mid - half * 1.25, y1 - 0.045, z), (0, 0, 1), CARTOUCHE, d=1.2)
    s.sweep(f, front, [(0.0, COUNTER - 0.055), (0.035, COUNTER - 0.045),
                       (0.055, COUNTER - 0.03), (0.055, COUNTER - 0.006),
                       (0.05, COUNTER), (BACK - DEPTH, COUNTER)], "wood", tint=(1.15, 1.08, 1))
    s.bead(f, (-w, COUNTER - 0.018, DEPTH + 0.055), (w, COUNTER - 0.018, DEPTH + 0.055), 0.006)

    for sx in (-1, 1):
        x = sx * (w - STILE / 2)
        s.rect(f, x - STILE / 2, x + STILE / 2, COUNTER, SHELF_TOP, DEPTH, "wood", d=0.8)
        inner = sx * (w - STILE)
        s.quad(f, (inner, COUNTER, BACK), (inner, COUNTER, DEPTH), (inner, SHELF_TOP, DEPTH), (inner, SHELF_TOP, BACK),
               "wood", (-sx, 0, 0), d=0.8)
        s.bead(f, (x, COUNTER, DEPTH + 0.001), (x, SHELF_TOP, DEPTH + 0.001), 0.011)

    top = SHELF_TOP
    s.sweep(f, front, [(BACK - DEPTH, top), (0, top), (0.012, top + 0.012), (0.012, top + 0.10), (0.045, top + 0.135),
                       (0.055, top + 0.16), (0.0, top + 0.17)], "wood")
    s.ribbon(f, (w, DEPTH + 0.016), (-w, DEPTH + 0.016), 0.078, top + 0.016, "guilloche")
    s.rect(f, -w, w, top + 0.17, HEIGHT, DEPTH, "wood")
    s.carve(f, (0, top + 0.335, DEPTH + 0.004), 0.86, 0.32, "crest", CREST, n=(56, 88), depth=0.07)


def shelves(s, f, k):
    """Cloth back and planks, and a rectangle per row for the page to stand
    books in. The probe patches record the light a book on that row gets."""
    w = CASE / 2 - STILE
    s.rect(f, -w, w, COUNTER, SHELF_TOP, BACK, "cloth", nu=4, nv=8, d=0.9)
    pitch = (SHELF_TOP - COUNTER) / ROWS
    for r in range(ROWS):
        y = COUNTER + pitch * r
        if r:
            s.sweep(f, [(w, DEPTH), (-w, DEPTH)], [
                (BACK - DEPTH, y - PLANK / 2), (-0.020, y - PLANK / 2), (-0.008, y - PLANK * 0.3),
                (-0.008, y + PLANK * 0.3), (-0.020, y + PLANK / 2), (BACK - DEPTH, y + PLANK / 2)], "wood", d=0.8)
            s.bead(f, (-w, y, DEPTH - 0.007), (w, y, DEPTH - 0.007), 0.007)
        floor = y + PLANK / 2 if r else y
        ceiling = COUNTER + pitch * (r + 1) - (PLANK / 2 if r < ROWS - 1 else 0)
        part, s.part = s.part, (PROBE, k)
        probe = s.rect(f, -w, w, floor, ceiling, BACK + 0.10, "plain", d=0.7)
        s.part = part
        s.rows.append(dict(bay=k, row=ROWS - 1 - r, o=f.point([-w, floor, BACK]), r=f.direction([1, 0, 0]),
                           n=f.direction([0, 0, 1]), w=2 * w, h=ceiling - floor, depth=DEPTH - BACK, probe=probe))


def panelling(s, f, mirror):
    """A painted chart of the heavens, or old mirror glass in a gilt lattice."""
    w = CASE / 2 - STILE
    z = DEPTH - 0.035
    if mirror:
        cols, rows = 4, 6
        x, y = np.meshgrid(np.linspace(-w, w, cols + 1), np.linspace(COUNTER, SHELF_TOP, rows + 1))
        i, j = np.meshgrid(np.arange(cols + 1.0), np.arange(rows + 1.0))
        s.grid(f.point(np.stack([x, y, 0 * x + z], -1)), "mirror", f.direction([0, 0, 1]), uv=np.stack([i, j], -1))
        for a in np.linspace(-w, w, cols + 1)[1:-1]:
            s.bead(f, (a, COUNTER, z), (a, SHELF_TOP, z), 0.006)
        for b in np.linspace(COUNTER, SHELF_TOP, rows + 1)[1:-1]:
            s.bead(f, (-w, b, z), (w, b, z), 0.006)
            for a in np.linspace(-w, w, cols + 1)[1:-1]:
                g = Frame(f.point([a, b, z + 0.004]), rotation=f.R @ arr([[1, 0, 0], [0, 0, -1], [0, 1, 0.0]]))
                s.lathe(g, (0, 0, 0), [(0.026, 0), (0.024, 0.006), (0.012, 0.008), (0.010, 0.014),
                                       (0, 0.017)], "gold", 10,
                        d=0.5)
        s.frame(f, -w + 0.006, w - 0.006, COUNTER + 0.006, SHELF_TOP - 0.006, z, 0.013)
        return
    s.rect(f, -w, w, COUNTER, SHELF_TOP, z - 0.02, "wood")
    size, mid = w * 0.90, (COUNTER + SHELF_TOP) / 2
    uv = arr([[[0, 0.98], [1, 0.98]], [[0, 0.02], [1, 0.02]]])
    s.rect(f, -size, size, mid - size, mid + size, z, "panel", uv=uv, d=1.1)
    s.frame(f, -size, size, mid - size, mid + size, z + 0.002, 0.016)
    s.frame(f, -size - 0.03, size + 0.03, mid - size - 0.03, mid + size + 0.03, z - 0.016, 0.007)
    for y0, y1 in ((COUNTER + 0.05, mid - size - 0.055), (mid + size + 0.055, SHELF_TOP - 0.05)):
        s.picture(f, (-0.33, y0, z - 0.016), (0.33, y0, z - 0.016), (0.33, y1, z - 0.016), (-0.33, y1, z - 0.016),
                  (0, 0, 1), SCROLL)


def window_bay(s, f):
    w = CASE
    for x0, x1, y0, y1 in ((-w / 2, -w * 0.40, 0, HEIGHT), (w * 0.40, w / 2, 0, HEIGHT), (-w * 0.40, w * 0.40, 0, 0.55),
                           (-w * 0.40, w * 0.40, 2.82, HEIGHT)):
        s.rect(f, x0, x1, y0, y1, DEPTH, "wood")
    s.window(f, w * 0.80, 0.55, 2.82, 0.5, 3, 6, DEPTH)
    s.box(f, (0, 0.56, 0.55), (w * 0.9, 0.05, 0.34), "marble", "xXyYZ")


def fireplace(s, f, w):
    o, h, z, k = 0.50, 0.98, 0.45, 0.22
    for x0, x1, y0, y1 in ((-w / 2, -o - k, 0, HEIGHT), (o + k, w / 2, 0, HEIGHT), (-o - k, o + k, h + k, HEIGHT)):
        s.rect(f, x0, x1, y0, y1, z, "wood", nu=3, nv=4)
    for x0, x1, y0, y1 in ((-o - k, -o, 0, h + k), (o, o + k, 0, h + k), (-o, o, h, h + k)):
        s.rect(f, x0, x1, y0, y1, z + 0.05, "marble", uvs=0.55, tint=(0.95, 0.88, 0.8))
    i = o * 0.9
    for sx in (-1, 1):
        s.quad(f, (sx * o, 0, z + 0.05), (sx * i, 0, 0), (sx * i, h, 0), (sx * o, h, z + 0.05), "brick", (-sx, 0, 0))
        s.pilaster(f, sx * (o + 0.13), 0, h + 0.26, z + 0.17, 0.55)
    s.rect(f, -i, i, 0, h, 0, "brick", tint=(0.5, 0.42, 0.4))
    s.quad(f, (-o, h, z + 0.05), (o, h, z + 0.05), (i, h, 0), (-i, h, 0), "brick", (0, -1, 0))
    y = h + 0.26
    s.sweep(f, [(o + 0.29, z + 0.04), (-o - 0.29, z + 0.04)],
            [(0, y), (0.30, y + 0.01), (0.34, y + 0.05), (0.38, y + 0.10), (-0.05, y + 0.12)], "marble", uvs=0.55,
            tint=(0.9, 0.84, 0.76))
    y += 0.12
    s.rect(f, -0.60, 0.60, y + 0.12, y + 1.32, z + 0.03, "panel",
           uv=arr([[[0, 0.98], [1, 0.98]], [[0, 0.02], [1, 0.02]]]),
           d=1.2)
    for sx in (-1, 1):
        s.box(f, (sx * 0.60, y + 0.72, z + 0.05), (0.07, 1.27, 0.08), "gold", "xXZ")
        s.candelabrum(f, (sx * 0.60, y, z + 0.24), 0.27, 3, 1.0, 0.75)
    for yy in (y + 0.12, y + 1.32):
        s.box(f, (0, yy, z + 0.05), (1.27, 0.07, 0.08), "gold", "xXyYZ")
    for j in range(5):      # logs
        s.tube(f, [(-0.35 + 0.05 * j, 0.09 + 0.06 * (j % 3), 0.10 + 0.05 * j),
                   (0.36 - 0.04 * j, 0.12 + 0.07 * ((j + 1) % 3), 0.03 + 0.06 * j)], 0.045, "brick", 7,
               tint=(0.35, 0.25, 0.2))
    return f.point([0, 0.28, 0.12]).round(4).tolist()


def rose_table(s):
    x, y, z = ROSE
    f = Frame((x, 0, z))
    s.lathe(f, (0, 0, 0), [(0.40, 0), (0.42, 0.04), (0.26, 0.10), (0.12, 0.20), (0.10, 0.42),
                           (0.17, 0.58), (0.12, 0.68),
                           (0.38, 0.74), (0.42, 0.76), (0.425, 0.79), (0.41, y)], "marble", 28, tint=(0.75, 0.68, 0.62))
    s.disc(f, (0, y, 0), 0.41, "marble", 1.1, tint=(0.80, 0.72, 0.64))


def reading_table(s, kind, x, z):
    """Turned to face the door. The page lays the real wishlist or reading
    log on it, so it is baked with only its candles and its open ledger."""
    f = Frame((x, 0, z), yaw=np.arctan2(-x, 1.2 - z))
    y, r = TABLE_TOP, 0.47
    s.lathe(f, (0, 0, 0), [(0.30, 0), (0.31, 0.03), (0.12, 0.08), (0.06, 0.14), (0.05, 0.5), (0.09, 0.62), (0.06, 0.68),
                           (r - 0.02, 0.72), (r + 0.012, 0.735), (r + 0.012, 0.75), (r, y)], "wood",
            32, tint=(1.2, 1.1, 1))
    s.lathe(f, (0, 0, 0), [(r + 0.010, 0.733), (r + 0.017, 0.738), (r + 0.017, 0.747), (r + 0.010, 0.752)], "gold",
            32, d=0.6)
    top = s.disc(f, (0, y, 0), r, "wood", 1.3, tint=(1.2, 1.1, 1), d=1.5)
    s.candelabrum(f, (0, y, -0.27), 0.40, 5, 1.0, 0.92)
    s.open_book(f, (0, y, 0.13), 0.0, 0.74)
    return dict(kind=kind, o=f.point([0, y, 0]).round(4).tolist(), r=f.direction([1, 0, 0]).round(5).tolist(),
                n=f.direction([0, 0, 1]).round(5).tolist(), radius=r, top=top)
