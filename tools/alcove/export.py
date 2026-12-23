"""Pack the room for the browser: geometry quantised, delta coded and
gzipped, light and textures as WebP."""

import gzip
import json
import os
import struct

import cv2
import numpy as np
from kit import MATERIALS, PROBE, SHELL, triangles

GAMMA = 1 / 2.4             # the shaders undo this
TEXTURES = (("orn", 2048, 94), ("wood", 1024, 88), ("marble", 1024, 86), ("floor", 2048, 88), ("fresco", 1024, 86),
            ("panel", 1024, 88))


def webp(path, image, quality):
    code = cv2.COLOR_RGBA2BGRA if image.shape[2] == 4 else cv2.COLOR_RGB2BGR
    cv2.imwrite(path, cv2.cvtColor(image, code), [cv2.IMWRITE_WEBP_QUALITY, quality])
    print(f"{os.path.basename(path)} {os.path.getsize(path) // 1024} KB")


def encode(a, top):
    return (np.clip(a / top, 0, 1) ** GAMMA * 255 + 0.5).astype("u1")


def textures(work, out):
    for name, size, quality in TEXTURES:
        image = cv2.imread(os.path.join(work, "textures", f"{name}.png"), cv2.IMREAD_UNCHANGED)
        image = cv2.cvtColor(image, cv2.COLOR_BGRA2RGBA if image.shape[2] == 4 else cv2.COLOR_BGR2RGB)
        webp(os.path.join(out, f"{name}.webp"), cv2.resize(image, (size, size), interpolation=cv2.INTER_AREA), quality)


# ---- geometry


def every_other(n, least):
    return np.arange(n) if n <= least else np.unique(np.r_[np.arange(0, n, 2), n - 1])


def index_lists(scene):
    """Triangles per (part, bay, material), and a quarter-density twin over
    the same vertices for the reflection in the floor."""
    lists, base = {}, 0
    for p in scene.patches:
        m, n = p["P"].shape[:2]
        if p["part"][0] != PROBE:
            q = np.arange(m * n).reshape(m, n) + base
            keep = p["mask"]
            if keep is None:
                rough = triangles(q[np.ix_(every_other(m, 2), every_other(n, 3))], None, p["flip"])
            else:
                r, c = np.arange(0, m, 2), np.arange(0, n, 2)
                kept = np.array([[keep[a:a + 2, b:b + 2].any() for b in c[:-1]] for a in r[:-1]])
                rough = triangles(q[np.ix_(r, c)], kept, p["flip"])
            fine, coarse = lists.setdefault((*p["part"], MATERIALS.index(p["mat"])), ([], []))
            fine.append(triangles(q, keep, p["flip"]))
            coarse.append(rough)
        base += m * n
    return lists


def delta(a, kind):
    """Column by column, each value as the step from the one before."""
    return np.diff(a.astype("i8"), axis=0, prepend=0).astype(kind).T.tobytes()


def geometry(scene, data, info, out):
    lists = index_lists(scene)
    keys, parts, groups, at = sorted(lists), [], [], 0
    for detail in (0, 1):
        for i, key in enumerate(keys):
            t = np.concatenate(lists[key][detail])
            parts.append(t)
            if detail:
                groups[i] += [at, t.size]
            else:
                groups.append([*map(int, key), at, t.size])
            at += t.size
    index = np.concatenate(parts)
    material = np.concatenate([np.full(len(t), key[2]) for t, key in zip(parts, keys * 2)])

    # vertices in the order they are first used, which packs far better
    used, back = np.unique(index.ravel(), return_inverse=True)
    first = np.full(len(used), index.size)
    np.minimum.at(first, back, np.arange(index.size))
    order = np.argsort(first)
    rank = np.empty_like(order)
    rank[order] = np.arange(len(order))
    index, used = rank[back].reshape(-1, 3), used[order]

    p = data["v"][used]
    lo, hi = p.min(0), p.max(0)
    uv, owner, ranges = data["uv"][used].copy(), np.zeros(len(used), int), []
    owner[index.ravel()] = np.repeat(material, 3)
    for m in range(len(MATERIALS)):
        mine = owner == m
        a, b = (uv[mine].min(0), uv[mine].max(0)) if mine.any() else (np.zeros(2), np.ones(2))
        ranges.append([a.tolist(), b.tolist()])
        uv[mine] = (uv[mine] - a) / np.maximum(b - a, 1e-9)
    n = data["n"][used]
    n = n / np.maximum(np.linalg.norm(n, axis=1, keepdims=True), 1e-9)
    step = np.diff(index.ravel().astype("i8"), prepend=0)
    zigzag = ((step << 1) ^ (step >> 63)).astype("u4")
    buffers = [
        delta(np.round((p - lo) / (hi - lo) * 65535), "u2"), delta(np.round(uv * 65535), "u2"),
        delta(np.round(data["lm"][used] * 65535), "u2"), delta(np.round(n * 127), "u1"),
        delta(np.clip(data["tint"][used] * 100, 0, 255), "u1"),
        np.frombuffer(zigzag.tobytes(), "u1").reshape(-1, 4).T.tobytes()]
    head = json.dumps(dict(vertices=len(used), indices=int(index.size), lo=lo.tolist(), hi=hi.tolist(), uv=ranges,
                           groups=groups, materials=MATERIALS, **info), separators=(",", ":")).encode()
    head += b" " * (-len(head) % 4)
    raw = struct.pack("<I", len(head)) + head + b"".join(b + b"\0" * (-len(b) % 4) for b in buffers)
    with open(os.path.join(out, "room.bin"), "wb") as f:
        f.write(gzip.compress(raw, 9, mtime=0))
    shell = sum(g[4] for g in groups if g[0] == SHELL) // 3
    print(f"room.bin {os.path.getsize(f.name) // 1024} KB, {shell} triangles before the bays")


# ---- light


def clean(image, rects):
    """Denoise inside each rectangle, then bleed its edge outwards so that
    filtering never picks up a neighbour."""
    done = np.zeros_like(image)
    for x, y, w, h in rects:
        r = image[y:y + h, x:x + w]
        if min(w, h) >= 5:
            t = cv2.copyMakeBorder(np.log1p(np.maximum(r, 0) * 20), 4, 4, 4, 4, cv2.BORDER_REPLICATE)
            r = np.expm1(cv2.bilateralFilter(t, 7, 0.35, 2.2)[4:-4, 4:-4]) / 20
        done[y - 2:y + h + 2, x - 2:x + w + 2] = cv2.copyMakeBorder(r, 2, 2, 2, 2, cv2.BORDER_REPLICATE)
    return done


def light(scene, work, out, size):
    sun, sky, candle, fire = (np.load(os.path.join(work, f"light_{k}.npy")).astype("f4")
                              for k in ("sun", "sky", "candle", "fire"))

    def brightness(a):
        return a @ np.array([0.3, 0.55, 0.15], "f4")

    tops = {}
    rects = [p["rect"] for p in scene.patches]
    night = np.stack([brightness(candle), brightness(fire), brightness(sky)], -1)
    for name, image in (("day", sun + sky), ("night", night)):
        image = clean(image, rects)
        top = np.maximum(np.percentile(image[image.sum(-1) > 0], 99.92, axis=0), 1e-4)
        top = np.full(3, top.max()) if name == "day" else top
        tops[name] = [round(float(v), 5) for v in top]
        webp(os.path.join(out, f"light_{name}.webp"), encode(image, top), 90)
        half = cv2.resize(image, (size // 2, size // 2), interpolation=cv2.INTER_AREA)
        webp(os.path.join(out, f"light_{name}_small.webp"), encode(half, top), 90)
    for name in ("day", "night"):
        faces = cube(np.load(os.path.join(work, f"mirror_{name}.npy")).astype("f4"))
        top = max(float(np.percentile(faces, 99.7)), 1e-3)
        tops[f"mirror_{name}"] = round(top, 4)
        webp(os.path.join(out, f"mirror_{name}.webp"), encode(faces, top), 92)
    return tops


def cube(sphere, n=192):
    """An equirectangular picture as six cube faces in a strip."""
    h, w = sphere.shape[:2]
    t = (np.arange(n) + 0.5) / n * 2 - 1
    a, b = np.meshgrid(t, t)
    o = np.ones_like(a)
    faces = []
    for x, y, z in ((o, -b, -a), (-o, -b, a), (a, o, b), (a, -o, -b), (a, -b, o), (-a, -b, -o)):
        lon, lat = np.arctan2(x, -z), np.arcsin(y / np.sqrt(x * x + y * y + z * z))
        faces.append(cv2.remap(sphere, ((lon / (2 * np.pi) + 0.5) * w - 0.5).astype("f4"),
                               ((0.5 - lat / np.pi) * h - 0.5).astype("f4"), cv2.INTER_LINEAR,
                               borderMode=cv2.BORDER_WRAP))
    return np.concatenate(faces, 1)
