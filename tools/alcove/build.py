# /// script
# requires-python = "==3.13.*"
# dependencies = ["bpy==5.3.1", "numpy>=2.2", "opencv-python-headless>=5", "scipy>=1.18"]
# ///
"""Build the shelves room: model it, bake its light, pack it for the page.

    uv run --script tools/alcove/build.py

Writes app/static/alcove/. Takes a few minutes and wants a GPU. Nothing in
the app needs this at run time; run it after changing the model or the
textures, and commit what it writes. The other files here are the kit the
room is made from (kit.py), the room itself (room.py), the painted and
carved textures (textures.py), the light (bake.py) and the packing
(export.py).

--steps picks stages, so `--steps model,pack` re-packs without baking (only
right when the model has not changed). --preview renders one picture and stops.
"""

# %%
# imports

import argparse
import os
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import numpy as np  # noqa: E402

STEPS = ("textures", "model", "bake", "pack")

# %%
# stages


def model(work, size):
    import kit
    import room

    scene = room.build(dict(np.load(os.path.join(work, "textures", "relief.npz"))))
    data = kit.finish(scene, size)
    rows = [describe_row(scene, r, size) for r in scene.rows]
    for table in scene.meta["tables"]:
        table["lm"] = table_light(scene.patches[table.pop("top")], table)
    info = dict(meta=scene.meta, rows=rows, windows=scene.windows,
                flames=[[round(float(v), 4) for v in f] for f in scene.flames])
    return scene, data, info


def describe_row(scene, row, size):
    """A shelf row as the page wants it: where it is, and which rectangle of
    the lightmap holds the light that falls on books standing there."""
    x, y, w, h = scene.patches[row["probe"]]["rect"]
    return dict(bay=row["bay"], row=row["row"], o=row["o"].round(4).tolist(), r=row["r"].round(5).tolist(),
                n=row["n"].round(5).tolist(), w=round(row["w"], 4), h=round(row["h"], 4), depth=row["depth"],
                lm=[round(v / size, 6) for v in (x + 0.5, y + 0.5, w - 1, h - 1)])


def table_light(patch, table):
    """Lightmap position at a few places on a table top, in its own axes."""
    p = patch["P"].reshape(-1, 3) - np.array(table["o"])
    local = np.stack([p @ np.array(table["r"]), p @ np.array(table["n"])], 1)
    spots = {}
    for name, at in (("left", (-0.27, 0.02)), ("right", (0.27, 0.02)), ("front", (0.0, 0.36))):
        spots[name] = patch["lm"].reshape(-1, 2)[np.argmin(((local - at) ** 2).sum(1))].round(5).tolist()
    return spots


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--work", default=os.path.join(tempfile.gettempdir(), "book-bot-alcove"),
                        help="folder for the big intermediate files")
    parser.add_argument("--out", default=os.path.join(HERE, "..", "..", "app", "static", "alcove"))
    parser.add_argument("--steps", default=",".join(STEPS))
    parser.add_argument("--size", type=int, default=4096, help="lightmap size")
    parser.add_argument("--samples", type=int, default=160)
    parser.add_argument("--preview", metavar="PNG", help="render one picture of the model and stop")
    args, _ = parser.parse_known_args()
    steps = args.steps.split(",")
    os.makedirs(os.path.join(args.work, "textures"), exist_ok=True)
    os.makedirs(args.out, exist_ok=True)

    if "textures" in steps:
        import textures
        textures.build(os.path.join(args.work, "textures"))
    scene, data, info = model(args.work, args.size)
    if args.preview:
        import bake
        bake.preview(args.work, data, info, os.path.abspath(args.preview))
        return
    if "bake" in steps:
        import bake
        bake.lightmaps(args.work, data, info, args.size, args.samples)
        bake.reflections(args.work, data, info, 64)
    if "pack" in steps:
        import export
        export.textures(args.work, args.out)
        info["light"] = export.light(scene, args.work, args.out, args.size)
        export.geometry(scene, data, info, args.out)


# %%
# run

if __name__ == "__main__":
    main()

# %%
