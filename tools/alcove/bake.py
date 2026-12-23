"""Path-trace the room's light with Blender's Cycles.

The light is baked once per source (sun, sky, candles, fire), so the page
can mix any time of day from two textures instead of lighting anything.
"""

import math
import os

import bpy
import numpy as np
from kit import MATERIALS, PANELLING, PROBE, SHELL, SHELVES
from mathutils import Vector

FLAT = dict(gold=(0.62, 0.38, 0.12), plain=(0.55, 0.50, 0.42), leather=(0.10, 0.035, 0.022), brick=(0.16, 0.075, 0.05),
            orn=(0.30, 0.175, 0.06), cloth=(0.030, 0.085, 0.095), mirror=(0.30, 0.27, 0.22))
TEXTURED = ("wood", "marble", "floor", "fresco", "panel")
SHINE = dict(floor=0.10, marble=0.28, wood=0.38)


def to_blender(v):
    """The room is y up, Blender is z up."""
    return np.stack([v[..., 0], -v[..., 2], v[..., 1]], -1)


def vec(p):
    return Vector((p[0], -p[2], p[1]))


class Studio:
    """The room set up in an empty Blender scene. `glossy` gives the metals
    and polish their shine: wanted for reflections, not for lightmaps."""

    def __init__(self, work, data, info, samples, glossy):
        bpy.ops.wm.read_factory_settings(use_empty=True)
        self.work, self.data, self.info, self.glossy = work, data, info, glossy
        self.scene = bpy.context.scene
        self.scene.render.engine = "CYCLES"
        prefs = bpy.context.preferences.addons["cycles"].preferences
        for kind in ("METAL", "OPTIX", "HIP", "ONEAPI"):
            try:
                prefs.compute_device_type = kind
            except TypeError:
                continue
            prefs.get_devices()
            for d in prefs.devices:
                d.use = d.type == kind
            self.scene.cycles.device = "GPU"
            break
        c = self.scene.cycles
        c.samples, c.use_adaptive_sampling = samples, False
        c.max_bounces, c.diffuse_bounces, c.glossy_bounces = 8, 6, 4
        c.use_light_tree, c.sample_clamp_indirect = True, 6
        self.materials = [self.material(n) for n in MATERIALS]
        spare = np.isin(data["bay"], info["meta"]["spare"])
        part = data["part"]
        self.shell = self.mesh("shell", part == SHELL)
        self.shelves = self.mesh("shelves", (part == SHELVES) & ~spare)
        self.spare_shelves = self.mesh("spare shelves", (part == SHELVES) & spare)
        self.panelling = self.mesh("panelling", part == PANELLING)
        self.probes = self.mesh("probes", part == PROBE)
        for ray in ("camera", "diffuse", "glossy", "transmission", "shadow"):
            setattr(self.probes, f"visible_{ray}", False)   # they measure light, they don't block it
        self.outer_wall()
        self.lights = dict(sun=[], sky=[], candle=[], fire=[])
        self.place_lights()

    def material(self, name):
        m = bpy.data.materials.new(name)
        m.use_nodes = True
        nodes, link = m.node_tree.nodes, m.node_tree.links.new
        surface = nodes["Principled BSDF"]
        surface.inputs["Specular IOR Level"].default_value = 0.5 if self.glossy else 0
        surface.inputs["Roughness"].default_value = SHINE.get(name, 0.5) if self.glossy else 1
        tint = nodes.new("ShaderNodeAttribute")
        tint.attribute_name = "tint"
        mix = nodes.new("ShaderNodeMix")
        mix.data_type, mix.blend_type = "RGBA", "MULTIPLY"
        mix.inputs[0].default_value = 1
        link(tint.outputs["Color"], mix.inputs[6])
        link(mix.outputs[2], surface.inputs["Base Color"])
        if name in TEXTURED:
            self.picture(nodes, link, name, mix.inputs[7])
        elif name == "orn" and self.glossy:
            alpha = nodes.new("ShaderNodeMix")
            alpha.data_type = "RGBA"
            alpha.inputs[6].default_value = (0.035, 0.018, 0.010, 1)
            alpha.inputs[7].default_value = (0.75, 0.46, 0.15, 1)
            tex = self.picture(nodes, link, name, None)
            link(tex.outputs["Alpha"], alpha.inputs[0])
            link(tex.outputs["Alpha"], surface.inputs["Metallic"])
            link(alpha.outputs[2], mix.inputs[7])
        else:
            mix.inputs[7].default_value = (*FLAT[name], 1)
        if self.glossy and name in ("gold", "mirror"):
            surface.inputs["Metallic"].default_value = 1
            surface.inputs["Roughness"].default_value = 0.28
            mix.inputs[7].default_value = (0.80, 0.49, 0.16, 1) if name == "gold" else (0.42, 0.39, 0.34, 1)
        nodes.new("ShaderNodeTexImage").name = "BAKE"
        return m

    def picture(self, nodes, link, name, socket):
        uv, place, tex = (nodes.new(f"ShaderNode{k}") for k in ("UVMap", "Mapping", "TexImage"))
        uv.uv_map = "uv"
        place.inputs["Scale"].default_value, place.inputs["Location"].default_value = (1, -1, 1), (0, 1, 0)
        tex.image = bpy.data.images.load(os.path.join(self.work, "textures", f"{name}.png"))
        tex.image.alpha_mode = "CHANNEL_PACKED"
        link(uv.outputs[0], place.inputs[0])
        link(place.outputs[0], tex.inputs[0])
        if socket:
            link(tex.outputs["Color"], socket)
        return tex

    def mesh(self, name, keep):
        d = self.data
        used, index = np.unique(d["i"][keep], return_inverse=True)
        index = index.reshape(-1, 3)
        me = bpy.data.meshes.new(name)
        me.vertices.add(len(used))
        me.vertices.foreach_set("co", to_blender(d["v"][used]).ravel())
        me.loops.add(index.size)
        me.loops.foreach_set("vertex_index", index.ravel().astype("i4"))
        me.polygons.add(len(index))
        me.polygons.foreach_set("loop_start", np.arange(0, index.size, 3, dtype="i4"))
        me.polygons.foreach_set("material_index", d["m"][keep])
        for layer in ("uv", "lm"):
            me.uv_layers.new(name=layer).data.foreach_set("uv", d[layer][used][index.ravel()].ravel())
        tint = me.color_attributes.new("tint", "FLOAT_COLOR", "POINT")
        tint.data.foreach_set("color", np.concatenate([d["tint"][used], np.ones((len(used), 1), "f4")], 1).ravel())
        me.update()
        me.validate()
        me.normals_split_custom_set_from_vertices(to_blender(d["n"][used]).tolist())
        for m in self.materials:
            me.materials.append(m)
        o = bpy.data.objects.new(name, me)
        self.scene.collection.objects.link(o)
        return o

    def outer_wall(self):
        """A light-tight wall behind everything, open only at the windows."""
        meta, faces = self.info["meta"], []
        n = round(2 * math.pi / meta["step"])
        r, top = (meta["radius"] + 0.52) / math.cos(math.pi / n), 6.4
        open_bays = {round(math.atan2(w["c"][0], -w["c"][2]) / meta["step"]) % n for w in self.info["windows"]}
        for k in range(n):
            turns = ((k + e) * 2 * math.pi / n for e in (-0.5, 0.5))
            a, b = ((math.sin(t) * r, -math.cos(t) * r) for t in turns)
            for y0, y1 in ((0, 0.55), (2.82, top)) if k in open_bays else ((0, top),):
                faces.append([(a[0], y0, a[1]), (b[0], y0, b[1]), (b[0], y1, b[1]), (a[0], y1, a[1])])
            faces.append([(a[0], top, a[1]), (b[0], top, b[1]), (0, top, 0)])
        me = bpy.data.meshes.new("outer wall")
        corners = [vec(p) for f in faces for p in f]
        ends = np.cumsum([0] + [len(f) for f in faces])
        me.from_pydata(corners, [], [list(range(a, b)) for a, b in zip(ends[:-1], ends[1:])])
        self.scene.collection.objects.link(bpy.data.objects.new("outer wall", me))

    def lamp(self, source, kind, at, power, colour, **settings):
        light = bpy.data.lights.new(source, kind)
        light.energy, light.color = power, colour
        for k, v in settings.items():
            setattr(light, k, v)
        o = bpy.data.objects.new(source, light)
        o.location = at
        self.scene.collection.objects.link(o)
        self.lights[source].append(o)
        return o

    def place_lights(self):
        world = bpy.data.worlds.new("world")
        self.scene.world = world
        world.use_nodes = True
        world.node_tree.nodes["Background"].inputs[1].default_value = 0
        sun = self.lamp("sun", "SUN", (0, 0, 0), 22, (1, 0.86, 0.66), angle=math.radians(1.3))
        sun.rotation_euler = vec(self.info["meta"]["sun"]).to_track_quat("Z", "Y").to_euler()
        for w in self.info["windows"]:
            at = vec([a - b * 0.03 for a, b in zip(w["c"], w["n"])])
            sky = self.lamp("sky", "AREA", at, 2.6 * math.pi * w["w"] * w["h"], (0.62, 0.80, 1.0), shape="RECTANGLE",
                            size=w["w"], size_y=w["h"])
            sky.rotation_euler = vec(w["n"]).to_track_quat("-Z", "Y").to_euler()
        for x, y, z, power in self.info["flames"]:
            self.lamp("candle", "POINT", vec((x, y + 0.02, z)), 4.2 * power, (1, 0.62, 0.28), shadow_soft_size=0.018)
        self.lamp("fire", "POINT", vec(self.info["meta"]["fire"]), 150, (1, 0.42, 0.12), shadow_soft_size=0.16)

    def light_only(self, *sources):
        for name, lamps in self.lights.items():
            for lamp in lamps:
                lamp.hide_render = name not in sources


def lightmaps(work, data, info, size, samples):
    """One float image per light source. The spare bays are baked in two
    turns, because their shelves and their panelling share a place."""
    st = Studio(work, data, info, samples, glossy=False)
    image = bpy.data.images.new("bake", size, size, alpha=False, float_buffer=True, is_data=True)
    for m in st.materials:
        node = m.node_tree.nodes["BAKE"]
        node.image = image
        m.node_tree.nodes.active = node
    bake = st.scene.render.bake
    bake.use_pass_direct, bake.use_pass_indirect, bake.use_pass_color = True, True, False
    bake.margin, bake.use_clear = 0, False
    everything = [st.shell, st.shelves, st.spare_shelves, st.panelling, st.probes]
    for o in everything:
        o.data.uv_layers.active = o.data.uv_layers["lm"]
        o.data.uv_layers["lm"].active_render = False
    turns = (([st.shell, st.shelves, st.spare_shelves, st.probes], [st.panelling]),
             ([st.panelling], [st.spare_shelves, st.probes]))
    blank = np.zeros(size * size * 4, "f4")
    for source in st.lights:
        st.light_only(source)
        image.pixels.foreach_set(blank)
        for targets, hidden in turns:
            for o in everything:
                o.hide_render = o in hidden
                o.select_set(o in targets)
            bpy.context.view_layer.objects.active = targets[0]
            bpy.ops.object.bake(type="DIFFUSE", pass_filter={"DIRECT", "INDIRECT"})
        got = np.empty(size * size * 4, "f4")
        image.pixels.foreach_get(got)
        got = got.reshape(size, size, 4)[..., :3]
        np.save(os.path.join(work, f"light_{source}.npy"), got.astype("f2"))
        print(f"baked {source}: mean {got.mean():.4f}", flush=True)


def camera(st, at, width, height):
    data = bpy.data.cameras.new("camera")
    o = bpy.data.objects.new("camera", data)
    st.scene.collection.objects.link(o)
    st.scene.camera = o
    data.clip_start = 0.02
    o.location = vec(at)
    st.scene.render.resolution_x, st.scene.render.resolution_y = width, height
    st.scene.cycles.use_denoising = True
    st.spare_shelves.hide_render = True
    return o


def reflections(work, data, info, samples):
    """What the room looks like from its middle, for gilt and polish."""
    st = Studio(work, data, info, samples, glossy=True)
    eye = camera(st, (0, 1.75, 0.2), 1024, 512)
    eye.data.type, eye.data.panorama_type = "PANO", "EQUIRECTANGULAR"
    eye.rotation_euler = (math.pi / 2, 0, 0)
    settings = st.scene.render.image_settings
    settings.file_format = "OPEN_EXR"
    st.scene.view_settings.view_transform = "Raw"
    for name, sources in (("day", ("sun", "sky")), ("night", ("candle", "fire"))):
        st.light_only(*sources)
        path = os.path.join(work, f"mirror_{name}.exr")
        st.scene.render.filepath = path
        bpy.ops.render.render(write_still=True)
        image = bpy.data.images.load(path)
        w, h = image.size
        got = np.empty(w * h * 4, "f4")
        image.pixels.foreach_get(got)
        np.save(os.path.join(work, f"mirror_{name}.npy"), got.reshape(h, w, 4)[::-1, :, :3])
        print(f"rendered the {name} reflection", flush=True)


def preview(work, data, info, path, eye=(0, 1.5, 1.5), look=(0, 1.5, -3), sources=("candle", "fire", "sky")):
    """A quick render to judge the model by, without going near a browser."""
    st = Studio(work, data, info, 48, glossy=True)
    cam = camera(st, eye, 1200, 800)
    cam.rotation_euler = (vec(look) - vec(eye)).to_track_quat("-Z", "Y").to_euler()
    cam.data.angle = math.radians(82)
    st.scene.view_settings.view_transform = "AgX"
    st.scene.view_settings.exposure = 0.6
    st.light_only(*sources)
    st.scene.render.filepath = path
    bpy.ops.render.render(write_still=True)
