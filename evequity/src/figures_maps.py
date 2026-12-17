"""
every map figure of the paper, drawn from the tables in results/tables.

section 1: origin, receptor and net-status maps, net status by road class,
and the share of each block group's receptor nox from out-of-region commuters. section 2: for
origin per resident and receptor per km2, a 2x2 of map, all nine counties, rural + town and
city + suburban group bars, in a within-locale and a region-wide version. every multi-panel
figure is also saved panel by panel, and suggested captions go to captions.txt. the
vulnerability maps show the three-factor index, each factor, the index against net status and
the hotspots where vulnerable block groups are top-quartile net receivers.
"""
import logging

import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.cm import ScalarMappable
from matplotlib.colors import BoundaryNorm, LinearSegmentedColormap, ListedColormap, LogNorm, Normalize, SymLogNorm
from matplotlib.lines import Line2D
from matplotlib.patches import Patch, Rectangle
from matplotlib.ticker import FuncFormatter

from . import config as cfg
from .analysis_sociodemo import ALL, OUT as GROUPS
from .analysis_stats import DIMS, OUT as STATS
from .data_demographics import load_geo, road_classes

log = logging.getLogger(__name__)
DPI = 300
METRICS = {
    "origin": dict(col="origin_pc", cmap=None, outline="#d9822b", num="02",
                   unit="g NOx per resident per weekday", name="origin NOx per resident",
                   cue=("Their Commutes Emit Less NOx Per Person", "Their Commutes Emit More NOx Per Person")),
    "receptor": dict(col="receptor_km2", cmap=None, outline="#1f5294", num="03",
                     unit="g NOx per km² of land per weekday", name="receptor NOx per km² of land",
                     cue=("Less NOx Released Where They Live", "More NOx Released Where They Live")),
}

# text sizes in points
FS_PANEL, FS_TICK, FS_LABEL, FS_BAR, FS_COUNTY, FS_LEGEND = 20, 15, 16, 15, 12.5, 15

TXT, TXT2, GRID, SURF, NODATA, FRAME = "#0b0b0b", "#3d3c39", "#e4e3df", "#ffffff", "#c9c8c3", "#5f5e5a"
C_UP, C_DOWN = "#eb6834", "#2a78d6"
BLUE_STOPS = ["#ffffff", "#cfe0f7", "#8fb8ec", "#4a8ddc", "#2166ac", "#0d3b75"]
RED_STOPS = ["#ffffff", "#f9d3c8", "#f19a80", "#de5a44", "#b2182b", "#6e0f1b"]
PURPLE_STOPS = ["#ffffff", "#e3dcf2", "#bfaee3", "#9079c9", "#5e47a8", "#36246e"]
BLUE_CMAP = LinearSegmentedColormap.from_list("blue", BLUE_STOPS)
RED_CMAP = LinearSegmentedColormap.from_list("red", RED_STOPS)
NET_CMAP = LinearSegmentedColormap.from_list("net", BLUE_STOPS[::-1] + RED_STOPS[1:])
PURPLE_CMAP = LinearSegmentedColormap.from_list("purple", PURPLE_STOPS)
ROAD_ORDER = ["primary", "secondary", "none"]
ROAD_LABEL = {"primary": "Primary road (freeway)", "secondary": "Secondary road only", "none": "No major road"}
ROAD_COLORS = ["#2a78d6", "#eda100", "#e34948"]
ROAD_COLOR = "#e8590c"          # freeways on the outside-share map
_mv = tuple(int(x) for x in matplotlib.__version__.split(".")[:2])   # boxplot keyword changed in 3.10
HORIZ = {"orientation": "horizontal"} if _mv >= (3, 10) else {"vert": False}


# number with a real minus sign
def fmt(v):
    a = abs(v)
    if a == 0:
        return "0"
    s = f"{a:,.0f}" if a >= 10 else f"{a:g}"
    return ("−" if v < 0 else "") + s


TICK_FMT = FuncFormatter(lambda v, _: fmt(v))


# 1-2-5 ticks inside a range
def log_ticks(lo, hi, max_n=7):
    c = [m * 10.0 ** e for e in range(-4, 6) for m in (1, 2, 5)]
    t = [x for x in c if lo <= x <= hi]
    if len(t) > max_n:
        t = [x for x in t if f"{x:g}".lstrip("0.").startswith("1")]
    return t


# write png and close
def save(fig, path):
    fig.savefig(path, dpi=DPI, facecolor=SURF, bbox_inches="tight", pad_inches=0.08)
    plt.close(fig)
    print("  wrote", path)


# county shapes from block groups
def counties_of(geo):
    return geo[geo.on_map].assign(c=geo.block_group.str[:5]).dissolve(by="c")


COUNTY_LW = 3.6       # county borders, main map
COUNTY_DARK = "#1c1b19"
WEST = {"06097", "06041", "06075", "06081"}          # sonoma, marin, san francisco, san mateo
EAST = {"06055", "06095", "06013", "06001", "06085"}  # napa, solano, contra costa, alameda, santa clara


# push labels apart vertically
def spread(ys, gap, lo, hi):
    order = np.argsort(-np.asarray(ys))
    y = [min(ys[i], hi) for i in order]
    for k in range(1, len(y)):
        y[k] = min(y[k], y[k - 1] - gap)
    if y and y[-1] < lo:
        y[-1] = lo
        for k in range(len(y) - 2, -1, -1):
            y[k] = max(y[k], y[k + 1] + gap)
    out = np.empty(len(ys))
    out[order] = y
    return out


# block groups, roads, outlines, counties
def layers(ax, g, col, cmap, norm, counties, outline, roads, fine=False):
    g.plot(ax=ax, color=NODATA, linewidth=0)
    show = g[np.isfinite(g[col])]
    show.plot(ax=ax, column=col, cmap=cmap, norm=norm, linewidth=0.15 if fine else 0.03, edgecolor="#e0e0e0")
    if roads is not None:
        roads.plot(ax=ax, color=ROAD_COLOR, linewidth=2.4 if fine else 1.6, zorder=3)
    if outline is not None and len(outline[0]):
        outline[0].boundary.plot(ax=ax, color=outline[1], linewidth=2.2 if fine else 1.4, zorder=4)
    counties.boundary.plot(ax=ax, color=COUNTY_DARK, linewidth=COUNTY_LW * 0.75 if fine else COUNTY_LW, zorder=5)


# label size in points
def _text_pt(s, fs):
    from matplotlib.textpath import TextToPath
    from matplotlib.font_manager import FontProperties
    w, h, d = TextToPath().get_text_width_height_descent(s, FontProperties(size=fs, weight="bold"), ismath=False)
    return w, h + d


# x range of land in a band
def _x_extent(geom, ylo, yhi):
    from shapely.geometry import box as sbox
    q = geom.intersection(sbox(-1e9, ylo, 1e9, yhi))
    return None if q.is_empty else q.bounds


# where each county touches the edge
def _label_anchors(counties, union, side_of):
    out = {}
    for name, row in counties.iterrows():
        side = side_of(name, row)
        gx0, gy0, gx1, gy1 = row.geometry.bounds
        cy = row.geometry.representative_point().y
        best = None
        for yy in np.linspace(gy0, gy1, 60)[1:-1]:
            band = (yy - 1500, yy + 1500)
            ce, ue = _x_extent(row.geometry, *band), _x_extent(union, *band)
            if ce is None:
                continue
            edge_c, edge_u = (ce[0], ue[0]) if side == "w" else (ce[2], ue[2])
            if abs(edge_c - edge_u) < 300:                       # this county is the outer land here
                score = abs(yy - cy)
                if best is None or score < best[0]:
                    best = (score, yy, edge_c)
        if best is None:                                         # fall back to the county's own edge
            best = (0, cy, gx0 if side == "w" else gx1)
        out[name] = (side, best[1], best[2])
    return out


# map with county names; returns the free bottom-left corner
def draw_map(ax, g, col, cmap, norm, counties, label_counties=True, frame=True, outline=None, roads=None,
             corner=True, label_fs=None):
    g = g[g.on_map]
    layers(ax, g, col, cmap, norm, counties, outline, roads)
    union = counties.geometry.union_all() if hasattr(counties.geometry, "union_all") else counties.unary_union
    x0, y0, x1, y1 = g.total_bounds
    w, h = x1 - x0, y1 - y0
    ylo, yhi = y0 - 0.015 * h, y1 + 0.015 * h
    ax.set_ylim(ylo, yhi)
    ax.set_aspect("equal")
    fs = label_fs or FS_COUNTY
    mid = (x0 + x1) / 2
    anchors = {}
    if label_counties:
        side_of = lambda n, r: ("w" if n in WEST else "e") if n in WEST | EAST else \
            ("w" if r.geometry.representative_point().x < mid else "e")
        anchors = _label_anchors(counties, union, side_of)
    sizes = {n: _text_pt(cfg.COUNTIES[n], fs) for n in anchors}
    lx0, lx1 = x0 - 0.05 * w, x1 + 0.05 * w
    for _ in range(4):                                   # limits depend on label size in data units: iterate
        ax.set_xlim(lx0, lx1)
        ax.apply_aspect()
        pos = ax.get_position()
        k = (lx1 - lx0) / (pos.width * ax.figure.get_figwidth() * 72)   # data units per point
        placed = {}
        ys = {s: spread([anchors[n][1] for n in anchors if anchors[n][0] == s],
                        gap=1.5 * fs * k, lo=ylo, hi=yhi) for s in ("w", "e")}
        for s in ("w", "e"):
            for n, yy in zip([n for n in anchors if anchors[n][0] == s], ys[s]):
                tw, th = sizes[n]
                ex = anchors[n][2] + (-1 if s == "w" else 1) * 5 * k
                placed[n] = (s, ex, yy, tw * k, th * k)
        left = min([x0] + [p[1] - p[3] for p in placed.values() if p[0] == "w"])
        right = max([x1] + [p[1] + p[3] for p in placed.values() if p[0] == "e"])
        nlx0, nlx1 = left - 6 * k, right + 6 * k
        if abs(nlx0 - lx0) < 1 and abs(nlx1 - lx1) < 1:
            break
        lx0, lx1 = nlx0, nlx1
    ax.set_xlim(lx0, lx1)
    ax._mapinfo = dict(union=union, placed=placed, k=k, lx0=lx0, lx1=lx1, ylo=ylo, yhi=yhi, h=h)
    box = None
    if corner:
        # biggest free box in the bottom-left corner (any shape between tall and square)
        y_0 = ylo + 0.01 * h
        x_0 = lx0 + 0.01 * (lx1 - lx0)
        best = 0
        for frac in np.linspace(0.9, 0.2, 71):
            hh = frac * h
            band = _x_extent(union, y_0, y_0 + hh + 6 * k)
            occ = [band[0] if band else lx1] + [p[1] - p[3] for p in placed.values()
                   if p[0] == "w" and p[2] - p[4] < y_0 + hh + 6 * k and p[2] + p[4] > y_0]
            ww = min(min(occ) - 10 * k - x_0, hh)
            if ww > 0.3 * hh and ww * hh > best:
                best, box = ww * hh, (x_0, y_0, ww, hh)
    for n, (s, ex, yy, _, _) in placed.items():
        ax.text(ex, yy, cfg.COUNTIES[n], ha="right" if s == "w" else "left", va="center", fontsize=fs, color=TXT,
                fontweight="bold", zorder=7)
        if abs(yy - anchors[n][1]) > 0.5 * fs * k:      # nudged to avoid a neighbour: short tick to the county
            ax.plot([ex, anchors[n][2]], [yy, anchors[n][1]], color="#5f5e5a", lw=0.9, zorder=6)
    ax.set_xticks([]); ax.set_yticks([]); ax.set_xlabel(""); ax.set_ylabel("")
    for sp in ax.spines.values():
        sp.set_visible(frame); sp.set_color("#8a8984"); sp.set_linewidth(0.8)
    return box


LEGEND_STYLE = "hist"             # map legend: "hist" (colour strip with a histogram) or "bar"


# note in an empty top corner
def place_note(ax, note, fs=None):
    fs = fs or FS_TICK + 1
    mi = ax._mapinfo
    k, h = mi["k"], mi["h"]
    lines = note.split("\n")
    W = max(_text_pt(t, fs)[0] for t in lines) * k
    H = len(lines) * fs * 1.3 * k
    y1 = mi["yhi"] - 0.01 * h
    y0 = y1 - H - 6 * k
    band = _x_extent(mi["union"], y0, y1)
    for side in ("e", "w"):
        lab = [p for p in mi["placed"].values() if p[0] == side and p[2] - p[4] < y1 and p[2] + p[4] > y0]
        if side == "e":
            occ = max([band[2] if band else mi["lx0"]] + [p[1] + p[3] for p in lab])
            x = mi["lx1"] - 0.01 * (mi["lx1"] - mi["lx0"])
            ok = x - W >= occ + 10 * k
            ha = "right"
        else:
            occ = min([band[0] if band else mi["lx1"]] + [p[1] - p[3] for p in lab])
            x = mi["lx0"] + 0.01 * (mi["lx1"] - mi["lx0"])
            ok = x + W <= occ - 10 * k
            ha = "left"
        if ok:
            ax.text(x, y1, note, ha=ha, va="top", fontsize=fs, color=TXT, fontweight="bold", linespacing=1.2,
                    multialignment=ha, zorder=9)
            return True
    return False


# colour legend in the empty corner (histogram or bar)
def corner_legend(fig, ax, box, cmap, norm, values, label, ticks, style, note=None, extend="neither",
                  tick_fmt=TICK_FMT):
    holder = ax.inset_axes(box, transform=ax.transData)
    holder.axis("off")
    top = 0.97
    if note and not place_note(ax, note):
        place_note(ax, note.replace("\n", " ", 1), fs=FS_TICK - 2) or \
            holder.text(0.0, 1.0, note, transform=holder.transAxes, ha="left", va="top", fontsize=FS_TICK - 2,
                        color=TXT, fontweight="bold")
        top = 0.97 if ax.texts[-1].get_transform() != holder.transAxes else 0.85
    # scale label written flat at the top of the corner (nothing sticks out of the map)
    box_pt = box[3] / ax._mapinfo["k"]
    head = label + ("\nBars = number of block groups" if style == "hist" else "")
    holder.text(0.0, top, label, transform=holder.transAxes, ha="left", va="top", fontsize=FS_TICK - 1,
                color=TXT, linespacing=1.15)
    if style == "hist":
        y_it = top - (label.count("\n") + 1) * (FS_TICK - 1) * 1.15 / box_pt
        holder.text(0.0, y_it - 0.01, "Bars = number of block groups", transform=holder.transAxes, ha="left",
                    va="top", fontsize=FS_TICK - 3, color=TXT2, style="italic")
    top -= (head.count("\n") + 1) * (FS_TICK - 1) * 1.2 / box_pt + 0.04
    if style == "bar":
        cax = holder.inset_axes([0.30, 0.03, 0.12, top - 0.03])
        cb = fig.colorbar(ScalarMappable(norm=norm, cmap=cmap), cax=cax, orientation="vertical", extend=extend)
        if ticks is not None:
            cb.set_ticks(ticks)
        cb.ax.yaxis.set_major_formatter(tick_fmt)
        cb.ax.yaxis.set_minor_formatter(FuncFormatter(lambda v, _: ""))
        cb.ax.yaxis.set_ticks_position("left"); cb.ax.yaxis.set_label_position("left")
        cb.ax.tick_params(labelsize=FS_TICK, colors=TXT, length=4)
        cb.outline.set_linewidth(0.6)
        return
    # histogram in the normalised colour space, so the bars line up with the colour strip
    v = np.asarray(values, float)
    v = v[np.isfinite(v)]
    u = np.clip(np.asarray(norm(v), float), 0, 1)
    nb = 24
    cnt, edges = np.histogram(u, bins=nb, range=(0, 1))
    mids = (edges[:-1] + edges[1:]) / 2
    cax = holder.inset_axes([0.30, 0.03, 0.08, top - 0.03])
    cax.imshow(np.linspace(0, 1, 256)[:, None], cmap=cmap, aspect="auto", origin="lower", extent=(0, 1, 0, 1))
    cax.set_xlim(0, 1); cax.set_ylim(0, 1); cax.set_xticks([])
    if ticks is not None:
        tk = [t for t in ticks if norm.vmin <= t <= norm.vmax]
        cax.set_yticks([float(norm(t)) for t in tk])
        cax.set_yticklabels([tick_fmt(t, None) for t in tk])
    cax.tick_params(axis="y", labelsize=FS_TICK, colors=TXT, length=4)
    for sp in cax.spines.values():
        sp.set_linewidth(0.6)
    hax = holder.inset_axes([0.40, 0.03, 0.58, top - 0.03])
    hax.barh(mids, cnt, height=1 / nb * 0.88, color=cmap(mids), edgecolor="#8a8984", linewidth=0.4)
    hax.set_ylim(0, 1); hax.set_yticks([])
    hax.set_xlim(0, cnt.max() * 1.08)
    hax.set_xticks([])
    for sp in hax.spines.values():
        sp.set_visible(False)


# horizontal colourbar under a map
def cbar_below(fig, ax, cmap, norm, label, ticks=None, extend="neither", tick_fmt=TICK_FMT):
    cax = ax.inset_axes([0.06, -0.075, 0.88, 0.035])
    cb = fig.colorbar(ScalarMappable(norm=norm, cmap=cmap), cax=cax, orientation="horizontal", extend=extend)
    if ticks is not None:
        cb.set_ticks(ticks)
    cb.ax.xaxis.set_major_formatter(tick_fmt)
    cb.ax.xaxis.set_minor_formatter(FuncFormatter(lambda v, _: ""))
    cb.ax.tick_params(labelsize=FS_TICK, colors=TXT, length=4)
    cb.outline.set_linewidth(0.6)
    cb.set_label(label, fontsize=FS_LABEL, color=TXT, labelpad=6)
    return cb


# bold panel title
def panel_title(ax, text, sub=None):
    ax.set_title(text, loc="left", fontsize=FS_PANEL, fontweight="bold", color=TXT, pad=30 if sub else 10)
    if sub:
        ax.text(0.0, 1.012, sub, transform=ax.transAxes, fontsize=FS_TICK - 1, color=TXT2, va="bottom")


# stretch four panels to fill their quarters
def fit_2x2(fig, axes, gap=0.012, edge=0.006):
    cells = [(0, 0.5, 0.5, 1), (0.5, 0.5, 1, 1), (0, 0, 0.5, 0.5), (0.5, 0, 1, 0.5)]
    inv = fig.transFigure.inverted()
    for _ in range(3):
        fig.canvas.draw()
        r = fig.canvas.get_renderer()
        for ax, (cx0, cy0, cx1, cy1) in zip(axes, cells):
            cx0 += edge if cx0 == 0 else gap; cy0 += edge if cy0 == 0 else gap
            cx1 -= edge if cx1 == 1 else gap; cy1 -= edge if cy1 == 1 else gap
            ax.apply_aspect()
            act = ax.get_position()
            tb = inv.transform_bbox(ax.get_tightbbox(r))
            # decoration widths around the drawn box
            l, b_, rr, t = act.x0 - tb.x0, act.y0 - tb.y0, tb.x1 - act.x1, tb.y1 - act.y1
            ax.set_position([cx0 + l, cy0 + b_, max(0.05, cx1 - cx0 - l - rr), max(0.05, cy1 - cy0 - b_ - t)])
    kw = dict(transform=fig.transFigure, color=FRAME, linewidth=1.2)
    fig.patches.append(Rectangle((0.002, 0.002), 0.996, 0.996, fill=False, edgecolor=FRAME, linewidth=1.2,
                                 transform=fig.transFigure))
    fig.add_artist(Line2D([0.5, 0.5], [0.002, 0.998], **kw))
    fig.add_artist(Line2D([0.002, 0.998], [0.5, 0.5], **kw))


# thin frame around panels
def frame_box(fig, axes, pad=0.008):
    fig.canvas.draw()
    r = fig.canvas.get_renderer()
    inv = fig.transFigure.inverted()
    bb = [inv.transform_bbox(a.get_tightbbox(r)) for a in axes]
    x0, x1 = min(q.x0 for q in bb) - pad, max(q.x1 for q in bb) + pad
    y0, y1 = min(q.y0 for q in bb) - pad, max(q.y1 for q in bb) + pad
    fig.patches.append(Rectangle((x0, y0), x1 - x0, y1 - y0, fill=False, edgecolor=FRAME, linewidth=1.2,
                                 transform=fig.transFigure))


# colour scales for the three maps
def s1_scales(g):
    sc = {}
    for c in ("origin_kg", "receptor_kg"):
        v = g[c].to_numpy()
        pos = v[np.isfinite(v) & (v > 0)]
        lo, hi = np.percentile(pos, 2), np.percentile(pos, 98)
        sc[c] = (LogNorm(vmin=lo, vmax=hi, clip=True), log_ticks(lo, hi))
    nmax = np.percentile(np.abs(g.net_kg.dropna()), 99)
    nt = [t for t in [-100, -10, -1, 0, 1, 10, 100] if -nmax <= t <= nmax]
    sc["net_kg"] = (SymLogNorm(linthresh=0.1, vmin=-nmax, vmax=nmax, clip=True), nt)
    return sc


S1_PANELS = [
    ("origin_kg", BLUE_CMAP, "(a) Origin emissions", "kg NOx per weekday generated by residents (log scale)", "max", True),
    ("receptor_kg", RED_CMAP, "(b) Receptor emissions", "kg NOx per weekday released in the block group (log scale)", "max", True),
    ("net_kg", NET_CMAP, "(c) Net status (receptor − origin)", "kg NOx per weekday   ← net exporter | net receiver →", "both", True),
]


S1_CORNER_LABEL = {"origin_kg": "kg NOx per weekday\nper block group (log)",
                   "receptor_kg": "kg NOx per weekday\nper block group (log)",
                   "net_kg": "kg NOx per weekday\n\u2190 exporter | receiver \u2192"}


# totals written on each map
def s1_notes(g):
    on = g[g.on_map]
    n = len(on)
    return {"origin_kg": f"Regional total\n{on.origin_kg.sum():,.0f} kg/weekday\nover {n:,} block groups",
            "receptor_kg": f"Regional total\n{on.receptor_kg.sum():,.0f} kg/weekday\nover {n:,} block groups",
            "net_kg": f"{int((on.net_kg > 0).sum()):,} net receivers\n{int((on.net_kg < 0).sum()):,} net exporters\n"
                      f"of {n:,} block groups"}


# origin, receptor and net maps
def s1_maps(g, counties, out):
    sc = s1_scales(g)
    notes = s1_notes(g)                      # totals from the real values, before any display clipping
    gg = g.copy()
    for c in ("origin_kg", "receptor_kg"):
        gg[c] = gg[c].where(gg[c] > 0, sc[c][0].vmin)
    style = LEGEND_STYLE
    # three panels side by side
    fig, axes = plt.subplots(1, 3, figsize=(31, 10.6), facecolor=SURF, gridspec_kw=dict(wspace=0.03))
    for ax, (col, cmap, title, lab, ext, lc) in zip(axes, S1_PANELS):
        norm, ticks = sc[col]
        box = draw_map(ax, gg, col, cmap, norm, counties, label_counties=lc)
        panel_title(ax, title)
        corner_legend(fig, ax, box, cmap, norm, gg.loc[gg.on_map, col], S1_CORNER_LABEL[col], ticks, style,
                      notes[col], ext)
    frame_box(fig, list(axes), pad=0.006)
    save(fig, out / "01_maps_combined.png")
    # each map on its own
    for (col, cmap, title, lab, ext, _), tag in zip(S1_PANELS, ["01a_map_origin", "01b_map_receptor", "01c_map_net"]):
        norm, ticks = sc[col]
        fig, ax = plt.subplots(figsize=(11.5, 10.6), facecolor=SURF)
        box = draw_map(ax, gg, col, cmap, norm, counties, label_counties=True)
        panel_title(ax, title)
        corner_legend(fig, ax, box, cmap, norm, gg.loc[gg.on_map, col], S1_CORNER_LABEL[col], ticks, style,
                      notes[col], ext)
        save(fig, out / f"{tag}.png")
    return sc


# net status box plot by road class
def s1_roads(d, out):
    fig, ax = plt.subplots(figsize=(13, 5.8), facecolor=SURF)
    for s in ("top", "right", "left"):
        ax.spines[s].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    ax.tick_params(colors=TXT, labelsize=FS_TICK, length=0)
    ax.set_xscale("symlog", linthresh=1)
    ax.grid(axis="x", color=GRID, lw=0.8)
    ax.set_axisbelow(True)
    ax.axvline(0, color=TXT, lw=1.3, zorder=1)
    y = np.arange(len(ROAD_ORDER))[::-1]
    lo, hi, rows = 0.0, 0.0, []
    for yi, c, col in zip(y, ROAD_ORDER, ROAD_COLORS):
        v = d.loc[d.road_class == c, "net_kg"].dropna().to_numpy()
        if not len(v):
            continue
        lo, hi = min(lo, np.percentile(v, 5)), max(hi, np.percentile(v, 95))
        ax.boxplot([v], positions=[yi], **HORIZ, widths=0.55, whis=(5, 95), showfliers=False, patch_artist=True,
                   medianprops=dict(color=TXT, lw=2), boxprops=dict(facecolor=col, edgecolor=col, alpha=0.85),
                   whiskerprops=dict(color=col, lw=1.6), capprops=dict(color=col, lw=1.6))
        share = (v > 0).mean() * 100
        ax.text(1.02, yi, f"median {fmt(np.median(v))}\n{share:.0f}% receivers, n={len(v):,}",
                transform=ax.get_yaxis_transform(), va="center", fontsize=FS_TICK - 1, color=TXT2)
        rows.append(dict(road_class=c, n_bg=len(v), median_kg=np.median(v), q25=np.percentile(v, 25),
                         q75=np.percentile(v, 75), pct_net_receivers=share))
    ax.set_xlim(lo * 1.15, hi * 1.15)
    t = [c for c in [-1000, -100, -10, -1, 0, 1, 10, 100, 1000] if lo * 1.05 <= c <= hi * 1.05]
    ax.set_xticks(t)
    ax.set_xticklabels([("−" if c < 0 else "") + f"{abs(c):,}" for c in t])
    ax.set_yticks(y)
    ax.set_yticklabels([ROAD_LABEL[c] for c in ROAD_ORDER], fontsize=FS_LABEL, color=TXT)
    ax.set_xlabel("Net status, kg NOx per weekday (receptor − origin)\n← net exporter          net receiver →",
                  fontsize=FS_LABEL, color=TXT)
    save(fig, out / "02_roads_box.png")
    return pd.DataFrame(rows)


# map of the out-of-region share
def s1_share(g, counties, out, freeways):
    fig, ax = plt.subplots(figsize=(13, 12), facecolor=SURF)
    norm = Normalize(vmin=0, vmax=100)
    draw_map(ax, g, "outside_share_pct", PURPLE_CMAP, norm, counties, frame=False, roads=freeways,
             corner=False, label_fs=FS_COUNTY + 4)
    cbar_below(fig, ax, PURPLE_CMAP, norm, "% of the block group's receptor NOx from out-of-region commuters",
               [0, 20, 40, 60, 80, 100], tick_fmt=FuncFormatter(lambda v, _: f"{v:.0f}%"))
    ax.legend(handles=[Line2D([0], [0], color=ROAD_COLOR, lw=2.5, label="Freeways (TIGER primary roads)"),
                       Patch(facecolor=NODATA, label=f"No value (receptor under {cfg.MIN_RECEPTOR_KG * 1000:g} g)")],
              loc="lower left", frameon=False, fontsize=FS_LEGEND)
    save(fig, out / "03_map_outside_share.png")


# percent label for a bar
def pct_label(v):
    if not np.isfinite(v):
        return "n/a"
    if abs(v) < 0.05:
        return "0%"
    return f"{v:+.1f}%" if abs(v) < 10 else f"{np.sign(v) * np.floor(abs(v) + 0.5):+.0f}%"


# group bars with direction cues
def draw_bars(ax, t, xlabel, cue):
    t = t.reset_index(drop=True)
    vals = t.pct_diff.to_numpy(float)
    m = np.nanmax(np.abs(vals)) if np.isfinite(vals).any() else 10
    m = max(5, np.ceil(m * 1.3 / 5) * 5)
    y = np.arange(len(t))[::-1]
    ax.barh(y, np.nan_to_num(vals), color=[C_UP if v > 0 else C_DOWN for v in np.nan_to_num(vals)], height=0.66)
    for yi, v in zip(y, vals):
        if not np.isfinite(v):
            ax.text(0, yi, "  n/a", va="center", fontsize=FS_BAR, color=TXT2)
            continue
        ax.text(v + (0.015 * 2 * m if v >= 0 else -0.015 * 2 * m), yi, pct_label(v), va="center",
                ha="left" if v >= 0 else "right", fontsize=FS_BAR, color=TXT)
    ax.set_yticks(y)
    ax.set_yticklabels([f"{g}\n(n={p:,.0f})" for g, p in zip(t.group, t.group_pop)], fontsize=FS_BAR, color=TXT,
                       linespacing=1.05)
    n_race = int((t.section == "race").sum())
    if 0 < n_race < len(t):
        ax.axhline(y[n_race - 1] - 0.5, color="#b4b2a9", lw=1.2)
    ax.axvline(0, color=TXT, lw=1.3)
    ax.set_xlim(-m, m)
    ax.set_ylim(-0.6, len(t) - 0.4)
    step = next(s for s in (1, 2, 5, 10, 20, 25, 50, 100, 200) if 2 * m / s <= 8)
    ax.set_xticks(np.arange(-np.floor(m / step) * step, m + 1e-9, step))
    ax.xaxis.set_major_formatter(FuncFormatter(lambda x, _: f"{x:+g}%" if x else "0%"))
    ax.grid(axis="x", color=GRID, lw=0.8)
    ax.set_axisbelow(True)
    for s in ("top", "right", "left"):
        ax.spines[s].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    ax.tick_params(axis="x", colors=TXT, labelsize=FS_TICK)
    ax.tick_params(axis="y", length=0)
    # direction cue above the bars: which side means more emissions for the group
    import matplotlib.transforms as mtrans
    tr = mtrans.blended_transform_factory(ax.transData, ax.transAxes)
    lo_txt, hi_txt = cue
    # wrap a cue onto two balanced lines
    def two(t):
        w = t.split()
        k = min(range(1, len(w)), key=lambda i: abs(len(" ".join(w[:i])) - len(" ".join(w[i:]))))
        return " ".join(w[:k]) + "\n" + " ".join(w[k:])
    for x, ha, col, sub in [(-0.03 * m, "right", C_DOWN, "\u25C0  " + two(lo_txt).replace("\n", "\n    ")),
                            (0.03 * m, "left", C_UP, two(hi_txt) + "  \u25B6")]:
        ax.text(x, 1.015, sub, transform=tr, ha=ha, va="bottom", fontsize=FS_LABEL + 1, color=col,
                fontweight="bold", multialignment=ha, linespacing=1.15)
    ax.set_xlabel(xlabel, fontsize=FS_LABEL, color=TXT, labelpad=10)


# locale map with rural outline
def s2_map(fig, ax, g, counties, rural, spec):
    col = spec["col"]
    v = g.loc[g.on_map, col].to_numpy()
    pos = v[np.isfinite(v) & (v > 0)]
    lo, hi = np.percentile(pos, 2), np.percentile(pos, 98)
    norm = LogNorm(vmin=lo, vmax=hi, clip=True)
    gg = g.assign(**{col: g[col].where(~(g[col] <= 0), lo)})
    box = draw_map(ax, gg, col, spec["cmap"], norm, counties, frame=False, outline=(rural, spec["outline"]),
                   label_fs=FS_COUNTY + 4)
    unit = spec["unit"].replace(" per weekday", "\nper weekday")
    corner_legend(fig, ax, box, spec["cmap"], norm, gg.loc[gg.on_map, col], f"{unit} (log)", log_ticks(lo, hi),
                  LEGEND_STYLE, None, "both")
    ax.legend(handles=[Line2D([0], [0], color=spec["outline"], lw=2.2, label="Rural + Town block groups (NCES)"),
                       Patch(facecolor=NODATA, label="No value")],
              loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=2, frameon=False, fontsize=FS_LEGEND)
    return lo, hi


# x-axis label for a bar panel
def xlab(spec, panel, version):
    where = {ALL: "all nine counties", cfg.LOCALES[0]: "Rural + Town block groups",
             cfg.LOCALES[1]: "City + Suburban block groups"}[panel]
    ref = "same locale" if (version == "within" or panel == ALL) else "whole region"
    return f"% difference in {spec['name']}, {where}\n(compared with {ref}: all residents for race, everyone else for other groups)"


# 2x2 figure and single panels
def s2_figures(g, counties, rural, res, spec, out):
    key, num = spec["key"], spec["num"]
    for version in ("within", "regional"):
        sub = res[res.version == version]
        fig = plt.figure(figsize=(26, 27), facecolor=SURF)
        ax_a = fig.add_axes([0.0, 0.565, 0.49, 0.425])
        ax_b = fig.add_axes([0.70, 0.565, 0.29, 0.39])
        ax_c = fig.add_axes([0.19, 0.03, 0.29, 0.40])
        ax_d = fig.add_axes([0.70, 0.03, 0.29, 0.40])
        s2_map(fig, ax_a, g, counties, rural, spec)
        for ax, panel in [(ax_b, ALL), (ax_c, cfg.LOCALES[0]), (ax_d, cfg.LOCALES[1])]:
            draw_bars(ax, sub[sub.panel == panel], xlab(spec, panel, version), spec["cue"])
        fit_2x2(fig, [ax_a, ax_b, ax_c, ax_d])
        save(fig, out / f"{num}_{key}_locale_{version}.png")
    # panel by panel
    fig, ax = plt.subplots(figsize=(13, 14), facecolor=SURF)
    s2_map(fig, ax, g, counties, rural, spec)
    save(fig, out / f"{num}a_{key}_map.png")
    singles = [("b", ALL, "within", "all")]
    for version in ("within", "regional"):
        singles += [("c", cfg.LOCALES[0], version, f"rural_{version}"), ("d", cfg.LOCALES[1], version, f"urban_{version}")]
    for letter, panel, version, tag in singles:
        sub = res[(res.version == version) & (res.panel == panel)]
        fig, ax = plt.subplots(figsize=(12, 0.8 * len(sub) + 2.4), facecolor=SURF)
        draw_bars(ax, sub, xlab(spec, panel, version), spec["cue"])
        save(fig, out / f"{num}{letter}_{key}_{tag}.png")


# block groups with results, as a map layer
def load_map_table():
    geo = load_geo()
    d = pd.read_csv(cfg.TABLES / "bg_results.csv", dtype={"block_group": str, "tract": str, "county": str})
    d = d.drop(columns=[c for c in ("ALAND", "land_km2", "on_map") if c in d.columns])
    return geo.merge(d, on="block_group", how="left"), geo


# figures and captions for section 1
def section1(g, geo, counties):
    out = cfg.FIGURES / "section_1"
    out.mkdir(parents=True, exist_ok=True)
    s1_maps(g, counties, out)
    s1_roads(g, out)
    s1_share(g, counties, out, road_classes(geo)[1])
    (out / "captions.txt").write_text(
        "Figure 1. Commute NOx by block group, kg per weekday, all commuters including those with one end "
        "outside the region. (a) Origin: NOx generated by commuters living in the block group. (b) Receptor: "
        "NOx released inside the block group. (c) Net status, receptor minus origin: red = net receiver, blue = "
        "net exporter. Totals are not normalized by population or area. (a) and (b) use log colour scales "
        "clipped at their 2nd and 98th percentiles; (c) uses a symmetric log scale clipped at the 99th "
        "percentile of |net|. Light-duty commute NOx, running and cold start, LODES 2022 S000-weighted, "
        "EMFAC2025.\n\n"
        "Figure 2. Net status (receptor minus origin, kg NOx per weekday) by major-road presence. Box = "
        "interquartile range, line = median, whiskers = 5th to 95th percentile, outliers not drawn; symmetric log "
        "axis. Primary = a TIGER S1100 road crosses the block group; secondary = S1200 only.\n\n"
        "Figure 3. Share of each block group's receptor NOx from commuters who live outside the nine counties "
        "and work inside, or live inside and work outside. Grey = receptor under "
        f"{cfg.MIN_RECEPTOR_KG * 1000:g} g per weekday.\n")


# figures and captions for section 2
def section2(g, counties):
    out = cfg.FIGURES / "section_2"
    out.mkdir(parents=True, exist_ok=True)
    rural = g[(g.locale == cfg.LOCALES[0]) & g.on_map]
    rural = rural.dissolve() if len(rural) else rural
    captions = []
    for key, cmap in [("origin", BLUE_CMAP), ("receptor", RED_CMAP)]:
        spec = dict(METRICS[key], key=key, cmap=cmap)
        res = pd.read_csv(GROUPS / f"{key}_locale_groups.csv")
        s2_figures(g, counties, rural, res, spec, out)
        ages = "under 5 and over 64 (B01001), " if key == "receptor" else ""
        captions.append(
            f"Figure {spec['num']}. {spec['name'][0].upper() + spec['name'][1:]} by group and NCES locale, all "
            "commuters. (A) Map, log colour scale clipped at the 2nd and 98th percentiles; outlined = Rural + Town "
            "block groups. (B) All nine counties, (C) Rural + Town, (D) City + Suburban: % difference in "
            f"population-weighted {spec['name']} for 8 race and ethnicity groups (ACS B03002), low income (<2x "
            f"poverty, C17002), less than high school (25+, B15003), {ages}EJScreen high Demographic Index (>= "
            f"{cfg.DI_HIGH}th California percentile) and CES 5.0 disadvantaged (tract percentile >= {cfg.CES_TOP}). "
            "Race and ethnicity are compared with all residents, other groups with everyone else. Within version: C "
            "and D compare with the same locale; regional version: with the region-wide reference used in B. "
            "n = group population. Each panel has its own x-range.\n")
    (out / "captions.txt").write_text("\n".join(captions))


# categorical map with a legend in the empty corner
def class_map(g, col, colors, names, counties, path):
    fig, ax = plt.subplots(figsize=(11.5, 10.6), facecolor=SURF)
    keys = sorted(colors)
    cmap = ListedColormap([colors[k] for k in keys])
    norm = BoundaryNorm(np.arange(len(keys) + 1) - 0.5, len(keys))
    gg = g.assign(_c=g[col].map({k: i for i, k in enumerate(keys)}))
    draw_map(ax, gg, "_c", cmap, norm, counties, corner=False)
    ax.legend(handles=[Patch(facecolor=colors[k], label=names[k]) for k in keys]
              + [Patch(facecolor=NODATA, label=f"under {cfg.STATS_MIN_POP} residents")],
              loc="upper center", bbox_to_anchor=(0.5, 0.0), ncol=3 if len(keys) > 4 else 2, frameon=False,
              fontsize=FS_LEGEND)                     # below the map so it never covers land
    save(fig, path)


# vulnerability index, factors, bivariate and hotspots
def vulnerability_maps(geo, counties):
    out = cfg.FIGURES / "vulnerability"
    out.mkdir(parents=True, exist_ok=True)
    for scn in cfg.ROUTE_SETS:
        t = pd.read_csv(STATS / f"bg_stats_table_{scn}.csv", index_col=0)
        t.index = t.index.astype(str).str.zfill(12)
        keep = ["vuln_idx", "net"] + [c for c, _ in DIMS]
        g = geo.merge(t[keep], left_on="block_group", right_index=True, how="left")
        if scn == "b":                                       # index and factors do not depend on the scenario
            class_map(g, "vuln_idx", {0: "#f1f1f1", 1: "#fdd49e", 2: "#ef6548", 3: "#7f0000"},
                      {k: f"{k} factor{'s' if k != 1 else ''}" for k in range(4)}, counties,
                      out / "m1_vulnerability_index.png")
            fig, axes = plt.subplots(1, 3, figsize=(31, 11.5), facecolor=SURF)
            for ax, (c, lab) in zip(axes, DIMS):
                draw_map(ax, g, c, PURPLE_CMAP, Normalize(0, 1), counties, label_counties=ax is axes[0], corner=False)
                panel_title(ax, lab)
                cbar_below(fig, ax, PURPLE_CMAP, Normalize(0, 1), "share of residents", [0, .25, .5, .75, 1],
                           tick_fmt=FuncFormatter(lambda v, _: f"{v:.0%}"))
            save(fig, out / "m2_vulnerability_factors.png")
        # bivariate: tier (0-1, 2, 3) x net-status tercile
        v = pd.cut(g.vuln_idx, [-1, 1, 2, 3], labels=False)
        q = pd.qcut(g.net.rank(method="first"), 3, labels=False)
        g["bi"] = (v * 3 + q).where(v.notna() & q.notna())
        pal = ["#e8e8e8", "#b0d5df", "#64acbe", "#e4acac", "#ad9ea5", "#627f8c", "#c85a5a", "#985356", "#574249"]
        names = {k: f"{['0-1', '2', '3'][k // 3]} factors, {['exporter', 'middle', 'receiver'][k % 3]} tercile"
                 for k in range(9)}
        class_map(g, "bi", dict(enumerate(pal)), names, counties, out / f"m3_bivariate_{scn}.png")
        top = g.net >= g.net.quantile(.75)
        vul = g.vuln_idx >= 2
        g["hot"] = np.select([vul & top, vul & ~top, ~vul & top], [3, 2, 1], 0).astype(float)
        g.loc[g.vuln_idx.isna(), "hot"] = np.nan
        class_map(g, "hot", {0: "#eeeeee", 1: "#9ecae1", 2: "#fdae6b", 3: "#b30000"},
                  {0: "neither", 1: "top-quartile net receiver only", 2: "vulnerable (2+ factors) only",
                   3: "vulnerable and top-quartile net receiver"}, counties, out / f"m4_hotspots_{scn}.png")
        g[g.hot == 3].drop(columns="geometry").sort_values("net", ascending=False).head(50) \
            .merge(t, left_on="block_group", right_index=True, suffixes=("", "_t")) \
            .to_csv(STATS / f"hotspots_{scn}.csv", index=False)


# every map figure
def run_figures():
    g, geo = load_map_table()
    counties = counties_of(geo)
    section1(g, geo, counties)
    section2(g, counties)
    vulnerability_maps(geo, counties)
