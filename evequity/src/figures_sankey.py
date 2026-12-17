"""
sankey diagrams of who emits commute nox and who lives where it is released, by race.

reads the race-to-race flow matrices from analysis.py. 04a uses only commuters who live and
work inside the nine counties, 04b adds the out-of-region commuters with their own home block
groups' race mix drawn hatched, and 04c puts bay residents and outside residents side by side.
running nox only; each block group's nox is split by its resident mix at both ends.
"""
import logging

import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.colors import to_rgba
from matplotlib.patches import Patch, PathPatch, Rectangle
from matplotlib.path import Path as MPath

from . import config as cfg
from .data_demographics import RACE

log = logging.getLogger(__name__)
RACES = [r for r, _ in RACE]
SHORT = {"NH American Indian / Alaska Native": "NH Am. Indian / Alaska Native",
         "NH Native Hawaiian / Pacific Islander": "NH Native Hawaiian / Pac. Isl."}
RACE_COLORS = dict(zip(RACES, ["#2a78d6", "#eb6834", "#7f77dd", "#1d9e75", "#d4537e", "#888780", "#ba7517",
                               "#e34948"]))
GREY = "#b4b2a9"
TXT, SURF = "#0b0b0b", "#ffffff"
FS_NODE, FS_BAND, FS_HEAD = 15, 12, 17
HATCH = "///"
LABEL_MIN_SHARE = 0.015                     # write kg on a band only if it carries 1.5% of the total


# push labels apart vertically
def spread(ys, gap, lo=-0.02):
    y = list(ys)
    for i in range(1, len(y)):
        y[i] = min(y[i], y[i - 1] - gap)
    if y and y[-1] < lo:
        y[-1] = lo
        for i in range(len(y) - 2, -1, -1):
            y[i] = max(y[i], y[i + 1] + gap)
    return y


# colour and hatch for a node
def node_style(name):
    if name.startswith("Outside | "):
        r = name.split(" | ", 1)[1]
        return dict(color=RACE_COLORS[r], hatch=HATCH, label=r, outside=True)
    r = name.split(" | ", 1)[-1]
    return dict(color=RACE_COLORS.get(r, GREY), hatch=None, label=r, outside=False)


# one sankey: home race to receptor race
def sankey_ax(ax, mat, left_groups=None, gap=0.012, group_gap=0.05, label_gap=0.034):
    mat = mat.loc[mat.sum(axis=1) > 0, mat.sum(axis=0) > 0]
    left, right = list(mat.index), list(mat.columns)
    tot = mat.values.sum()
    n_group_breaks = 0
    if left_groups:
        n_group_breaks = sum(1 for i in range(1, len(left)) if left[i].split(" | ")[0] != left[i - 1].split(" | ")[0])
    lscale = 1 - gap * (len(left) - 1) - group_gap * n_group_breaks
    rscale = 1 - gap * (len(right) - 1)
    ly, ry, y = {}, {}, 1.0
    for i, k in enumerate(left):
        if i and left_groups and k.split(" | ")[0] != left[i - 1].split(" | ")[0]:
            y -= group_gap
        h = mat.loc[k].sum() / tot * lscale
        ly[k] = (y - h, y); y -= h + gap
    y = 1.0
    for k in right:
        h = mat[k].sum() / tot * rscale
        ry[k] = (y - h, y); y -= h + gap
    x0, x1, bw = 0.0, 1.0, 0.035
    lcur, rcur = {k: ly[k][1] for k in left}, {k: ry[k][1] for k in right}
    labels = []
    for a in left:
        st = node_style(a)
        for b in right:
            v = mat.loc[a, b]
            if v <= 0:
                continue
            hl, hr = v / tot * lscale, v / tot * rscale
            y0t, y0b, y1t, y1b = lcur[a], lcur[a] - hl, rcur[b], rcur[b] - hr
            lcur[a], rcur[b] = y0b, y1b
            xa, xb, xm = x0 + bw, x1 - bw, 0.5
            verts = [(xa, y0t), (xm, y0t), (xm, y1t), (xb, y1t), (xb, y1b), (xm, y1b), (xm, y0b), (xa, y0b), (xa, y0t)]
            codes = [MPath.MOVETO] + [MPath.CURVE4] * 3 + [MPath.LINETO] + [MPath.CURVE4] * 3 + [MPath.CLOSEPOLY]
            if st["outside"]:
                ax.add_patch(PathPatch(MPath(verts, codes), facecolor=to_rgba(st["color"], 0.18),
                                       edgecolor=to_rgba(st["color"], 0.85), hatch=HATCH, lw=0))
            else:
                ax.add_patch(PathPatch(MPath(verts, codes), facecolor=st["color"], alpha=0.45, lw=0))
            ym = (y0t + y0b) / 2
            if v / tot >= LABEL_MIN_SHARE and (not labels or labels[-1][1] - ym > 0.026 or labels[-1][3] != a):
                labels.append((xa + 0.06, ym, v, a))
    for x, yy, v, _ in labels:
        ax.text(x, yy, f"{v:,.0f} kg", fontsize=FS_BAND, color=TXT, va="center", ha="left",
                bbox=dict(boxstyle="round,pad=0.15", fc="white", ec="none", alpha=0.8))
    for a in left:
        st = node_style(a)
        ax.add_patch(Rectangle((x0, ly[a][0]), bw, ly[a][1] - ly[a][0], facecolor="white" if st["outside"] else st["color"],
                               edgecolor=st["color"], hatch=HATCH if st["outside"] else None, lw=1.2))
    for b in right:
        ax.add_patch(Rectangle((x1 - bw, ry[b][0]), bw, ry[b][1] - ry[b][0], color=RACE_COLORS.get(b, GREY)))

    # node labels with leader lines when moved
    def labels_side(names, pos, totals, xt, xn, ha):
        want = [np.mean(pos[k]) for k in names]
        got = spread(want, label_gap)
        sgn = -1 if ha == "right" else 1
        for k, yw, yg in zip(names, want, got):
            v = totals[k]
            name = SHORT.get(node_style(k)["label"], node_style(k)["label"])
            moved = abs(yg - yw) > 1e-3
            ax.text(xt + sgn * 0.035 * moved, yg, f"{name}  {v:,.0f} kg ({v / tot * 100:.1f}%)", ha=ha, va="center",
                    fontsize=FS_NODE, color=TXT)
            if moved:
                ax.plot([xn + sgn * 0.004, xt + sgn * 0.032], [yw, yg], color="#8a8984", lw=0.8)

    labels_side(left, ly, mat.sum(axis=1), x0 - 0.015, x0, "right")
    labels_side(right, ry, mat.sum(axis=0), x1 + 0.015, x1, "left")
    if left_groups:
        for g in left_groups:
            ks = [k for k in left if k.startswith(g + " | ")]
            if ks:
                top = ly[ks[0]][1]
                ax.text(x0 + bw / 2, top + 0.012, {"Bay": "Live in the Bay Area", "Outside": "Live outside the region"}[g],
                        ha="center", va="bottom", fontsize=FS_HEAD - 2, fontweight="bold", color=TXT, style="italic")
    ax.set_xlim(-0.75, 1.75)
    ax.set_ylim(-0.05, 1.08)
    ax.set_axis_off()
    return tot


# column headers over the nodes
def col_heads(ax, left="Origin: whose commutes emit", right="Receptor: who lives where it is released"):
    ax.text(0.0175, 1.075, left, fontsize=FS_HEAD, fontweight="bold", color=TXT, ha="center")
    ax.text(0.9825, 1.075, right, fontsize=FS_HEAD, fontweight="bold", color=TXT, ha="center")


# save at sankey resolution
def save(fig, path):
    fig.savefig(path, dpi=250, facecolor=SURF, bbox_inches="tight", pad_inches=0.1)
    plt.close(fig)
    log.info(f"wrote {path}")


# the three sankey figures
def run_sankey():
    out = cfg.FIGURES / "section_3"
    out.mkdir(parents=True, exist_ok=True)
    ma = pd.read_csv(cfg.TABLES / "race_flows_a_kg.csv", index_col=0)
    mb = pd.read_csv(cfg.TABLES / "race_flows_b_kg.csv", index_col=0)

    fig, ax = plt.subplots(figsize=(19, 13), facecolor=SURF)
    sankey_ax(ax, ma)
    col_heads(ax)
    save(fig, out / "04a_sankey_bay_only.png")

    fig, ax = plt.subplots(figsize=(19, 19), facecolor=SURF)
    sankey_ax(ax, mb, left_groups=["Bay", "Outside"])
    col_heads(ax)
    ax.legend(handles=[Patch(facecolor="#888780", alpha=0.6, label="Commuters living in the Bay Area"),
                       Patch(facecolor="white", edgecolor="#5f5e5a", hatch=HATCH,
                             label="Commuters living outside the region")],
              loc="lower center", bbox_to_anchor=(0.5, -0.06), ncol=2, frameon=False, fontsize=FS_NODE)
    save(fig, out / "04b_sankey_with_outside.png")

    bay = mb.loc[[i for i in mb.index if i.startswith("Bay | ")]]
    outside = mb.loc[[i for i in mb.index if i.startswith("Outside | ")]]
    fig, axes = plt.subplots(1, 2, figsize=(38, 14), facecolor=SURF, gridspec_kw=dict(wspace=0.14))
    for ax, m, title in [(axes[0], bay, "(a) Commuters living in the Bay Area"),
                         (axes[1], outside, "(b) Commuters living outside the region")]:
        tot = sankey_ax(ax, m)
        col_heads(ax)
        ax.text(0.5, 1.16, f"{title}: {tot:,.0f} kg per weekday", ha="center", fontsize=FS_HEAD + 2,
                fontweight="bold", color=TXT)
    save(fig, out / "04c_sankey_inside_vs_outside.png")

    (out / "captions.txt").write_text(
        "04a. Flow of commute NOx by race and ethnicity, commuters who live and work inside the nine counties only. "
        "Left: race and ethnicity of the residents of the commuters' home block groups (whose trips emit). Right: "
        "race and ethnicity of the residents where the NOx is released. Band width = kg running NOx per weekday; "
        "each block group's NOx is split by its resident mix (ACS 2018-2022 B03002) at both ends. No residents = "
        "released in block groups with no ACS residents.\n\n"
        "04b. As 04a, all commuters. Hatched nodes and bands = commuters living outside the nine counties, split by "
        "the resident mix of their own home block groups (statewide ACS).\n\n"
        "04c. As 04b, split into (a) commuters living in the Bay Area and (b) commuters living outside the region.\n")
