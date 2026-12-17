"""
figures for the group tables in results/tables/groups.

receptor nox by road class, the six age groups and the calenviroscreen 5.0 groups (each a 2x2
of origin and receptor, per resident and per km2), and heatmaps of the four metrics by
population-weighted decile of the ejscreen demographic index and of the ces 5.0 score.
orange bars sit above the comparison group, blue bars below.
"""
import logging

import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.colors import LinearSegmentedColormap
from matplotlib.ticker import FuncFormatter, MaxNLocator

from . import config as cfg
from .analysis_sociodemo import METRICS, OUT as GROUPS, ROAD_ORDER

log = logging.getLogger(__name__)
OUT = cfg.FIGURES / "groups"
GRID_2X2 = [["origin_pc", "receptor_pc"], ["origin_km2", "receptor_km2"]]
ROAD_LABEL = {"primary": "Primary road (freeway)", "secondary": "Secondary road only", "none": "No major road"}
LAB = {"a": "Live and work in the region", "b": "All commuters (incl. out-of-region)"}
C_UP, C_DOWN, C_MID = "#eb6834", "#2a78d6", "#e9e8e4"
C_A, C_B = "#2a78d6", "#eb6834"
TXT, TXT2, GRID, SURF = "#0b0b0b", "#52514e", "#e4e3df", "#ffffff"


# quiet axes
def style(ax):
    for s in ("top", "right", "left"):
        ax.spines[s].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    ax.tick_params(axis="x", colors=TXT2, labelsize=10)
    ax.tick_params(axis="y", length=0)


# percent label for a bar
def pct_label(v):
    if not np.isfinite(v):
        return ""
    if abs(v) < 0.05:
        return "0%"
    return f"{v:+.1f}%" if abs(v) < 10 else f"{np.sign(v) * np.floor(abs(v) + 0.5):+.0f}%"


# write png and close
def save(fig, name):
    fig.savefig(OUT / f"{name}.png", dpi=250, facecolor=SURF, bbox_inches="tight")
    plt.close(fig)
    log.info(f"wrote {OUT / name}.png")


# receptor per km2 and per resident by road class
def roads():
    t = pd.read_csv(GROUPS / "receptor_by_road_type.csv")
    fig, axes = plt.subplots(1, 2, figsize=(13, 4.4), facecolor=SURF)
    y = np.arange(len(ROAD_ORDER))[::-1]
    for ax, (col, title, unit) in zip(axes, [("receptor_km2_pw", "Receptor, per km² of land", "g NOx / km² / weekday"),
                                             ("receptor_pc_pw", "Receptor, per resident", "g NOx / person / weekday")]):
        style(ax)
        vmax = t[col].max()
        for k, (scn, colr) in enumerate([("a", C_A), ("b", C_B)]):
            v = t[t.scenario == scn].set_index("road_class").reindex(ROAD_ORDER)[col].to_numpy()
            yy = y + (0.5 - k) * 0.4
            ax.barh(yy, v, height=0.36, color=colr, label=LAB[scn])
            for yi, x in zip(yy, v):
                ax.text(x + 0.01 * vmax, yi, f"{x:,.0f}" if vmax > 100 else f"{x:,.2f}", va="center", fontsize=9,
                        color=TXT2)
        ax.set_yticks(y)
        ax.set_yticklabels([ROAD_LABEL[c] for c in ROAD_ORDER], fontsize=11, color=TXT)
        ax.set_xlim(0, vmax * 1.18)
        ax.set_title(title, fontsize=12, fontweight="bold", color=TXT, loc="left")
        ax.set_xlabel(f"population-weighted mean, {unit}", fontsize=10, color=TXT2)
        ax.grid(axis="x", color=GRID, lw=0.6)
        ax.set_axisbelow(True)
    axes[0].legend(frameon=False, fontsize=9, loc="lower right")
    save(fig, "receptor_by_road_type")


# four metrics, one bar per group
def plot_2x2(res, name, sections=False):
    groups = list(dict.fromkeys(res.group_label))
    pcts = {m: (res[res.metric == m].set_index("group_label").reindex(groups).ratio - 1) * 100
            for row in GRID_2X2 for m in row}
    lims = [max(10, np.nanmax([np.nanmax(np.abs(pcts[m])) for m in row]) * 1.25) for row in GRID_2X2]
    secs = res.drop_duplicates("group_label").set_index("group_label").reindex(groups).section.tolist() \
        if sections else None
    fig, axes = plt.subplots(2, 2, figsize=(14, 2 * (0.42 * len(groups) + 1.2)), sharey=True, facecolor=SURF)
    y = np.arange(len(groups))[::-1]
    for r, row in enumerate(GRID_2X2):
        for c, m in enumerate(row):
            ax, lim, v = axes[r, c], lims[r], pcts[m].to_numpy()
            style(ax)
            ax.barh(y, v, height=0.6, color=[C_UP if x >= 0 else C_DOWN for x in v])
            ax.axvline(0, color=TXT, lw=1.2)
            if secs:
                for i in range(1, len(groups)):              # thin line between ces sections
                    if secs[i] != secs[i - 1]:
                        ax.axhline(y[i] + 0.5, color=GRID, lw=1.0)
            for yi, x in zip(y, v):
                if np.isfinite(x):
                    ax.text(x + (0.02 * lim if x >= 0 else -0.02 * lim), yi, pct_label(x), va="center",
                            ha="left" if x >= 0 else "right", fontsize=10, color=TXT2)
            ax.set_xlim(-lim, lim)
            ax.set_yticks(y)
            ax.set_yticklabels(groups, fontsize=11, color=TXT)
            ax.set_title(METRICS[m], fontsize=12, fontweight="bold", color=TXT, loc="left")
            ax.xaxis.set_major_locator(MaxNLocator(nbins=6, steps=[1, 2, 2.5, 5, 10], symmetric=True))
            ax.xaxis.set_major_formatter(FuncFormatter(lambda x, _: "0%" if abs(x) < 1e-9 else f"{x:+g}%"))
            ax.grid(axis="x", color=GRID, lw=0.6)
            ax.set_axisbelow(True)
    fig.tight_layout()
    save(fig, name)


# deciles x metrics heatmap, a and b side by side
def heatmap(stem, fmt_range):
    tabs = {s: pd.read_csv(GROUPS / f"deciles_{stem}_{s}.csv") for s in cfg.ROUTE_SETS}
    cmap = LinearSegmentedColormap.from_list("div", [C_DOWN, C_MID, C_UP])
    lim = max(10, np.nanmax(np.abs(np.concatenate([t.pct_diff.to_numpy() for t in tabs.values()]))))
    fig, axes = plt.subplots(1, len(tabs), figsize=(5.6 * len(tabs) + 1.6, 6.6), facecolor=SURF)
    for ax, (scn, t) in zip(np.atleast_1d(axes), tabs.items()):
        mat = t.pivot(index="decile", columns="metric", values="pct_diff")[list(METRICS)].sort_index(ascending=False)
        rng = t.drop_duplicates("decile").set_index("decile").sort_index(ascending=False)
        im = ax.imshow(mat.to_numpy(), cmap=cmap, vmin=-lim, vmax=lim, aspect="auto")
        for i in range(mat.shape[0]):
            for j in range(mat.shape[1]):
                v = mat.iat[i, j]
                ax.text(j, i, pct_label(v), ha="center", va="center", fontsize=9,
                        color=TXT if abs(v) < 0.6 * lim else "#ffffff")
        ax.set_xticks(range(len(METRICS)))
        ax.set_xticklabels(["Origin\nper resident", "Receptor\nper resident", "Origin\nper km²", "Receptor\nper km²"],
                           fontsize=10, color=TXT)
        ax.set_yticks(range(mat.shape[0]))
        ax.set_yticklabels([f"D{d}  ({fmt_range(rng.loc[d, 'index_min'])}–{fmt_range(rng.loc[d, 'index_max'])})"
                            for d in mat.index], fontsize=9.5, color=TXT)
        ax.tick_params(length=0)
        for sp in ax.spines.values():
            sp.set_visible(False)
        ax.set_title(LAB[scn], fontsize=12, fontweight="bold", color=TXT, loc="left")
    cb = fig.colorbar(im, ax=axes, fraction=0.025, pad=0.02)
    cb.set_label("% difference from the regional population-weighted mean", fontsize=10, color=TXT2)
    cb.outline.set_visible(False)
    fig.subplots_adjust(left=0.17, right=0.88, top=0.92, bottom=0.1, wspace=0.55)
    save(fig, f"heatmap_{stem}")


# every group figure
def run_figures_groups():
    OUT.mkdir(parents=True, exist_ok=True)
    roads()
    for s in cfg.ROUTE_SETS:
        plot_2x2(pd.read_csv(GROUPS / f"age_groups_{s}.csv"), f"age_groups_{s}")
        plot_2x2(pd.read_csv(GROUPS / f"ces_groups_{s}.csv"), f"ces_groups_{s}", sections=True)
    heatmap("ejscreen_di", lambda v: f"{v:.2f}")
    heatmap("ces_score", lambda v: f"{v:.0f}")
