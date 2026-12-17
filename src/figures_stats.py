"""
figures for the statistical results in results/tables/stats.

totals with the cold-start share, how concentrated the burden is, net status by demographic
quintile, rank-correlation effect sizes, net status by land use and road class, the
vulnerability index and its threshold sensitivity, ces health outcomes by burden decile,
out-of-region nox by county, and the follow-up checks (who emits vs receives, the education
gradient with controls and inside strata, vulnerable shares of people and burden).
"""
import logging

import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from . import config as cfg
from .analysis_stats import DIMS, OUT as STATS, quintile, rho_ci, sp

log = logging.getLogger(__name__)
OUT = cfg.FIGURES / "stats"
COL = {"a": "#2a78d6", "b": "#eb6834"}
LAB = {"a": "Live and work in the region", "b": "All commuters (incl. out-of-region)"}
TXT, GRID = "#0b0b0b", "#e4e3df"


# shared look for these charts
def style():
    plt.rcParams.update({"savefig.dpi": 250, "axes.spines.top": False, "axes.spines.right": False,
                         "axes.grid": True, "grid.color": GRID, "font.size": 11, "axes.titlesize": 12,
                         "axes.titleweight": "bold", "figure.facecolor": "white"})


# write png and close
def save(fig, name):
    fig.tight_layout()
    fig.savefig(OUT / f"{name}.png", bbox_inches="tight")
    plt.close(fig)
    log.info(f"wrote {OUT / name}.png")


# per-scenario block-group tables
def load_tables():
    T = {}
    for s in cfg.ROUTE_SETS:
        t = pd.read_csv(STATS / f"bg_stats_table_{s}.csv", index_col=0, dtype={"county": str})
        t.index = t.index.astype(str).str.zfill(12)
        T[s] = t
    return T


# running vs cold-start totals
def totals():
    fig, ax = plt.subplots(figsize=(7, 4.8))
    for i, s in enumerate(cfg.ROUTE_SETS):
        b = pd.read_csv(cfg.BURDEN / f"burden_{s}.csv")
        run, cs = b.receptor_running.sum() / 1000, b.receptor_cs.sum() / 1000
        ax.bar(i, run, color=COL[s], label="Running" if i == 0 else None)
        ax.bar(i, cs, bottom=run, color=COL[s], alpha=.45, hatch="//", label="Cold start" if i == 0 else None)
        ax.text(i, run + cs, f"{run + cs:,.0f} kg\ncold start {cs / (run + cs):.1%}", ha="center", va="bottom")
    ax.set_xticks(range(len(cfg.ROUTE_SETS)))
    ax.set_xticklabels([LAB[s] for s in cfg.ROUTE_SETS])
    ax.set_ylabel("kg NOx per weekday")
    ax.legend(frameon=False)
    ax.margins(y=.2)
    save(fig, "01_totals")


# cumulative share and per-capita skew
def concentration(T):
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 4.6))
    for s, t in T.items():
        v = np.sort(t.receptor_total.clip(lower=0).to_numpy())[::-1]
        ax1.plot(np.arange(1, len(v) + 1) / len(v) * 100, np.cumsum(v) / v.sum() * 100, color=COL[s], lw=2,
                 label=LAB[s])
        ax2.hist(np.log10(t.burden_pc.clip(lower=1e-9)), bins=60, color=COL[s], alpha=.5, label=LAB[s])
    ax1.set_xlabel("% of block groups (largest first)")
    ax1.set_ylabel("cumulative % of receptor NOx")
    ax2.set_xlabel("log10 receptor NOx per resident (kg)")
    ax2.set_ylabel("block groups")
    ax1.legend(frameon=False, fontsize=9)
    save(fig, "02_concentration")


# median net status by quintile
def net_by_quintile(T):
    for s, t in T.items():
        fig, axes = plt.subplots(1, 3, figsize=(13, 4.3), sharey=True)
        for ax, (col, lab) in zip(axes, DIMS):
            g = t.groupby(quintile(t[col]), observed=True).net
            med, lo, hi = g.median(), g.quantile(.25), g.quantile(.75)
            ax.errorbar(range(5), med, yerr=[med - lo, hi - med], fmt="o-", color=COL[s], capsize=4)
            ax.axhline(0, color=TXT, lw=1)
            ax.set_xticks(range(5))
            ax.set_xticklabels(["Q1\nlowest", "Q2", "Q3", "Q4", "Q5\nhighest"])
            ax.set_title(lab, fontsize=10)
        axes[0].set_ylabel("net status, kg NOx (receptor − origin)")
        save(fig, f"03_net_by_quintile_{s}")


# spearman rho with 95% ci
def effect_sizes(T):
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.3), sharex=True)
    for ax, (y, ylab) in zip(axes, [("net", "net status"), ("burden_pc", "receptor NOx per resident")]):
        for j, (s, t) in enumerate(T.items()):
            r = np.array([rho_ci(t[c], t[y])[:3] for c, _ in DIMS])
            pos = np.arange(len(DIMS)) + (j - 0.5) * .22
            ax.errorbar(r[:, 0], pos, xerr=[r[:, 0] - r[:, 1], r[:, 2] - r[:, 0]], fmt="o", color=COL[s],
                        capsize=3, label=LAB[s])
        ax.axvline(0, color=TXT, lw=1)
        ax.set_yticks(range(len(DIMS)))
        ax.set_yticklabels([d for _, d in DIMS], fontsize=9)
        ax.set_xlabel("Spearman rho")
        ax.set_title(f"vs {ylab}")
    axes[0].legend(frameon=False, fontsize=9)
    save(fig, "04_effect_sizes")


# net status by land use and road class
def land_use_roads(T):
    for s, t in T.items():
        fig, axes = plt.subplots(1, 2, figsize=(11, 4.4))
        for ax, (col, order) in zip(axes, [("land_use", ["Residential", "Mixed", "Jobs center"]),
                                           ("road_class", ["none", "secondary", "primary"])]):
            data = [t.loc[t[col] == o, "net"].dropna() for o in order]
            bp = ax.boxplot(data, showfliers=False, patch_artist=True, widths=.6)
            for box in bp["boxes"]:
                box.set(facecolor=COL[s], alpha=.45)
            ax.axhline(0, color=TXT, lw=1)
            ax.set_xticks(range(1, len(order) + 1))
            ax.set_xticklabels([f"{o}\n(n={len(d)})" for o, d in zip(order, data)], fontsize=9)
        axes[0].set_ylabel("net status, kg NOx")
        save(fig, f"05_landuse_roads_{s}")


# index distribution, net by index, threshold grid
def vulnerability(T):
    for s, t in T.items():
        fig, (ax1, ax2, ax3) = plt.subplots(1, 3, figsize=(15, 4.4), gridspec_kw={"width_ratios": [1, 1, 1.5]})
        share = t.vuln_idx.value_counts(normalize=True).sort_index() * 100
        ax1.bar(share.index.astype(int), share.values, color=COL[s])
        ax1.set_xlabel("vulnerability index (factors met, 0-3)")
        ax1.set_ylabel("% of block groups")
        med = t.groupby("vuln_idx").net.median()
        ax2.bar(med.index.astype(int), med.values, color=COL[s])
        ax2.axhline(0, color=TXT, lw=1)
        ax2.set_xlabel("vulnerability index")
        ax2.set_ylabel("median net status, kg")
        g = pd.read_csv(STATS / f"vulnerability_sensitivity_{s}.csv", index_col=0).rho_index_vs_net.dropna()
        ax3.scatter(g.values, range(len(g)), color=COL[s], zorder=3)
        ax3.axvline(g.get("baseline", np.nan), color=TXT, ls="--", lw=1)
        ax3.set_yticks(range(len(g)))
        ax3.set_yticklabels(g.index, fontsize=8)
        ax3.invert_yaxis()
        ax3.set_xlabel("rho, index vs net status (dashed = baseline)")
        save(fig, f"06_vulnerability_{s}")


# ces health percentiles by burden decile
def health():
    outs = [("asthmaP", "Asthma ED visits"), ("cvdP", "Heart-attack ED visits"), ("diabetesP", "Diabetes"),
            ("lbwP", "Low birth weight")]
    for s in cfg.ROUTE_SETS:
        m = pd.read_csv(STATS / f"health_tracts_{s}.csv", index_col=0)
        m["decile"] = pd.qcut(m.burden_pc.rank(method="first"), 10, labels=False) + 1
        fig, axes = plt.subplots(1, 4, figsize=(15, 4), sharey=True)
        for ax, (c, lab) in zip(axes, outs):
            g = m.groupby("decile")[c]
            med = g.median()
            ax.errorbar(med.index, med, yerr=[med - g.quantile(.25), g.quantile(.75) - med], fmt="o-",
                        color=COL[s], capsize=3)
            ax.axhline(cfg.HEALTH_TOP, color="#c00000", ls=":", lw=1)
            r, p, _ = sp(m.burden_pc, m[c])
            ax.set_title(f"{lab}\nrho {r:+.3f}, p {p:.2g}", fontsize=10)
            ax.set_xlabel("burden decile (1 = lowest)")
        axes[0].set_ylabel("statewide percentile")
        save(fig, f"07_health_{s}")


# receptor nox by county, a and b
def county_outside():
    c = pd.read_csv(STATS / "outside_share_by_county.csv", index_col=0).sort_values("b")
    fig, ax = plt.subplots(figsize=(8, 5))
    y = np.arange(len(c))
    ax.barh(y - .2, c.a, .4, color=COL["a"], label=LAB["a"])
    ax.barh(y + .2, c.b, .4, color=COL["b"], label=LAB["b"])
    for yi, (_, r) in zip(y, c.iterrows()):
        ax.text(r.b, yi + .2, f"  {r['outside_share_%']:.0f}% out-of-region", va="center", fontsize=8)
    ax.set_yticks(y)
    ax.set_yticklabels(c.index)
    ax.set_xlabel("kg NOx released in the county per weekday")
    ax.legend(frameon=False, fontsize=9, loc="lower right")
    save(fig, "08_county_outside_share")


# dots with 95% ci, one row per key
def rho_dots(ax, d, keys, key_col, val="rho"):
    for j, s in enumerate(cfg.ROUTE_SETS):
        for i, k in enumerate(keys):
            z = d[(d.scn == s) & (d[key_col] == k)]
            if len(z):
                z = z.iloc[0]
                ax.errorbar(z[val], i + (j - .5) * .25, xerr=[[z[val] - z.lo], [z.hi - z[val]]], fmt="o",
                            color=COL[s], capsize=3, label=LAB[s] if i == 0 else None)
    ax.axvline(0, color=TXT, lw=1)
    ax.set_yticks(range(len(keys)))
    ax.set_yticklabels(keys, fontsize=9)
    ax.invert_yaxis()


# f1: emitted vs received gradients
def f1():
    d = pd.read_csv(STATS / "f1_emit_vs_receive.csv")
    outs = list(dict.fromkeys(d.outcome))
    fig, axes = plt.subplots(1, 3, figsize=(15, 4), sharex=True)
    for ax, o in zip(axes, outs):
        rho_dots(ax, d[d.outcome == o], [lab for _, lab in DIMS], "dim")
        ax.set_title(o)
        ax.set_xlabel("Spearman rho")
    axes[0].legend(frameon=False, fontsize=8)
    save(fig, "f1_emit_vs_receive")


# f2: education coefficient with controls
def f2():
    d = pd.read_csv(STATS / "f2_education_controls.csv")
    fig, ax = plt.subplots(figsize=(8, 4))
    rho_dots(ax, d, list(dict.fromkeys(d.spec)), "spec", val="coef")
    ax.set_xlabel("education coefficient on net-status rank (county-clustered 95% CI)")
    ax.legend(frameon=False, fontsize=8)
    save(fig, "f2_education_controls")


# f3: education rho inside strata
def f3():
    d = pd.read_csv(STATS / "f3_education_strata.csv")
    d["key"] = d.by + ": " + d.group.astype(str)
    keys = list(dict.fromkeys(d.key))
    fig, ax = plt.subplots(figsize=(8, 0.35 * len(keys) + 1.5))
    rho_dots(ax, d, keys, "key")
    ax.set_xlabel("Spearman rho, education vs net status")
    ax.legend(frameon=False, fontsize=8)
    save(fig, "f3_education_strata")


# f4: shares by vulnerability tier
def f4():
    d = pd.read_csv(STATS / "f4_vulnerable_shares.csv")
    fig, axes = plt.subplots(1, len(cfg.ROUTE_SETS), figsize=(7 * len(cfg.ROUTE_SETS), 4.4), squeeze=False)
    for ax, s in zip(axes[0], cfg.ROUTE_SETS):
        z = d[d.scn == s]
        x = np.arange(len(z))
        for k, (c, lab) in enumerate([("bgs_%", "block groups"), ("people_%", "people"),
                                      ("received_%", "NOx received"), ("emitted_%", "NOx emitted")]):
            ax.bar(x + (k - 1.5) * .2, z[c], .2, label=lab)
        ax.set_xticks(x)
        ax.set_xticklabels(z.tier)
        ax.set_ylabel("% of total")
        ax.set_title(LAB[s])
        ax.legend(frameon=False, fontsize=8)
    save(fig, "f4_vulnerable_shares")


# every statistics figure
def run_figures_stats():
    OUT.mkdir(parents=True, exist_ok=True)
    style()
    T = load_tables()
    totals()
    concentration(T)
    net_by_quintile(T)
    effect_sizes(T)
    land_use_roads(T)
    vulnerability(T)
    health()
    county_outside()
    for f in (f1, f2, f3, f4):
        f()
