"""
who carries the commute nox: burdens of socio-demographic groups compared with their reference.

a group's value is the population-weighted mean over its members (each resident takes their
block group's value), compared with all residents (race and age) or with everyone else (other
groups). the locale tables cover race, low income, education, age and the ejscreen and ces flags
within rural + town and city + suburban block groups, using every block group. the other tables
(receptor by road class, six age groups, deciles of the ejscreen demographic index and ces score,
and the ces 5.0 indicator groups) use block groups with at least STATS_MIN_POP residents.
"""
import logging

import numpy as np
import pandas as pd

from . import config as cfg
from .data_demographics import (AGE_GROUPS, CES_TRACT_COLS, LESSHS_COLS, LOWINC_COLS, OVER64_COLS, RACE,
                                UNDER5_COLS, zf)

log = logging.getLogger(__name__)
OUT = cfg.TABLES / "groups"
ALL = "All nine counties"
METRICS = {"origin_pc": "Origin, per resident", "receptor_pc": "Receptor, per resident",
           "origin_km2": "Origin, per km² of land", "receptor_km2": "Receptor, per km² of land"}
ROAD_ORDER = ["primary", "secondary", "none"]
# ces 5.0 percentile columns: key, label, section, accepted column names
CES_GROUPS = [("ces", "CES 5.0 score (DAC, top 25%)", "Overall", ["CIscoreP", "CES5ScoreP", "CESScoreP", "cesP", "CIscore_P"]),
              ("pollution", "Pollution Burden", "Overall", ["PollutionP", "PolBurdP", "pollutionP", "PolBurdScP", "PollutionScoreP"]),
              ("popchar", "Population Characteristics", "Overall", ["PopCharP", "popcharP", "PopCharScP", "PopCharScoreP"]),
              ("pov", "Poverty (<2x FPL)", "Socioeconomic", ["povP"]),
              ("edu", "Education (<high school)", "Socioeconomic", ["eduP"]),
              ("ling", "Linguistic isolation", "Socioeconomic", ["lingP"]),
              ("unemp", "Unemployment", "Socioeconomic", ["unempP"]),
              ("housing", "Housing burden", "Socioeconomic", ["housingBP"]),
              ("asthma", "Asthma", "Sensitive populations", ["asthmaP"]),
              ("cvd", "Cardiovascular disease", "Sensitive populations", ["cvdP"]),
              ("diabetes", "Diabetes", "Sensitive populations", ["diabetesP"]),
              ("lbw", "Low birth weight", "Sensitive populations", ["lbwP"])]


# population-weighted mean
def pw_mean(w, x):
    w, x = np.asarray(w, float), np.asarray(x, float)
    m = np.isfinite(w) & np.isfinite(x) & (w > 0)
    return np.nan if w[m].sum() == 0 else float((w[m] * x[m]).sum() / w[m].sum())


# group and comparison populations per block group
def group_weights(d, ages):
    pop = d["pop"].to_numpy(float)
    out = [(lab, "race", d[col].to_numpy(float), pop) for lab, col in RACE]     # race vs all residents
    low = d[LOWINC_COLS].sum(axis=1).to_numpy(float)
    out.append(("Low income (<2x poverty)", "other", low, np.clip(d.C17002_001E.to_numpy(float) - low, 0, None)))
    lhs = d[LESSHS_COLS].sum(axis=1).to_numpy(float)
    out.append(("Less than high school (25+)", "other", lhs, np.clip(d.B15003_001E.to_numpy(float) - lhs, 0, None)))
    if ages:
        for lab, cols in [("Under age 5", UNDER5_COLS), ("Over age 64", OVER64_COLS)]:
            a = d[cols].sum(axis=1).to_numpy(float)
            out.append((lab, "other", a, np.clip(d.B01001_001E.to_numpy(float) - a, 0, None)))
    for lab, f in [(f"EJScreen high DI (>= {cfg.DI_HIGH}th pct)", d.hidi), ("CES 5.0 DAC (top 25%)", d.ces_dac)]:
        out.append((lab, "other", np.where(f.eq(True), pop, 0.0), np.where(f.eq(False), pop, 0.0)))
    return out                                              # other groups are compared with everyone else


# % difference of each group from its reference
def panel_values(d_group, d_ref, col, ages, panel, version):
    rows = []
    for (lab, sec, g, _), (_, _, _, ref_w) in zip(group_weights(d_group, ages), group_weights(d_ref, ages)):
        v, ref = pw_mean(g, d_group[col]), pw_mean(ref_w, d_ref[col])
        rows.append(dict(version=version, panel=panel, group=lab, section=sec, group_pop=float(np.nansum(g)),
                         group_mean_g=v, reference_g=ref,
                         pct_diff=(v / ref - 1) * 100 if ref and np.isfinite(ref) else np.nan))
    return rows


# group comparisons by nces locale
def locale_groups(d):
    div = {ALL: d, cfg.LOCALES[0]: d[d.locale == cfg.LOCALES[0]], cfg.LOCALES[1]: d[d.locale == cfg.LOCALES[1]]}
    out = {}
    for key, col, ages in [("origin", "origin_pc", False), ("receptor", "receptor_km2", True)]:
        rows = []
        for version in ("within", "regional"):             # within: c and d vs their own locale
            rows += panel_values(d, d, col, ages, ALL, version)
            for loc in cfg.LOCALES:
                rows += panel_values(div[loc], div[loc] if version == "within" else d, col, ages, loc, version)
        res = pd.DataFrame(rows)
        res.to_csv(OUT / f"{key}_locale_groups.csv", index=False)
        burden = d.origin_b if key == "origin" else d.receptor_b
        pd.DataFrame([dict(division=k, n_block_groups=len(v), n_with_residents=int((v["pop"] > 0).sum()),
                           residents=v["pop"].sum(), min_pop=v["pop"].min(), max_pop=v["pop"].max(),
                           mean_pop=v["pop"].mean(), total_kg=burden[v.index].sum() / 1000,
                           land_km2=v.land_km2.sum()) for k, v in div.items()]) \
            .to_csv(OUT / f"{key}_locale_divisions.csv", index=False)
        out[key] = res
    return out


# four metrics for one scenario
def base_table(d, scn):
    x = d[d["pop"] >= cfg.STATS_MIN_POP].copy()
    land = x.land_km2.where(x.land_km2 > 0)
    x["origin_g"], x["receptor_g"] = x[f"origin_{scn}"], x[f"receptor_{scn}"]
    x["origin_pc"], x["receptor_pc"] = x.origin_g / x["pop"], x.receptor_g / x["pop"]
    x["origin_km2"], x["receptor_km2"] = x.origin_g / land, x.receptor_g / land
    return x


# receptor nox by road class
def receptor_by_road(T):
    rows = []
    for scn, x in T.items():
        for c in ROAD_ORDER:
            g = x[x.road_class == c]
            rows.append(dict(scenario=scn, road_class=c, n_bg=len(g), residents=g["pop"].sum(),
                             share_of_receptor_pct=g.receptor_g.sum() / x.receptor_g.sum() * 100,
                             share_of_land_pct=g.land_km2.sum() / x.land_km2.sum() * 100,
                             share_of_residents_pct=g["pop"].sum() / x["pop"].sum() * 100,
                             receptor_km2_pw=pw_mean(g["pop"], g.receptor_km2), receptor_km2_median=g.receptor_km2.median(),
                             receptor_pc_pw=pw_mean(g["pop"], g.receptor_pc), receptor_pc_median=g.receptor_pc.median(),
                             origin_pc_pw=pw_mean(g["pop"], g.origin_pc)))
    t = pd.DataFrame(rows)
    t.to_csv(OUT / "receptor_by_road_type.csv", index=False)
    return t


# six age groups vs all residents
def age_groups(T):
    out = {}
    for scn, x in T.items():
        rows = []
        for m in METRICS:
            ref = pw_mean(x.B01001_001E, x[m])
            for k in AGE_GROUPS:
                v = pw_mean(x[k], x[m])
                rows.append(dict(group_label=k, metric=m, pop=x[k].sum(), mean=v, reference=ref, ratio=v / ref))
        out[scn] = pd.DataFrame(rows)
        out[scn].to_csv(OUT / f"age_groups_{scn}.csv", index=False)
    return out


# population-weighted deciles of an index
def pw_deciles(value, pop):
    order = np.argsort(value.to_numpy(), kind="stable")
    cum = np.cumsum(pop.to_numpy()[order]) / pop.sum()
    g = np.empty(len(value), dtype=int)
    g[order] = np.minimum((cum * 10 - 1e-12).astype(int) + 1, 10)   # each decile holds ~10% of residents
    return pd.Series(g, index=value.index)


# metric by decile of an index
def decile_table(x, index_col):
    x = x[x[index_col].notna()].copy()
    x["dec"] = pw_deciles(x[index_col], x["pop"])
    rows = []
    for m in METRICS:
        ref = pw_mean(x["pop"], x[m])
        for dec, g in x.groupby("dec"):
            v = pw_mean(g["pop"], g[m])
            rows.append(dict(decile=int(dec), metric=m, value=v, reference=ref, pct_diff=(v / ref - 1) * 100,
                             index_min=g[index_col].min(), index_max=g[index_col].max(), pop=g["pop"].sum()))
    return pd.DataFrame(rows)


# ejscreen di and ces score deciles
def deciles(T):
    out = {}
    for stem, col in [("ejscreen_di", "di"), ("ces_score", "ces_pct")]:
        out[stem] = {}
        for scn, x in T.items():
            out[stem][scn] = decile_table(x, col)
            out[stem][scn].to_csv(OUT / f"deciles_{stem}_{scn}.csv", index=False)
    return out


# ces indicator percentiles by tract
def load_ces_indicators():
    c = pd.read_csv(cfg.CES, low_memory=False)
    c.columns = [x.strip() for x in c.columns]
    tcol = next(x for x in CES_TRACT_COLS if x in c.columns)
    out = pd.DataFrame({"tract": zf(c[tcol], 11)})
    for key, _, _, names in CES_GROUPS:
        col = next((n for n in names if n in c.columns), None)
        if col is None:
            log.warning(f"no ces column for {key} (looked for {names}), group skipped")
            continue
        v = pd.to_numeric(c[col], errors="coerce")
        out[key] = v.where(v >= 0)                       # negative values mark suppressed tracts
    return out


# ces top-25% groups vs everyone else
def ces_groups(T):
    ces = load_ces_indicators()
    out = {}
    for scn, x in T.items():
        x = x.drop(columns=[c for c in ("ces_pct", "ces_dac") if c in x]).merge(ces, on="tract", how="left")
        rows, sizes = [], []
        for key, lab, sec, _ in CES_GROUPS:
            if key not in x:
                continue
            ok, flag = x[key].notna(), x[key] >= cfg.CES_TOP
            g_w, c_w = np.where(ok & flag, x["pop"], 0.0), np.where(ok & ~flag, x["pop"], 0.0)
            sizes.append(dict(group=lab, section=sec, pop_in_group=g_w.sum(),
                              share_of_bay_pop_pct=g_w.sum() / x.loc[ok, "pop"].sum() * 100))
            for m in METRICS:
                v, c = pw_mean(g_w, x[m]), pw_mean(c_w, x[m])
                rows.append(dict(group=key, group_label=lab, section=sec, metric=m, pop=g_w.sum(),
                                 mean=v, reference=c, ratio=v / c))
        out[scn] = pd.DataFrame(rows)
        out[scn].to_csv(OUT / f"ces_groups_{scn}.csv", index=False)
        pd.DataFrame(sizes).to_csv(OUT / f"ces_group_sizes_{scn}.csv", index=False)
    return out


# every group table
def run_sociodemo():
    OUT.mkdir(parents=True, exist_ok=True)
    d = pd.read_csv(cfg.TABLES / "bg_results.csv", dtype={"block_group": str, "county": str, "tract": str})
    T = {s: base_table(d, s) for s in cfg.ROUTE_SETS}
    log.info("\n" + receptor_by_road(T).round(3).to_string(index=False))
    age_groups(T)
    deciles(T)
    ces_groups(T)
    locale_groups(d)
