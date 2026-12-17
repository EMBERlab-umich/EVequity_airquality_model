"""
the master block-group table and the region-wide results.

it joins every block group's burdens (scenarios a and b) with its demographics, screening
flags, nces locale, road class, land use (job-end share of commutes) and the three-factor
vulnerability index, then writes the regional totals, net status by road class and the
race-to-race flow matrices behind the sankey diagrams. tables go to results/tables.
"""
import logging

import numpy as np
import pandas as pd

from . import config as cfg
from .data_demographics import RACE, build_bg_table, load_acs, load_geo

log = logging.getLogger(__name__)


# burden table in grams
def load_burden(scn):
    t = pd.read_csv(cfg.BURDEN / f"burden_{scn}.csv", dtype={"block_group": str})
    return pd.DataFrame({"block_group": t.block_group.str.zfill(12),
                         f"origin_{scn}": t.origin_running + t.origin_cs,
                         f"receptor_{scn}": t.receptor_running + t.receptor_cs,
                         f"net_running_only_{scn}": t.net_running_only})


# job-end share of od rows per block group
def land_use(bgs):
    od = pd.read_parquet(cfg.OD_PAIRS, columns=["h_geocode", "w_geocode"])
    homes = od.h_geocode.str[:12].value_counts()
    jobs = od.w_geocode.str[:12].value_counts()
    j = pd.DataFrame({"homes": homes, "jobs": jobs}).reindex(bgs).fillna(0)
    ratio = (j.jobs / (j.homes + j.jobs)).where(j.homes + j.jobs > 0)
    cls = np.select([ratio >= cfg.JOBS_HI, ratio <= cfg.JOBS_LO], ["Jobs center", "Residential"], "Mixed")
    return ratio.to_numpy(), np.where(ratio.isna(), None, cls)


# three flags: income, people of color, education
def vulnerability_flags(d, inc_col="pct_under_100k", inc_thr=0.5, poc_thr=0.5, edu_col="pct_no_degree", edu_thr=0.5):
    return pd.DataFrame({"income": d[inc_col] > inc_thr, "ethnicity": d["pct_poc"] > poc_thr,
                         "education": d[edu_col] > edu_thr}, index=d.index)


# master table: one row per block group
def master_table(geo=None):
    geo = load_geo() if geo is None else geo
    d = build_bg_table(geo)
    for scn in cfg.ROUTE_SETS:
        d = d.merge(load_burden(scn), on="block_group", how="left")
    split = pd.read_csv(cfg.BURDEN / "split_b.csv", dtype={"block_group": str})
    d = d.merge(split, on="block_group", how="left")
    burden_cols = [c for c in d.columns if c.startswith(("origin_", "receptor_", "inbound_", "outbound_"))]
    d[burden_cols] = d[burden_cols].fillna(0.0)
    d["origin_kg"], d["receptor_kg"] = d.origin_b / 1000, d.receptor_b / 1000
    d["net_kg"] = d.receptor_kg - d.origin_kg
    d["origin_pc"] = d.origin_b / d["pop"].where(d["pop"] > 0)                 # g per resident
    d["receptor_km2"] = d.receptor_b / d.land_km2.where(d.land_km2 > 0)       # g per km2 of land
    d["jobs_ratio"], d["land_use"] = land_use(d.block_group)
    d["vuln_idx"] = vulnerability_flags(d).sum(axis=1)       # 0-3 factors over 50%
    d["outside_share_pct"] = np.where(d.receptor_b / 1000 >= cfg.MIN_RECEPTOR_KG,
                                      ((d.receptor_b - d.receptor_a) / d.receptor_b.where(d.receptor_b > 0))
                                      .clip(0, 1) * 100, np.nan)
    cfg.TABLES.mkdir(parents=True, exist_ok=True)
    d.to_csv(cfg.TABLES / "bg_results.csv", index=False)
    return d


# regional totals and net-status counts
def regional_summary(d):
    tot_a, tot_b = d.receptor_a.sum() / 1000, d.receptor_b.sum() / 1000
    rows = [("block groups", len(d)),
            ("origin total, bay area homes (kg/weekday)", d.origin_kg.sum()),
            ("receptor total, all commuters (kg/weekday)", tot_b),
            ("receptor total, home and work inside the region (kg/weekday)", tot_a),
            ("share of receptor nox from out-of-region commuters (%)", (tot_b - tot_a) / tot_b * 100),
            ("  of which commuters living outside (%)", d.inbound_receptor_g.sum() / 1000 / tot_b * 100),
            ("  of which bay residents working outside (%)", d.outbound_receptor_g.sum() / 1000 / tot_b * 100),
            ("net receivers", int((d.net_kg > cfg.NET_ZERO_KG).sum())),
            ("net exporters", int((d.net_kg < -cfg.NET_ZERO_KG).sum())),
            ("block groups where b < a", int((d.receptor_b - d.receptor_a < -1e-3).sum()))]
    out = pd.DataFrame(rows, columns=["item", "value"])
    out.to_csv(cfg.TABLES / "regional_summary.csv", index=False)
    return out


# net status by road class
def roads_table(d):
    rows = []
    for c in ("primary", "secondary", "none"):
        v = d.loc[d.road_class == c, "net_kg"].dropna()
        r = d.loc[d.road_class == c]
        rows.append(dict(road_class=c, n_bg=len(v), median_net_kg=v.median(), q25=v.quantile(.25),
                         q75=v.quantile(.75), pct_net_receivers=(v > 0).mean() * 100,
                         share_of_receptor_pct=r.receptor_b.sum() / d.receptor_b.sum() * 100,
                         share_of_land_pct=r.land_km2.sum() / d.land_km2.sum() * 100,
                         share_of_residents_pct=r["pop"].sum() / d["pop"].sum() * 100))
    out = pd.DataFrame(rows)
    out.to_csv(cfg.TABLES / "roads.csv", index=False)
    return out


# race share of every california block group
def race_shares():
    eth = load_acs("B03002", ["B03002_001E"] + [c for _, c in RACE], bay_only=False)
    tot = eth[[c for _, c in RACE]].sum(axis=1).replace(0, np.nan)
    return pd.DataFrame({lab: eth[c] / tot for lab, c in RACE}).set_index(eth.block_group).dropna()


# race-to-race nox flow matrices
def race_flows():
    sh = race_shares()
    races = list(sh.columns)
    od = pd.read_parquet(cfg.OD_PAIRS, columns=["h_geocode", "home_in"])
    home_in = set(od.loc[od.home_in, "h_geocode"].str[:12])
    out = {}
    for scn, split_home in [("a", False), ("b", True)]:
        f = pd.read_parquet(cfg.BURDEN / f"flows_{scn}.parquet")
        f = f[f.home_bg.isin(sh.index)]                    # homes with no acs residents carry ~0 nox
        hs, rs = sh.reindex(f.home_bg).to_numpy(), sh.reindex(f.receptor_bg).to_numpy()
        no_res = np.isnan(rs).any(axis=1)
        rs = np.nan_to_num(rs)
        g = f.nox_g.to_numpy()[:, None]
        cols = races + ["No residents"]
        prefix = np.where(f.home_bg.isin(home_in), "Bay | ", "Outside | ") if split_home else np.full(len(f), "")
        mats = []
        for p in np.unique(prefix):
            m = prefix == p
            block = (hs[m] * g[m]).T @ np.column_stack([rs[m], no_res[m]]) / 1000   # kg, home race x receptor race
            mats.append(pd.DataFrame(block, index=[p + r for r in races], columns=cols))
        mat = pd.concat(mats)
        mat.to_csv(cfg.TABLES / f"race_flows_{scn}_kg.csv")
        out[scn] = mat
    return out


# master table and regional tables
def run_regional():
    geo = load_geo()
    d = master_table(geo)
    log.info("\n" + regional_summary(d).to_string(index=False))
    log.info("\n" + roads_table(d).round(2).to_string(index=False))
    race_flows()
    return d
