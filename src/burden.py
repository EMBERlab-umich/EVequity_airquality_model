"""
turns the routed commutes into weighted nox per block group for scenarios a and b.

each route is scaled by its S000 commuter count. origin nox goes to the home block group,
receptor nox to the block group where it is released, and two cold starts per round trip
(home after an overnight soak, work after a workday soak) are added where they happen inside
the region. b = a + the outside routes, so b never falls below a. the same pass writes the
home-to-receptor flows for the sankey and the inbound / outbound split.
"""
import logging
from collections import defaultdict

import numpy as np
import pandas as pd

from . import config as cfg
from .emission_rates import cold_start_per_route

log = logging.getLogger(__name__)
COLS = ["origin_running", "origin_cs", "receptor_running", "receptor_cs"]


# commuter weight per route id
def weights(od):
    w = pd.to_numeric(od[cfg.WEIGHT_COL], errors="coerce")
    bad = (w.isna() | (w <= 0)).sum()
    if bad:
        log.warning(f"{bad:,} od rows have no positive {cfg.WEIGHT_COL}, weight 1 used")
    return w.where(w > 0).fillna(1.0)


# inbound, outbound or both ends outside
def commuter_type(od):
    return np.select([~od.home_in & od.work_in, od.home_in & ~od.work_in], ["inbound", "outbound"], "inside")


# weighted burdens for one route set
def route_set_tables(route_set, od):
    folder = cfg.ROUTES / route_set
    summ = pd.concat([pd.read_parquet(f) for f in sorted(folder.glob("summary_*.parquet"))], ignore_index=True)
    r = od.loc[summ.route_id]
    w = weights(r).to_numpy()
    home_bg, work_bg = r.h_geocode.str[:12].to_numpy(), r.w_geocode.str[:12].to_numpy()
    home_in, work_in = r.home_in.to_numpy(), r.work_in.to_numpy()
    kind = commuter_type(r)
    log.info(f"{route_set}: {len(summ):,} routed of {int((od.route_set == route_set).sum()):,} od rows")

    # running nox released per block group, streamed file by file
    wt = pd.Series(w, index=summ.route_id.to_numpy())
    home_of = pd.Series(home_bg, index=summ.route_id.to_numpy())
    kind_of = pd.Series(kind, index=summ.route_id.to_numpy())
    rec, flows, by_kind = defaultdict(float), defaultdict(float), defaultdict(float)
    for f in sorted(folder.glob("bg_*.parquet")):
        b = pd.read_parquet(f, columns=["route_id", "block_group", "NOX"])
        b = b[b.route_id.isin(wt.index)]
        b["g"] = b.NOX * wt.reindex(b.route_id).to_numpy()
        for k, v in b.groupby("block_group").g.sum().items():
            rec[k] += v
        b["home"] = home_of.reindex(b.route_id).to_numpy()
        for k, v in b.groupby(["home", "block_group"]).g.sum().items():
            flows[k] += v
        b["kind"] = kind_of.reindex(b.route_id).to_numpy()
        for k, v in b.groupby(["kind", "block_group"]).g.sum().items():
            by_kind[k] += v

    # running nox by home, out-of-region homes kept under one label
    home_key = np.where(home_in, home_bg, cfg.OUTSIDE)
    origin_run = pd.Series(summ.NOX.to_numpy() * w).groupby(home_key).sum()

    # two cold starts per round trip
    cs_home = cold_start_per_route(pd.Series(home_bg), "home") * w * home_in
    cs_work = cold_start_per_route(pd.Series(home_bg), "work") * w * work_in
    origin_cs = pd.Series(cs_home + cs_work).groupby(home_key).sum()
    receptor_cs = (pd.Series(cs_home).groupby(home_bg).sum()
                   .add(pd.Series(cs_work).groupby(work_bg).sum(), fill_value=0.0))
    cs_kind = pd.concat([pd.DataFrame({"kind": kind, "block_group": home_bg, "g": cs_home}),
                         pd.DataFrame({"kind": kind, "block_group": work_bg, "g": cs_work})])
    cs_kind = cs_kind[cs_kind.g > 0].groupby(["kind", "block_group"]).g.sum()

    t = pd.DataFrame({"origin_running": origin_run, "origin_cs": origin_cs,
                      "receptor_running": pd.Series(rec), "receptor_cs": receptor_cs}).fillna(0.0)
    commuters = pd.DataFrame({"kind": kind, "home": home_bg, "w": w})
    run_kind = pd.Series(by_kind, dtype=float)
    run_kind.index = pd.MultiIndex.from_tuples(list(by_kind), names=["kind", "block_group"])
    return {"table": t, "flows": pd.Series(flows), "by_kind": run_kind.add(cs_kind, fill_value=0.0),
            "commuters": commuters, "origin_run_by_kind": pd.DataFrame(
                {"kind": kind, "home": home_bg, "g": summ.NOX.to_numpy() * w + cs_home})}


# add net columns, drop the outside label
def finish(t):
    t = t.drop(index=cfg.OUTSIDE, errors="ignore").copy()
    t.index.name = "block_group"
    t["net_running_only"] = t.receptor_running - t.origin_running
    t["net_with_cs"] = (t.receptor_running + t.receptor_cs) - (t.origin_running + t.origin_cs)
    return t.sort_index()


# sanity checks written next to the tables
def checks(scn, t_all, t, t_a=None):
    lines = [f"scenario {scn}: nox, grams per weekday"]
    cs_o, cs_r = t_all.origin_cs.sum(), t_all.receptor_cs.sum()
    run_o, run_r = t_all.origin_running.sum(), t_all.receptor_running.sum()
    share = cs_o / (cs_o + run_o) * 100
    top = (t.receptor_running + t.receptor_cs).pipe(lambda r: r.max() / r.sum())
    lines += [f"running: origin (all homes) {run_o:,.0f} | receptor {run_r:,.0f} | rel diff "
              f"{abs(run_o - run_r) / max(run_o, 1):.1e} (0 when every home and route is in the region)",
              f"cold start: origin {cs_o:,.0f} | receptor {cs_r:,.0f} (should match)",
              f"cold-start share of nox {share:.1f}% (expect about 3-25%)",
              f"largest block group holds {top * 100:.2f}% of receptor nox (fail above 10%)"]
    ok = abs(cs_o - cs_r) <= 1e-6 * max(cs_o, 1) and top <= 0.10
    if t_a is not None:
        j = t.join(t_a, rsuffix="_a", how="left").fillna(0.0)
        short = int(((j.receptor_running - j.receptor_running_a) < -1e-6).sum())
        lines.append(f"block groups where b < a: {short} (must be 0)")
        ok &= short == 0
    lines.append("PASS" if ok else "FAIL")
    for x in lines:
        log.info(x)
    (cfg.BURDEN / f"checks_{scn}.txt").write_text("\n".join(lines) + "\n")
    return ok


# both scenarios, flows and the b split
def build_burdens():
    cfg.BURDEN.mkdir(parents=True, exist_ok=True)
    od = pd.read_parquet(cfg.OD_PAIRS)
    sets = {s: route_set_tables(s, od) for s in ("inside", "outside")}
    res = {}
    for scn, members in cfg.ROUTE_SETS.items():
        t_all = pd.concat([sets[m]["table"] for m in members]).groupby(level=0).sum()   # b = a + outside
        t = finish(t_all)
        t.reset_index().to_csv(cfg.BURDEN / f"burden_{scn}.csv", index=False)
        checks(scn, t_all, t, res.get("a"))
        res[scn] = t
        flows = pd.concat([sets[m]["flows"] for m in members]).groupby(level=[0, 1]).sum()
        flows.rename_axis(["home_bg", "receptor_bg"]).rename("nox_g").reset_index() \
            .to_parquet(cfg.BURDEN / f"flows_{scn}.parquet")
    write_split(sets["outside"])
    return res


# inbound and outbound commuters per block group
def write_split(o):
    k = o["by_kind"]
    out = pd.DataFrame({
        "inbound_receptor_g": k.get("inbound", pd.Series(dtype=float)),
        "outbound_receptor_g": k.get("outbound", pd.Series(dtype=float))})
    c = o["commuters"]
    g = o["origin_run_by_kind"]
    out["outbound_commuters"] = c[c.kind == "outbound"].groupby("home").w.sum()
    out["outbound_origin_g"] = g[g.kind == "outbound"].groupby("home").g.sum()
    out = out.drop(index=cfg.OUTSIDE, errors="ignore").fillna(0.0)
    out.index.name = "block_group"
    out.reset_index().to_csv(cfg.BURDEN / "split_b.csv", index=False)
    log.info(f"split: inbound {out.inbound_receptor_g.sum() / 1000:,.0f} kg | outbound "
             f"{out.outbound_receptor_g.sum() / 1000:,.0f} kg released in the region")
