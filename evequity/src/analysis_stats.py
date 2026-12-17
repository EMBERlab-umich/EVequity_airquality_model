"""
statistical tests behind the numbers in the paper, for scenarios a and b.

block groups with at least STATS_MIN_POP residents are used. burdens are kg nox per weekday,
net = receptor - origin with cold start (positive = the block group receives more than its
residents emit). rank-based tests are used throughout because the burden is heavily skewed.
covers totals, burden and net status vs income, race and education, within- vs between-county
race patterns, land use and major roads, the three-factor vulnerability index and its
threshold sensitivity, calenviroscreen health outcomes, out-of-region commuters (inbound and
outbound) and the follow-up checks (who emits vs receives, controls, strata, robustness).
results go to results/tables/stats and a readable summary to stats_results.md.
"""
import logging

import numpy as np
import pandas as pd
from scipy import stats as st

from . import config as cfg
from .analysis_regional import vulnerability_flags
from .data_demographics import CES_TRACT_COLS, zf

log = logging.getLogger(__name__)
OUT = cfg.TABLES / "stats"
DIMS = [("pct_under_100k", "Households under $100k"), ("pct_poc", "People of color"),
        ("pct_no_degree", "Adults 25+ without an associate degree")]
MD = []


# print and keep for the summary
def emit(s=""):
    log.info(s)
    MD.append(s)


# table in a markdown code block
def show(df, fmt="{:,.3f}"):
    emit("```\n" + df.to_string(float_format=lambda v: fmt.format(v)) + "\n```")


# spearman with n, nan-safe
def sp(x, y):
    m = ~(pd.isna(x) | pd.isna(y))
    xa, ya = np.asarray(x)[m], np.asarray(y)[m]
    if m.sum() < 10 or np.ptp(xa) == 0 or np.ptp(ya) == 0:
        return np.nan, np.nan, int(m.sum())
    r, p = st.spearmanr(xa, ya)
    return r, p, int(m.sum())


# spearman with fisher-z 95% ci
def rho_ci(x, y):
    r, _, n = sp(x, y)
    if np.isnan(r):
        return np.nan, np.nan, np.nan, n
    z, se = np.arctanh(r), 1 / np.sqrt(n - 3)
    return r, np.tanh(z - 1.96 * se), np.tanh(z + 1.96 * se), n


# weighted mean, nan-safe
def wmean(x, w):
    m = ~(pd.isna(x) | pd.isna(w))
    w = np.asarray(w)[m]
    return np.average(np.asarray(x)[m], weights=w) if m.any() and w.sum() > 0 else np.nan


# quintiles by rank
def quintile(s):
    return pd.qcut(s.rank(method="first"), 5, labels=["Q1", "Q2", "Q3", "Q4", "Q5"])


# block-group table for one scenario
def scenario_table(d, scn):
    x = d[d["pop"] >= cfg.STATS_MIN_POP].set_index("block_group").copy()
    x["receptor_total"] = x[f"receptor_{scn}"] / 1000
    x["origin_total"] = x[f"origin_{scn}"] / 1000
    x["net"] = x.receptor_total - x.origin_total
    x["net_running_only"] = x[f"net_running_only_{scn}"] / 1000
    x["burden_pc"] = x.receptor_total / x["pop"]
    x["percap_recv"] = x.receptor_total / x["pop"] * 1000            # g per resident
    x["percap_emit"] = x.origin_total / x["pop"] * 1000
    x["vuln2"], x["vuln3"], x["receiver"] = x.vuln_idx >= 2, x.vuln_idx >= 3, x.net > 0
    return x


# totals and cold-start share
def totals(scn):
    b = pd.read_csv(cfg.BURDEN / f"burden_{scn}.csv", dtype={"block_group": str})
    run, cs = b.receptor_running.sum() / 1000, b.receptor_cs.sum() / 1000
    emit(f"\n## totals, scenario {scn} (kg nox per weekday)")
    emit(f"- running {run:,.0f} | cold start {cs:,.0f} | cold-start share {cs / (run + cs) * 100:.1f}%")
    emit(f"- origin {(b.origin_running.sum() + b.origin_cs.sum()) / 1000:,.0f} vs receptor {run + cs:,.0f} "
         "(differ by the nox of homes outside the region)")


# per-capita burden vs demographics
def burden_vs_demographics(x, scn):
    emit(f"\n## per-capita receptor burden vs demographics, scenario {scn}")
    rows = []
    for col, lab in DIMS:
        r, p, n = sp(x[col], x.burden_pc)
        q = quintile(x[col])
        q1, q5 = x.loc[q == "Q1", "burden_pc"], x.loc[q == "Q5", "burden_pc"]
        rows.append({"demographic": lab, "spearman_rho": r, "p": p, "n": n, "median_Q1": q1.median(),
                     "median_Q5": q5.median(), "mwu_p_Q5_vs_Q1": st.mannwhitneyu(q5, q1).pvalue})
    t = pd.DataFrame(rows).set_index("demographic")
    show(t, "{:,.4g}")
    top = x.receptor_total.nlargest(max(1, len(x) // 100)).sum() / x.receptor_total.sum() * 100
    emit(f"- mean / median per-capita burden {x.burden_pc.mean() / x.burden_pc.median():.1f}x; "
         f"top 1% of block groups hold {top:.1f}% of the burden")
    t.to_csv(OUT / f"burden_vs_demographics_{scn}.csv")


# race pattern within vs between counties
def ethnicity_decomposition(x, scn):
    emit(f"\n## people of color vs per-capita burden, within and between counties, scenario {scn}")
    rs, ns = [], []
    for _, g in x.groupby("county"):
        r, _, n = sp(g.pct_poc, g.burden_pc)
        if n > 20 and not np.isnan(r):
            rs.append(r)
            ns.append(n)
    w = np.array(ns) - 3
    zbar = (w * np.arctanh(rs)).sum() / w.sum()                      # fisher-z mean, weight n - 3
    p = 2 * (1 - st.norm.cdf(abs(zbar * np.sqrt(w.sum()))))
    emit(f"- within county ({len(rs)} counties): rho {np.tanh(zbar):+.4f}, p {p:.2g}")
    cm = pd.DataFrame([{"county": c, "poc": wmean(g.pct_poc, g["pop"]),
                        "bpc": g.receptor_total.sum() / g["pop"].sum()} for c, g in x.groupby("county")]).set_index("county")
    for lab, c in [("between counties", cm), ("between counties without napa and sonoma",
                                              cm.drop(index=["06055", "06097"], errors="ignore"))]:
        r, p = st.spearmanr(c.poc, c.bpc)
        emit(f"- {lab} (n={len(c)}): rho {r:+.3f}, p {p:.3g} (few units, descriptive)")


# net status vs demographics
def net_vs_demographics(x, scn):
    emit(f"\n## net status vs demographics, scenario {scn}")
    rows = [{"demographic": lab, "net": nc, **dict(zip(["rho", "p", "n"], sp(x[col], x[nc])))}
            for col, lab in DIMS for nc in ("net_running_only", "net")]
    show(pd.DataFrame(rows).set_index(["demographic", "net"]), "{:,.4g}")
    out = []
    for col, lab in DIMS:
        q = quintile(x[col])
        for k in ("Q1", "Q3", "Q5"):
            m = q == k
            out.append({"dimension": lab, "group": k, "pop_weighted_net": wmean(x.loc[m, "net"], x.loc[m, "pop"]),
                        "median_net": x.loc[m, "net"].median()})
    for k, g in x.groupby("plurality"):
        out.append({"dimension": "plurality race", "group": f"{k} (n={len(g)})",
                    "pop_weighted_net": wmean(g.net, g["pop"]), "median_net": g.net.median()})
    t = pd.DataFrame(out).set_index(["dimension", "group"])
    emit("population-weighted mean net status by group (kg per block group):")
    show(t, "{:,.2f}")
    t.to_csv(OUT / f"net_by_group_{scn}.csv")


# net status by land use and roads
def land_use_roads(x, scn):
    emit(f"\n## land use and major roads, scenario {scn}")
    emit(f"(jobs center: job-end share >= {cfg.JOBS_HI}; residential: <= {cfg.JOBS_LO})")
    show(x.groupby("land_use")[["net", "net_running_only"]].agg(["median", "count"]), "{:,.2f}")
    groups = [g.net.values for _, g in x.groupby("land_use")]
    emit(f"- kruskal-wallis across land use: p {st.kruskal(*groups).pvalue:.3g}")
    show(x.groupby(x.road_class != "none").net.agg(["median", "count"]).rename_axis("major road"), "{:,.2f}")


# vulnerability index and threshold sensitivity
def vulnerability(x, scn):
    emit(f"\n## vulnerability index (income, people of color, education over 50%) and sensitivity, scenario {scn}")
    pw = lambda s: wmean(s.astype(float), x["pop"]) * 100
    f = lambda **k: vulnerability_flags(x, **k)
    regional = wmean(x.pct_poc, x["pop"])
    grid = [("baseline", f()), ("income < $75k", f(inc_col="pct_under_75k")),
            ("income < $125k", f(inc_col="pct_under_125k")), ("income < $150k", f(inc_col="pct_under_150k")),
            ("income flag at 35%", f(inc_thr=0.35)),
            ("poverty ratio >= 24% (mtc)", f(inc_col="pct_lowinc", inc_thr=0.24)),
            ("poverty ratio >= 28% (mtc 2021)", f(inc_col="pct_lowinc", inc_thr=0.28)),
            ("poverty ratio >= 35%", f(inc_col="pct_lowinc", inc_thr=0.35)),
            ("people of color 40%", f(poc_thr=0.4)), ("people of color 60%", f(poc_thr=0.6)),
            ("people of color 70% (mtc 2021)", f(poc_thr=0.7)), ("people of color 72% (mtc)", f(poc_thr=0.72)),
            (f"people of color > regional {regional * 100:.0f}% + 10 pts", f(poc_thr=regional + 0.10)),
            ("education 40%", f(edu_thr=0.4)), ("education 60%", f(edu_thr=0.6)),
            ("no high school, flag at 20%", f(edu_col="pct_lesshs", edu_thr=0.2))]
    base_idx = grid[0][1].sum(axis=1)
    rows = []
    for name, fl in grid:
        idx = fl.sum(axis=1)
        r_n, p_n, _ = sp(idx, x.net)
        row = {"scenario": name, "income_%": fl.income.mean() * 100, "poc_%": fl.ethnicity.mean() * 100,
               "edu_%": fl.education.mean() * 100, "pop_high_%": pw(idx == 3), "pop_zero_%": pw(idx == 0),
               "rho_vs_baseline_index": sp(idx, base_idx)[0], "rho_index_vs_net": r_n, "p_index_vs_net": p_n}
        ct = pd.crosstab(idx, x.land_use)
        if ct.shape[0] > 1 and ct.shape[1] > 1:
            row["chi2_p_vs_landuse"] = st.chi2_contingency(ct)[1]
        rows.append(row)
    comp = pd.concat([x[c].rank(pct=True) for c in ("pct_under_100k", "pct_poc", "pct_no_degree")], axis=1).mean(axis=1)
    rows.append({"scenario": "percentile composite (continuous)", "rho_vs_baseline_index": sp(comp, base_idx)[0],
                 "rho_index_vs_net": sp(comp, x.net)[0], "p_index_vs_net": sp(comp, x.net)[1]})
    t = pd.DataFrame(rows).set_index("scenario")
    show(t, "{:,.3f}")
    b = t.loc["baseline", "rho_index_vs_net"]
    tol = max(0.02, 0.5 * abs(b))                 # robust = same sign and within half the baseline effect
    moved = t.index[((t.rho_index_vs_net - b).abs() > tol)
                    | ((np.sign(t.rho_index_vs_net) != np.sign(b)) & (t.rho_index_vs_net.abs() >= 0.02))].tolist()
    emit(f"- index vs net status: baseline rho {b:+.3f}; " +
         (f"robust in every variant (within {tol:.3f})" if not moved else f"changes in: {', '.join(moved)}"))
    t.to_csv(OUT / f"vulnerability_sensitivity_{scn}.csv")


# tract-level ces health outcomes
def health(x, scn):
    emit(f"\n## health: calenviroscreen 5.0, scenario {scn}")
    ces = pd.read_csv(cfg.CES, low_memory=False)
    ces.columns = [c.strip() for c in ces.columns]
    tcol = next(c for c in CES_TRACT_COLS if c in ces.columns)
    ces["tract"] = zf(ces[tcol], 11)
    x = x.assign(tract=x.index.str[:11])
    g = x.groupby("tract").apply(lambda t: pd.Series({
        "pop": t["pop"].sum(), "receptor_total": t.receptor_total.sum(), "county": t.county.iloc[0],
        "under100": wmean(t.pct_under_100k, t.hh), "nodeg": wmean(t.pct_no_degree, t.pop25),
        "poc": wmean(t.pct_poc, t["pop"])}))
    g["burden_pc"] = g.receptor_total / g["pop"]
    g["log_burden"] = np.log10(g.burden_pc.clip(lower=1e-6))
    m = g.join(ces.drop(columns=["county"], errors="ignore").set_index("tract"), how="inner")
    emit(f"- tracts matched: {len(m):,}")
    outcomes = ["asthmaP", "cvdP", "diabetesP", "lbwP"]
    show(pd.DataFrame([{"outcome": c, **dict(zip(["rho", "p", "n"], sp(m.burden_pc, m[c])))}
                       for c in outcomes]).set_index("outcome"), "{:,.4g}")
    for c, lab in [("dieselP", "diesel pm"), ("trafficP", "traffic density"), ("pm25P", "pm2.5"), ("ozoneP", "ozone")]:
        if c in m:
            r, p, _ = sp(m.burden_pc, m[c])
            emit(f"- validation vs {lab}: rho {r:+.3f}, p {p:.2g}")
    import statsmodels.formula.api as smf
    mm = m.dropna(subset=["asthmaP", "log_burden", "under100", "nodeg", "poc", "county"])
    model = smf.ols("asthmaP ~ log_burden + under100 + nodeg + poc", data=mm)
    rows = []
    for lab, kw in [("nonrobust", {}), ("HC3", {"cov_type": "HC3"}),
                    ("county-clustered", {"cov_type": "cluster", "cov_kwds": {"groups": pd.factorize(mm.county)[0]}})]:
        res = model.fit(**kw)
        rows.append({"se": lab, "coef_log_burden": res.params["log_burden"], "p": res.pvalues["log_burden"],
                     "coef_no_degree": res.params["nodeg"], "p_no_degree": res.pvalues["nodeg"]})
    emit("- asthma percentile ~ log burden + income + education + people of color:")
    show(pd.DataFrame(rows).set_index("se"), "{:,.4g}")
    hi = m.burden_pc >= m.burden_pc.quantile(0.75)
    rows = []
    for c in outcomes:
        top = m[c] >= cfg.HEALTH_TOP
        ct = pd.crosstab(hi, top)
        orr, p = st.fisher_exact(ct) if ct.shape == (2, 2) else (np.nan, np.nan)
        rows.append({"outcome": c, "bay_tracts_top_quartile_%": top.mean() * 100,
                     "p(top health | top burden)": top[hi].mean() * 100,
                     "p(top health | rest)": top[~hi].mean() * 100, "odds_ratio": orr, "fisher_p": p})
    emit("- top-quartile burden tracts vs top-quartile health outcomes (statewide percentile >= 75):")
    show(pd.DataFrame(rows).set_index("outcome"), "{:,.3g}")
    m.to_csv(OUT / f"health_tracts_{scn}.csv")


# out-of-region commuters, b minus a
def outside_commuters(d):
    emit("\n## out-of-region commuters (b minus a)")
    x = d[d["pop"] >= cfg.STATS_MIN_POP].set_index("block_group")
    a, b = x.receptor_a / 1000, x.receptor_b / 1000
    emit(f"- total a {a.sum():,.0f} kg | total b {b.sum():,.0f} kg | outside share {(b.sum() - a.sum()) / b.sum() * 100:.1f}%")
    c = pd.DataFrame({"a": a, "b": b, "county": x.county}).groupby("county").sum()
    c["outside_share_%"] = (c.b - c.a) / c.b * 100
    c.index = [cfg.COUNTIES[i] for i in c.index]
    show(c.sort_values("outside_share_%", ascending=False), "{:,.1f}")
    c.to_csv(OUT / "outside_share_by_county.csv")
    share = ((b - a) / b.where(b > 0)).dropna()
    for col, lab in DIMS:
        r, p, _ = sp(x.loc[share.index, col], share)
        emit(f"- outside-commuter share vs {lab}: rho {r:+.3f}, p {p:.2g}")


# inbound exposure and outbound senders
def inbound_outbound(d):
    emit("\n## inbound commuters (live outside, work inside) and outbound (live inside, work outside)")
    x = d[d["pop"] >= cfg.STATS_MIN_POP].set_index("block_group").copy()
    x["inbound_g_per_resident"] = x.inbound_receptor_g / x["pop"]
    x["outbound_per_1000"] = x.outbound_commuters / x["pop"] * 1000
    x["outbound_g_per_resident"] = x.outbound_origin_g / x["pop"]
    vuln = x.vuln_idx >= 2
    rows, quint = [], []
    for y, lab in [("inbound_g_per_resident", "inbound nox received per resident"),
                   ("outbound_per_1000", "outbound commuters per 1,000 residents"),
                   ("outbound_g_per_resident", "outbound nox emitted per resident")]:
        for c, dl in DIMS:
            r, lo, hi, n = rho_ci(x[c], x[y])
            rows.append({"outcome": lab, "dimension": dl, "rho": r, "lo": lo, "hi": hi, "n": n})
            emit(f"- {lab} ~ {dl}: rho {r:+.3f} [{lo:+.3f}, {hi:+.3f}]")
            if y != "outbound_g_per_resident":
                q = x.groupby(quintile(x[c]), observed=True)[y].median()
                quint += [{"outcome": y, "dimension": c, "quintile": k, "median": v} for k, v in q.items()]
        v, nv = x.loc[vuln, y].dropna(), x.loc[~vuln, y].dropna()
        emit(f"  vulnerable (2+ factors) median {v.median():.3g} vs not {nv.median():.3g}, "
             f"mann-whitney p {st.mannwhitneyu(v, nv).pvalue:.2g}")
    pd.DataFrame(rows).to_csv(OUT / "inbound_outbound_spearman.csv", index=False)
    pd.DataFrame(quint).to_csv(OUT / "inbound_outbound_quintiles.csv", index=False)


# f1: who emits vs who receives
def f1_emit_vs_receive(T):
    emit("\n## f1. who emits vs who receives (spearman, 95% ci)")
    rows = [(s, lab, ylab, *rho_ci(t[c], t[y])) for s, t in T.items() for c, lab in DIMS
            for y, ylab in [("percap_emit", "emitted per resident (home side)"),
                            ("percap_recv", "received per resident (receptor side)"), ("net", "net status")]]
    d = pd.DataFrame(rows, columns=["scn", "dim", "outcome", "rho", "lo", "hi", "n"])
    show(d.set_index(["scn", "dim", "outcome"]), "{:+.3f}")
    d.to_csv(OUT / "f1_emit_vs_receive.csv", index=False)


# f2: education gradient with controls
def f2_education_controls(T):
    import statsmodels.formula.api as smf
    emit("\n## f2. education vs net-status rank, adding controls (county-clustered 95% ci)")
    specs = [("education only", "y ~ edu"), ("+ income, race", "y ~ edu + inc + poc"),
             ("+ land use, major road", "y ~ edu + inc + poc + C(land_use) + C(major_road)"),
             ("+ county fixed effects", "y ~ edu + inc + poc + C(land_use) + C(major_road) + C(county)")]
    out = []
    for s, t in T.items():
        x = pd.DataFrame({"y": t.net.rank(pct=True), "edu": t.pct_no_degree.rank(pct=True),
                          "inc": t.pct_under_100k.rank(pct=True), "poc": t.pct_poc.rank(pct=True),
                          "land_use": t.land_use.astype(str), "major_road": (t.road_class != "none").astype(str),
                          "county": t.county.astype(str)}).dropna()
        for lab, f in specs:
            m = smf.ols(f, data=x).fit(cov_type="cluster", cov_kwds={"groups": pd.factorize(x.county)[0]})
            lo, hi = m.conf_int().loc["edu"]
            out.append((s, lab, m.params["edu"], lo, hi, int(m.nobs), m.rsquared))
    d = pd.DataFrame(out, columns=["scn", "spec", "coef", "lo", "hi", "n", "r2"])
    show(d.set_index(["scn", "spec"]), "{:+.3f}")
    d.to_csv(OUT / "f2_education_controls.csv", index=False)


# f3: education gradient inside strata
def f3_education_strata(T):
    emit("\n## f3. education vs net status inside counties and land-use classes (strata with 30+ block groups)")
    rows = []
    for s, t in T.items():
        for by, key in [("county", t.county.map(cfg.COUNTIES)), ("land use", t.land_use.astype(str))]:
            for k, idx in t.groupby(key).groups.items():
                r, lo, hi, n = rho_ci(t.loc[idx, "pct_no_degree"], t.loc[idx, "net"])
                if n >= 30 and not np.isnan(r):
                    rows.append((s, by, k, r, lo, hi, n))
    d = pd.DataFrame(rows, columns=["scn", "by", "group", "rho", "lo", "hi", "n"])
    show(d.set_index(["scn", "by", "group"]), "{:+.3f}")
    d.to_csv(OUT / "f3_education_strata.csv", index=False)


# f4: vulnerable share of people vs burden
def f4_vulnerable_shares(T):
    emit("\n## f4. share of people vs share of burden by vulnerability tier (ratio 1 = proportional)")
    rows = []
    for s, t in T.items():
        for k in range(4):
            m = t.vuln_idx == k
            rows.append({"scn": s, "tier": f"{k} factors", "bgs_%": m.mean() * 100,
                         "people_%": t.loc[m, "pop"].sum() / t["pop"].sum() * 100,
                         "received_%": t.loc[m, "receptor_total"].sum() / t.receptor_total.sum() * 100,
                         "emitted_%": t.loc[m, "origin_total"].sum() / t.origin_total.sum() * 100})
    d = pd.DataFrame(rows)
    d["received_per_person_ratio"] = d["received_%"] / d["people_%"]
    d["emitted_per_person_ratio"] = d["emitted_%"] / d["people_%"]
    show(d.set_index(["scn", "tier"]), "{:,.2f}")
    d.to_csv(OUT / "f4_vulnerable_shares.csv", index=False)


# f5: vulnerable x net receiver
def f5_quadrants(T):
    emit("\n## f5. vulnerable (2+ factors) x net receiver")
    rows = []
    for s, t in T.items():
        for v in (True, False):
            for r_ in (True, False):
                m = (t.vuln2 == v) & (t.receiver == r_)
                rows.append({"scn": s, "vulnerable": v, "net_receiver": r_, "bgs": int(m.sum()),
                             "people_%": t.loc[m, "pop"].sum() / t["pop"].sum() * 100,
                             "median_net_kg": t.loc[m, "net"].median()})
        o, p = st.fisher_exact(pd.crosstab(t.vuln2, t.receiver).values)
        emit(f"- {s}: fisher exact, vulnerable vs net receiver: odds ratio {o:.2f}, p {p:.2g}")
    pd.DataFrame(rows).to_csv(OUT / "f5_quadrants.csv", index=False)


# f6: robustness of the headline rhos
def f6_robustness(T):
    emit("\n## f6. robustness: drop the top 1%, running only, population-weighted")
    rows = []
    for s, t in T.items():
        keep = t.receptor_total <= t.receptor_total.quantile(.99)
        for lab, tt, y in [("all block groups", t, "net"), ("drop top 1% by burden", t[keep], "net"),
                           ("running only (no cold start)", t, "net_running_only")]:
            rows += [(s, lab, dl, *rho_ci(tt[c], tt[y])) for c, dl in DIMS]
        for c, dl in DIMS:                                   # population-weighted rank correlation
            x, y, w = t[c].rank().to_numpy(), t.net.rank().to_numpy(), t["pop"].to_numpy(float)
            ok = ~(np.isnan(x) | np.isnan(y))
            x, y, w = x[ok], y[ok], w[ok]
            mx, my = np.average(x, weights=w), np.average(y, weights=w)
            r = np.average((x - mx) * (y - my), weights=w) / np.sqrt(
                np.average((x - mx) ** 2, weights=w) * np.average((y - my) ** 2, weights=w))
            rows.append((s, "population-weighted", dl, r, np.nan, np.nan, int(ok.sum())))
    d = pd.DataFrame(rows, columns=["scn", "variant", "dim", "rho", "lo", "hi", "n"])
    show(d.pivot_table(index=["scn", "dim"], columns="variant", values="rho"), "{:+.3f}")
    d.to_csv(OUT / "f6_robustness.csv", index=False)


# f7: profile of the top-decile burden
def f7_top_decile(T):
    emit("\n## f7. top-decile receptor burden block groups vs the rest")
    rows = []
    for s, t in T.items():
        top = t.receptor_total >= t.receptor_total.quantile(.9)
        for lab, c in [("2+ vulnerability factors", t.vuln2), ("3 factors", t.vuln3)]:
            o, p = st.fisher_exact(pd.crosstab(top, c).values)
            rows.append((s, lab, c[top].mean() * 100, c[~top].mean() * 100, o, p))
            emit(f"- {s} {lab}: {c[top].mean():.1%} of top decile vs {c[~top].mean():.1%} of the rest; "
                 f"odds ratio {o:.2f}, p {p:.2g}")
        for c, dl in DIMS:
            u = st.mannwhitneyu(t.loc[top, c].dropna(), t.loc[~top, c].dropna())
            emit(f"- {s} {dl}: median {t.loc[top, c].median():.2f} vs {t.loc[~top, c].median():.2f}, p {u.pvalue:.2g}")
        emit(f"- {s} land use of the top decile: {t.loc[top, 'land_use'].value_counts(normalize=True).round(2).to_dict()}")
    pd.DataFrame(rows, columns=["scn", "group", "top_%", "rest_%", "odds", "p"]).to_csv(OUT / "f7_top_decile.csv",
                                                                                        index=False)


# every test, both scenarios
def run_stats():
    OUT.mkdir(parents=True, exist_ok=True)
    d = pd.read_csv(cfg.TABLES / "bg_results.csv", dtype={"block_group": str, "county": str, "tract": str})
    T = {s: scenario_table(d, s) for s in cfg.ROUTE_SETS}
    for s, x in T.items():
        emit(f"\n# scenario {s}: {len(x):,} block groups with {cfg.STATS_MIN_POP}+ residents")
        totals(s)
        burden_vs_demographics(x, s)
        ethnicity_decomposition(x, s)
        net_vs_demographics(x, s)
        land_use_roads(x, s)
        vulnerability(x, s)
        health(x, s)
    outside_commuters(d)
    inbound_outbound(d)
    for f in (f1_emit_vs_receive, f2_education_controls, f3_education_strata, f4_vulnerable_shares,
              f5_quadrants, f6_robustness, f7_top_decile):
        f(T)
    for s, x in T.items():
        x.to_csv(OUT / f"bg_stats_table_{s}.csv")
    (cfg.TABLES / "stats_results.md").write_text("\n".join(MD) + "\n")
