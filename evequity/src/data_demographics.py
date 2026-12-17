"""
block-group demographics, screening flags, locale and road class for the analysis.

acs 2018-2022 block-group tables give race and ethnicity, poverty, education and age. two
screening flags are built from them and from calenviroscreen: an ejscreen-style demographic
index ((people of color + low income) / 2, high = 80th statewide percentile or above) and the
ces 5.0 disadvantaged-tract flag (75th percentile or above). nces edge locales split block
groups into rural + town and city + suburban, and tiger primary / secondary roads give each
block group a road class.
"""
import logging
import os
import time

import geopandas as gpd
import numpy as np
import pandas as pd
import requests

from . import config as cfg

log = logging.getLogger(__name__)

ACS_TABLES = {"B03002": 21, "B15003": 25, "C17002": 8, "B01001": 49, "B19001": 17}   # table: number of estimate columns
RACE = [("NH White", "B03002_003E"), ("NH Black", "B03002_004E"),
        ("NH American Indian / Alaska Native", "B03002_005E"), ("NH Asian", "B03002_006E"),
        ("NH Native Hawaiian / Pacific Islander", "B03002_007E"), ("NH Other race", "B03002_008E"),
        ("NH Multiracial", "B03002_009E"), ("Hispanic / Latino", "B03002_012E")]
LOWINC_COLS = [f"C17002_{i:03d}E" for i in range(2, 8)]          # under 2x the poverty line
LESSHS_COLS = [f"B15003_{i:03d}E" for i in range(2, 17)]         # adults 25+ without a diploma
UNDER5_COLS = ["B01001_003E", "B01001_027E"]
OVER64_COLS = [f"B01001_{i:03d}E" for i in list(range(20, 26)) + list(range(44, 50))]
INC_COLS = [f"B19001_{i:03d}E" for i in range(1, 18)]           # households by income bin
AGE_BINS = {"Under 5": [3], "5-17": [4, 5, 6], "18-24": [7, 8, 9, 10], "25-44": [11, 12, 13, 14],
            "45-64": [15, 16, 17, 18, 19], "65 and over": [20, 21, 22, 23, 24, 25]}
AGE_GROUPS = {k: [f"B01001_{i:03d}E" for i in v] + [f"B01001_{i + 24:03d}E" for i in v]   # male + female
              for k, v in AGE_BINS.items()}
CES_SCORE_COLS = ["CIscoreP", "CES5ScoreP", "CESScoreP", "cesP", "CIscore_P"]
CES_TRACT_COLS = ["tract", "Tract", "Census Tract", "TRACT", "GEOID", "geoid"]


# zero-padded geoid strings
def zf(s, n):
    return s.astype(str).str.strip().str.replace(r"\.0$", "", regex=True).str.zfill(n)


# one census api call, retried
def fetch_acs(year, variables, key):
    params = {"get": ",".join(["NAME"] + variables), "for": "block group:*",
              "in": f"state:{cfg.STATE_FIPS} county:* tract:*"}
    if key:
        params["key"] = key
    for attempt in range(6):
        try:
            r = requests.get(f"https://api.census.gov/data/{year}/acs/acs5", params=params, timeout=240)
            r.raise_for_status()
            rows = r.json()
            d = pd.DataFrame(rows[1:], columns=rows[0])
            d["GEOID"] = d.state + d.county + d.tract + d["block group"]
            return d[["GEOID"] + variables]
        except (requests.RequestException, ValueError) as e:
            log.warning(f"acs call failed ({e}), retrying")
            time.sleep(2 ** attempt)
    raise RuntimeError("census api did not answer")


# all california block groups, one file per table
def download_acs(year=2022):
    key = os.environ.get("CENSUS_API_KEY", "")              # never hard-code the key
    cfg.ACS_DIR.mkdir(parents=True, exist_ok=True)
    for table, k in ACS_TABLES.items():
        cols = [f"{table}_{i:03d}E" for i in range(1, k + 1)]
        parts = [fetch_acs(year, cols[i:i + 45], key) for i in range(0, len(cols), 45)]   # api limit 50 vars
        d = parts[0]
        for p in parts[1:]:
            d = d.merge(p, on="GEOID")
        for c in cols:
            v = pd.to_numeric(d[c], errors="coerce")
            d[c] = v.where(v >= 0)                          # acs sentinels like -666666666 become blank
        d.to_csv(cfg.ACS_DIR / f"acs{year}_bg_{table}.csv", index=False)
        log.info(f"acs {table}: {len(d):,} block groups")


# acs table, bay area or statewide
def load_acs(table, cols, bay_only=True):
    d = pd.read_csv(cfg.ACS_DIR / f"acs2022_bg_{table}.csv", dtype=str)
    if "GEO_ID" in d.columns:                               # data.census.gov export: label row, 1500000US prefix
        d = d.iloc[1:]
        d["GEOID"] = d.GEO_ID.str.replace("1500000US", "", regex=False)
    d = d[d.GEOID.str.len() == 12]
    d["block_group"] = zf(d.GEOID, 12)
    if bay_only:
        d = d[d.block_group.str[:5].isin(cfg.COUNTIES)]
    out = d[["block_group"]].copy()
    for c in cols:
        out[c] = pd.to_numeric(d[c], errors="coerce").clip(lower=0)
    return out


# ejscreen-style high demographic index flag
def high_di_flag():
    eth = load_acs("B03002", ["B03002_001E", "B03002_003E"], bay_only=False)
    pov = load_acs("C17002", ["C17002_001E"] + LOWINC_COLS, bay_only=False)
    d = eth.merge(pov, on="block_group")
    poc = (d.B03002_001E - d.B03002_003E) / d.B03002_001E.replace(0, np.nan)
    low = d[LOWINC_COLS].sum(axis=1) / d.C17002_001E.replace(0, np.nan)
    di = (poc + low) / 2
    pct = (di.rank(method="min") - 1) / di.notna().sum() * 100   # statewide percentile, ties take the lower
    return pd.DataFrame({"block_group": d.block_group, "di": di, "hidi": (pct >= cfg.DI_HIGH).where(di.notna())})


# calenviroscreen 5.0 disadvantaged tracts
def load_ces():
    c = pd.read_csv(cfg.CES, low_memory=False)
    c.columns = [x.strip() for x in c.columns]
    tcol = next(x for x in CES_TRACT_COLS if x in c.columns)
    scol = next(x for x in CES_SCORE_COLS if x in c.columns)
    v = pd.to_numeric(c[scol], errors="coerce")
    v = v.where(v >= 0)
    return pd.DataFrame({"tract": zf(c[tcol], 11), "ces_pct": v, "ces_dac": (v >= cfg.CES_TOP).where(v.notna())})


# nces locale grouped in two
def load_nces():
    d = pd.read_csv(cfg.NCES_LOCALE, dtype=str)
    d["block_group"] = zf(d.GEOID, 12)
    loc = d.nces_locale_4.str.strip().str.lower()
    d["locale"] = np.select([loc.isin(["rural", "town"]), loc.isin(["city", "suburban", "suburb"])],
                            cfg.LOCALES, None)
    return d[d.block_group.str[:5].isin(cfg.COUNTIES)].drop_duplicates("block_group")[["block_group", "locale"]]


# block-group shapes and land area
def load_geo():
    g = gpd.read_file(cfg.TIGER_BG, columns=["GEOID", "ALAND", "geometry"])
    g["block_group"] = zf(g.GEOID, 12)
    g = g[g.block_group.str[:5].isin(cfg.COUNTIES)][["block_group", "ALAND", "geometry"]].to_crs(cfg.CRS_METRIC)
    g["land_km2"] = pd.to_numeric(g.ALAND) / 1e6
    tract = g.block_group.str[5:11]
    # water-only tracts and the farallon islands are kept in the data but not drawn
    g["on_map"] = ~(tract.str.startswith("99") | ((g.block_group.str[:5] == "06075") & (tract == "980401"))
                    | (g.land_km2 <= 0))
    return g.reset_index(drop=True)


# primary, secondary or no major road
def road_classes(geo):
    rd = gpd.read_file(cfg.TIGER_ROADS, columns=["MTFCC", "geometry"])
    rd = rd[rd.MTFCC.isin(["S1100", "S1200"])].to_crs(cfg.CRS_METRIC)
    hit = gpd.sjoin(geo[["block_group", "geometry"]], rd, predicate="intersects")
    prim = set(hit.loc[hit.MTFCC == "S1100", "block_group"])
    sec = set(hit.loc[hit.MTFCC == "S1200", "block_group"]) - prim
    cls = np.where(geo.block_group.isin(prim), "primary", np.where(geo.block_group.isin(sec), "secondary", "none"))
    return pd.DataFrame({"block_group": geo.block_group, "road_class": cls}), rd[rd.MTFCC == "S1100"]


# one row per block group, every attribute
def build_bg_table(geo):
    eth = load_acs("B03002", ["B03002_001E"] + [c for _, c in RACE])
    pov = load_acs("C17002", ["C17002_001E"] + LOWINC_COLS)
    edu = load_acs("B15003", [f"B15003_{i:03d}E" for i in range(1, 26)])
    age = load_acs("B01001", [f"B01001_{i:03d}E" for i in range(1, 50)])
    inc = load_acs("B19001", INC_COLS)
    roads, _ = road_classes(geo)
    d = geo.drop(columns="geometry")
    for t in (eth, pov, edu, age, inc, high_di_flag(), load_nces(), roads):
        d = d.merge(t, on="block_group", how="left")
    d["tract"] = d.block_group.str[:11]
    d = d.merge(load_ces(), on="tract", how="left")
    d["county"] = d.block_group.str[:5]
    d["pop"] = d.B03002_001E.fillna(0)
    d["pct_poc"] = 1 - d.B03002_003E / d.B03002_001E.replace(0, np.nan)
    d["pct_lowinc"] = d[LOWINC_COLS].sum(axis=1) / d.C17002_001E.replace(0, np.nan)
    d["pct_lesshs"] = d[LESSHS_COLS].sum(axis=1) / d.B15003_001E.replace(0, np.nan)
    edu = d.B15003_001E.replace(0, np.nan)
    d["pct_no_degree"] = 1 - d[[f"B15003_{i:03d}E" for i in range(21, 26)]].sum(axis=1) / edu   # no associate or higher
    d["pct_no_ba"] = 1 - d[[f"B15003_{i:03d}E" for i in range(22, 26)]].sum(axis=1) / edu
    d["pop25"] = d.B15003_001E
    hh = d.B19001_001E.replace(0, np.nan)
    d["hh"] = d.B19001_001E
    for top, last in [(75, 12), (100, 13), (125, 14), (150, 15)]:                         # under $75k .. $150k
        d[f"pct_under_{top}k"] = d[[f"B19001_{i:03d}E" for i in range(2, last + 1)]].sum(axis=1) / hh
    for k, cols in AGE_GROUPS.items():
        d[k] = d[cols].sum(axis=1)
    plur = pd.DataFrame({"White": d.B03002_003E, "Black": d.B03002_004E, "Asian": d.B03002_006E,
                         "Hispanic": d.B03002_012E}).fillna(0)
    plur["Other"] = (d.B03002_001E.fillna(0) - plur.sum(axis=1)).clip(lower=0)
    d["plurality"] = plur.idxmax(axis=1)
    log.info(f"block groups: {len(d):,}, residents {d['pop'].sum():,.0f}, no locale {int(d.locale.isna().sum())}")
    return d
