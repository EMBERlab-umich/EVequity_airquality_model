"""
builds the commute od table that every later step reads.

lodes 2022 od_main gives one row per home block and work block with S000 commuters. each block
gets its centroid from the tiger block shapefile, and each row is tagged as an inside route
(home and work both in the nine counties) or an outside route (only one end inside).
scenario a uses the inside routes, scenario b uses both sets.
"""
import logging

import geopandas as gpd
import pandas as pd

from . import config as cfg

log = logging.getLogger(__name__)


# read lodes od rows as strings
def load_lodes():
    od = pd.read_csv(cfg.LODES_OD, usecols=["w_geocode", "h_geocode", cfg.WEIGHT_COL],
                     dtype={"w_geocode": str, "h_geocode": str})
    od["w_geocode"] = od["w_geocode"].str.zfill(15)
    od["h_geocode"] = od["h_geocode"].str.zfill(15)
    log.info(f"lodes od rows: {len(od):,}")
    return od


# block centroids in lon / lat
def block_centroids():
    b = gpd.read_file(cfg.TIGER_BLOCKS, columns=["GEOID20", "geometry"])
    c = b.to_crs(cfg.CRS_METRIC).geometry.centroid.to_crs(cfg.CRS_LONLAT)   # centroid in metres, not degrees
    return pd.DataFrame({"block": b["GEOID20"].astype(str).str.zfill(15), "lon": c.x, "lat": c.y})


# od pairs touching the region, tagged by route set
def build_od_pairs(force=False):
    if cfg.OD_PAIRS.exists() and not force:
        log.info(f"using cached {cfg.OD_PAIRS}")
        return pd.read_parquet(cfg.OD_PAIRS)
    od = load_lodes()
    bay = list(cfg.COUNTIES)
    od["home_in"] = od["h_geocode"].str[:5].isin(bay)
    od["work_in"] = od["w_geocode"].str[:5].isin(bay)
    od = od[od.home_in | od.work_in].copy()
    od["route_set"] = (od.home_in & od.work_in).map({True: "inside", False: "outside"})

    cen = block_centroids().set_index("block")
    od = od.join(cen.add_prefix("home_"), on="h_geocode").join(cen.add_prefix("work_"), on="w_geocode")
    miss = od[["home_lon", "work_lon"]].isna().any(axis=1)
    if miss.any():
        log.warning(f"{int(miss.sum()):,} od rows have a block with no centroid, dropped")
        od = od[~miss]

    od = od.reset_index(drop=True)
    od.index.name = "route_id"                      # stable id used by routing and every later step
    cfg.PROCESSED.mkdir(parents=True, exist_ok=True)
    od.to_parquet(cfg.OD_PAIRS)
    for s, n in od.route_set.value_counts().items():
        log.info(f"{s} routes: {n:,} rows, {od.loc[od.route_set == s, cfg.WEIGHT_COL].sum():,.0f} commuters")
    return od
