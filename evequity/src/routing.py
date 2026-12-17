"""
routes every commute both ways with osrm and splits the emissions over block groups.

each od row is driven home to work and work to home. a leg's speed (distance over duration)
picks the emfac speed bin, the rate comes from the home block group's fleet, and the route
line is clipped to the nine-county block groups, so miles driven outside the region are
dropped. results are for one vehicle; commuter weights are applied later in burden.py.
work is checkpointed in chunks, so a stopped job resumes where it left off.
"""
import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import geopandas as gpd
import pandas as pd
import polyline
import requests
from pyproj import Transformer
from shapely.geometry import LineString

from . import config as cfg
from .emission_rates import resolve_rate, running_lookups

log = logging.getLogger(__name__)
MILE_M = 1609.344
_local = threading.local()


# bay area block groups and spatial index
def load_block_groups():
    bg = gpd.read_file(cfg.TIGER_BG, columns=["GEOID", "geometry"]).to_crs(cfg.CRS_LONLAT)
    bg = bg[bg.GEOID.str[:5].isin(cfg.COUNTIES)].reset_index(drop=True)
    return bg, bg.to_crs(cfg.CRS_METRIC), bg.sindex


# one projector per thread
def to_metric():
    if not hasattr(_local, "tr"):
        _local.tr = Transformer.from_crs(cfg.CRS_LONLAT, cfg.CRS_METRIC, always_xy=True)
    return _local.tr


# osrm route: coordinates, metres, seconds
def osrm_route(lon1, lat1, lon2, lat2):
    url = f"{cfg.OSRM_HOST}/route/v1/driving/{lon1},{lat1};{lon2},{lat2}?overview=full&geometries=polyline"
    data = requests.get(url, timeout=10).json()
    if not data.get("routes"):
        return None
    r = data["routes"][0]
    coords = polyline.decode(r["geometry"])                 # list of (lat, lon)
    return (coords, r.get("distance"), r.get("duration")) if len(coords) >= 2 else None


# miles of a route line in each block group
def clip_route(coords, geo):
    bg, bg_m, sindex = geo
    line = LineString([(lon, lat) for lat, lon in coords])
    hits = sindex.query(line, predicate="intersects")
    if not len(hits):
        return {}
    tr = to_metric()
    line_m = LineString([tr.transform(lon, lat) for lat, lon in coords])
    miles = {}
    for i in hits:
        part = line_m.intersection(bg_m.geometry.iloc[i])
        if not part.is_empty:
            gid = bg.GEOID.iloc[i]
            miles[gid] = miles.get(gid, 0.0) + part.length / MILE_M
    return miles                                            # stretches outside the region are not in here


# snap mph to the nearest emfac bin
def speed_bin(dist_m, dur_s):
    if not dist_m or not dur_s or dur_s <= 0:
        return cfg.SPEED_FALLBACK, True
    mph = (dist_m / MILE_M) / (dur_s / 3600)
    return min(cfg.SPEED_BINS, key=lambda b: abs(b - mph)), False


# one direction of a commute
def route_leg(lon1, lat1, lon2, lat2, geo):
    r = osrm_route(lon1, lat1, lon2, lat2)
    if r is None:
        return None
    coords, dist_m, dur_s = r
    miles = clip_route(coords, geo)
    if not miles:                                           # leg never enters the region
        return None
    sb, fallback = speed_bin(dist_m, dur_s)
    return {"miles": miles, "speed_bin": sb, "speed_fallback": fallback}


# home-to-work and back for one od row
def route_round_trip(row, geo, lookups):
    home_bg = row.h_geocode[:12]
    legs = [route_leg(row.home_lon, row.home_lat, row.work_lon, row.work_lat, geo),
            route_leg(row.work_lon, row.work_lat, row.home_lon, row.home_lat, geo)]
    if any(leg is None for leg in legs):
        return None, None
    per_bg = {}
    for leg in legs:
        rate = resolve_rate(home_bg, leg["speed_bin"], lookups)   # vehicle belongs to the home fleet
        for gid, mi in leg["miles"].items():
            acc = per_bg.setdefault(gid, dict.fromkeys(rate, 0.0))
            for p, g_per_mile in rate.items():
                acc[p] += mi * g_per_mile
    summary = {"route_id": row.Index, "leg1_miles": sum(legs[0]["miles"].values()),
               "leg2_miles": sum(legs[1]["miles"].values()), "leg1_speed_bin": legs[0]["speed_bin"],
               "leg2_speed_bin": legs[1]["speed_bin"],
               "speed_fallback": legs[0]["speed_fallback"] or legs[1]["speed_fallback"],
               "NOX": sum(v["NOX"] for v in per_bg.values())}
    rows = [{"route_id": row.Index, "block_group": g, **v} for g, v in per_bg.items()]
    return summary, rows


# route ids already written
def done_ids(out):
    ids = set()
    for f in list(out.glob("summary_*.parquet")) + list(out.glob("failed_*.parquet")):
        ids.update(pd.read_parquet(f, columns=["route_id"]).route_id)
    return ids


# route one route set with checkpoints
def run_routing(route_set, sample=None, workers=None):
    od = pd.read_parquet(cfg.OD_PAIRS)
    od = od[od.route_set == route_set]
    if sample:
        od = od.head(sample)
    out = cfg.ROUTES / route_set
    out.mkdir(parents=True, exist_ok=True)
    todo = od[~od.index.isin(done_ids(out))]
    log.info(f"{route_set}: {len(od):,} routes, {len(todo):,} left")
    geo, lookups = load_block_groups(), running_lookups()
    t0 = time.time()
    part = len(list(out.glob("summary_*.parquet")) + list(out.glob("failed_*.parquet")))   # never reuse a file name
    for start in range(0, len(todo), cfg.CHUNK):
        chunk = todo.iloc[start:start + cfg.CHUNK]
        with ThreadPoolExecutor(max_workers=workers or cfg.WORKERS) as ex:
            res = list(ex.map(lambda r: safe_round_trip(r, geo, lookups), chunk.itertuples()))
        ok = [r for r in res if r[0] is not None]
        failed = [{"route_id": rid} for rid, (s, _) in zip(chunk.index, res) if s is None]
        if ok:                                              # an empty file would break the resume check
            pd.DataFrame([s for s, _ in ok]).to_parquet(out / f"summary_{part:05d}.parquet")
            pd.DataFrame([x for _, rows in ok for x in rows]).to_parquet(out / f"bg_{part:05d}.parquet")
        if failed:
            pd.DataFrame(failed).to_parquet(out / f"failed_{part:05d}.parquet")
        part += 1
        n = start + len(chunk)
        rate = n / max(time.time() - t0, 1e-9)
        log.info(f"{route_set}: {n:,}/{len(todo):,} done, {len(failed)} failed in chunk, "
                 f"~{(len(todo) - n) / rate / 3600:.1f} h left")


# never let one bad route stop a chunk
def safe_round_trip(row, geo, lookups):
    try:
        return route_round_trip(row, geo, lookups)
    except Exception as e:                                  # network hiccup or bad geometry
        log.debug(f"route {row.Index}: {e}")
        return None, None
