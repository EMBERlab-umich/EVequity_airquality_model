"""
emission rates for light-duty commute vehicles from emfac2025 and the 2022 fleet database.

running rates are g/mile by speed bin (running exhaust plus brake and tire wear), cold-start
rates are g/start for a given soak time. both are weighted by each block group's own fleet mix
(vehicle class and fuel), with county and region rates as fallbacks for block groups that have
no fleet records. counties split across two air basins get the mean of the two basin rates.
"""
import logging

import geopandas as gpd
import numpy as np
import pandas as pd

from . import config as cfg

log = logging.getLogger(__name__)

POLLUTANT_MAP = {"NOx": "NOX", "PM2_5": "PM25", "ROG": "VOC", "SOx": "SOx", "CO2": "CO2"}
FUEL_MAP = {"Gas": "Gasoline", "Dsl": "Diesel", "BEV": "Electricity", "Phe": "Plug-in Hybrid"}
VEHCLASS_MAP = {"P": "LDA", "T1": "LDT1", "T2": "LDT2"}
FLEET_SKIPROWS = 12


# fleet counts by block group, class, fuel
def load_fleet(force=False):
    if cfg.FLEET.exists() and not force:
        return pd.read_parquet(cfg.FLEET)
    parts = []
    for fips, name in cfg.COUNTIES.items():
        p = cfg.FLEET_DIR / f"FleetDB-{name.replace(' ', '')}-2022.csv"
        d = pd.read_csv(p, skiprows=FLEET_SKIPROWS)
        parts.append(d)
    f = pd.concat(parts, ignore_index=True)
    ft, tech = f["Fuel Type"].astype(str).str.strip(), f["Fuel Technology"].astype(str).str.strip()
    f["fuel"] = np.select([(ft == "Gasoline") & (tech == "ICE"), (ft == "Gasoline") & (tech == "PHEV"),
                           ft == "Electric", ft == "Diesel"],
                          ["Gasoline", "Plug-in Hybrid", "Electricity", "Diesel"], default="")
    f = f[f.fuel != ""]                                       # drops natural gas and hydrogen
    f["vehicle_class"] = f["Vehicle Category"].replace(VEHCLASS_MAP)
    f = f[f.vehicle_class.isin(VEHCLASS_MAP.values())]
    f["block_group"] = f["Census Block Group Code"].astype(str).str.zfill(12)
    f["county"] = f.block_group.str[:5]
    f["vehicles"] = pd.to_numeric(f["Vehicle Population"], errors="coerce").fillna(0)
    out = (f.groupby(["block_group", "county", "vehicle_class", "fuel"], as_index=False)["vehicles"].sum())
    cfg.PROCESSED.mkdir(parents=True, exist_ok=True)
    out.to_parquet(cfg.FLEET)
    log.info(f"fleet: {out.vehicles.sum():,.0f} vehicles in {out.block_group.nunique():,} block groups")
    return out


# emfac sub_area name to county fips
def subarea_to_fips(subareas):
    c = gpd.read_file(cfg.TIGER_COUNTY, columns=["STATEFP", "COUNTYFP", "NAME"], ignore_geometry=True)
    c = c[c.STATEFP == cfg.STATE_FIPS]
    name_to_fips = dict(zip(c.NAME, c.STATEFP + c.COUNTYFP))
    return {s: name_to_fips.get(s.rsplit(" (", 1)[0].strip()) for s in subareas}   # "Alameda (SF)" -> 06001


# emfac rows for the light-duty fleet
def load_emfac(processes):
    d = pd.read_csv(cfg.EMFAC_RATES)
    d = d[d.process.isin(processes) & d.pollutant.isin(POLLUTANT_MAP)
          & d.vehicle_class.isin(VEHCLASS_MAP.values())].copy()
    d["fuel"] = d["fuel"].map(FUEL_MAP)
    d["county"] = d.sub_area.map(subarea_to_fips(d.sub_area.unique()))
    d = d.dropna(subset=["fuel", "county"])
    d["pollutant"] = d.pollutant.map(POLLUTANT_MAP)
    return d


# county rates: sum processes per basin, then mean over basins
def county_rates(d, keys):
    per_basin = d.groupby(["sub_area", "county", "vehicle_class", "fuel", "pollutant"] + keys,
                          as_index=False)["emission_rate"].sum()
    cty = per_basin.groupby(["county", "vehicle_class", "fuel", "pollutant"] + keys,
                            as_index=False)["emission_rate"].mean()   # mean, never sum, across basins
    return cty.pivot_table(index=["county", "vehicle_class", "fuel"] + keys, columns="pollutant",
                           values="emission_rate").reset_index()


# fleet-weighted rate per group of keys
def fleet_weighted(fleet, rates, by, keys, ev_zero=False):
    pol = [p for p in cfg.POLLUTANTS if p in rates.columns]
    m = fleet.merge(rates, on=["county", "vehicle_class", "fuel"], how="left")
    if ev_zero:                                              # evs have no cold start but stay in the weights
        ev = m.fuel == "Electricity"
        m.loc[ev, pol] = m.loc[ev, pol].fillna(0.0)
    m = m.dropna(subset=pol)                                 # class / fuel combos with no emfac rate
    w = m["vehicles"] / m.groupby(by + keys)["vehicles"].transform("sum")
    out = m[by + keys].copy()
    for p in pol:
        out[p] = m[p] * w
    return out.groupby(by + keys, as_index=False)[pol].sum()


# running g/mile by block group and speed
def build_running_rates(force=False):
    if cfg.RUN_RATES_BG.exists() and not force:
        return pd.read_parquet(cfg.RUN_RATES_BG), pd.read_parquet(cfg.RUN_RATES_COUNTY)
    d = load_emfac(cfg.PER_MILE_PROCESSES)
    d = d[d.speed_time.between(5, 90)].copy()
    d["speed_bin"] = d.speed_time.astype(int)
    rates = county_rates(d, ["speed_bin"])
    fleet = load_fleet()
    bg = fleet_weighted(fleet, rates, ["block_group"], ["speed_bin"])
    cty = fleet_weighted(fleet, rates, ["county"], ["speed_bin"])
    bg.to_parquet(cfg.RUN_RATES_BG)
    cty.to_parquet(cfg.RUN_RATES_COUNTY)
    log.info(f"running NOx median {bg.NOX.median():.4f} g/mile across block groups and speeds")
    return bg, cty


# cold-start g/start by block group and soak
def build_cold_start_rates(force=False):
    if cfg.CS_RATES.exists() and not force:
        return pd.read_parquet(cfg.CS_RATES)
    d = load_emfac(["STREX"])
    bins = np.sort(d.speed_time.dropna().unique())          # for strex this column holds soak minutes
    fleet = load_fleet()
    out = []
    for name, soak in [("home", cfg.SOAK_HOME_MIN), ("work", cfg.SOAK_WORK_MIN)]:
        use = bins[np.abs(bins - soak).argmin()]
        rates = county_rates(d[d.speed_time == use], [])
        f = fleet.assign(region="bay")
        for level in ("block_group", "county", "region"):
            r = fleet_weighted(f, rates, [level], [], ev_zero=True).rename(columns={level: "key"})
            out.append(r.assign(start=name, level=level))
        log.info(f"cold start at {name}: soak bin {use:g} min")
    cs = pd.concat(out, ignore_index=True)
    cs.to_parquet(cfg.CS_RATES)
    return cs


# lookups used inside the routing loop
def running_lookups():
    bg, cty = build_running_rates()
    pol = [p for p in cfg.POLLUTANTS if p in bg.columns]
    reg = cty.groupby("speed_bin", as_index=False)[pol].mean()

    # table rows to a keyed dict
    def as_dict(df, keys):
        vals = df[pol].to_numpy()
        ids = list(df[keys].itertuples(index=False, name=None))
        return {(k if len(keys) > 1 else k[0]): dict(zip(pol, v)) for k, v in zip(ids, vals)}
    return (as_dict(bg, ["block_group", "speed_bin"]), as_dict(cty, ["county", "speed_bin"]),
            as_dict(reg, ["speed_bin"]))


# running rate for a home bg and speed bin
def resolve_rate(home_bg, speed_bin, lookups):
    bg, cty, reg = lookups
    return (bg.get((home_bg, speed_bin)) or cty.get((home_bg[:5], speed_bin))
            or reg.get(speed_bin) or reg[cfg.SPEED_FALLBACK])


# cold-start g/start per route for one start
def cold_start_per_route(home_bg, start, pollutant="NOX"):
    cs = build_cold_start_rates()
    cs = cs[cs.start == start]
    by_level = {lv: cs[cs.level == lv].set_index("key")[pollutant] for lv in ("block_group", "county", "region")}
    r = home_bg.map(by_level["block_group"])
    r = r.fillna(home_bg.str[:5].map(by_level["county"]))   # county fallback, also for homes outside the region
    return r.fillna(float(by_level["region"].iloc[0])).to_numpy(float)
