"""
paths and settings shared by every step of the pipeline.

all inputs live under data/raw, intermediate tables under data/processed and every result
under results. set the EVEQUITY_ROOT environment variable to run from a different folder.
"""
import os
from pathlib import Path

ROOT = Path(os.environ.get("EVEQUITY_ROOT", Path(__file__).resolve().parent.parent))

# input data
RAW = ROOT / "data" / "raw"
LODES_OD = RAW / "lodes" / "ca_od_main_JT00_2022.csv"
TIGER_BLOCKS = RAW / "tiger" / "tl_2023_06_tabblock20" / "tl_2023_06_tabblock20.shp"
TIGER_BG = RAW / "tiger" / "tl_2023_06_bg" / "tl_2023_06_bg.shp"
TIGER_COUNTY = RAW / "tiger" / "tl_2020_us_county" / "tl_2020_us_county.shp"
TIGER_ROADS = RAW / "tiger" / "tl_2023_06_prisecroads" / "tl_2023_06_prisecroads.shp"
EMFAC_RATES = RAW / "emfac" / "EMFAC2025_v2.1.1_PL_Statewide_2022_Annual_ers_20260901004216.csv"
FLEET_DIR = RAW / "emfac" / "fleet"
ACS_DIR = RAW / "acs2022"
CES = RAW / "calenviroscreen" / "calenviroscreen50_070126.csv"
NCES_LOCALE = RAW / "nces" / "bg_nces_locale.csv"

# intermediate tables
PROCESSED = ROOT / "data" / "processed"
OD_PAIRS = PROCESSED / "od_pairs.parquet"
FLEET = PROCESSED / "fleet_bay_area.parquet"
RUN_RATES_BG = PROCESSED / "running_rates_bg.parquet"
RUN_RATES_COUNTY = PROCESSED / "running_rates_county.parquet"
CS_RATES = PROCESSED / "cold_start_rates.parquet"

# results
RESULTS = ROOT / "results"
ROUTES = RESULTS / "routes"                 # routes/<route_set>/summary_*.parquet and bg_*.parquet
BURDEN = RESULTS / "burden"                 # burden_a.csv, burden_b.csv, flows, split
TABLES = RESULTS / "tables"
FIGURES = RESULTS / "figures"

# study area: the nine bay area counties
COUNTIES = {"06001": "Alameda", "06013": "Contra Costa", "06041": "Marin", "06055": "Napa",
            "06075": "San Francisco", "06081": "San Mateo", "06085": "Santa Clara",
            "06095": "Solano", "06097": "Sonoma"}
STATE_FIPS = "06"
OUTSIDE = "OUTSIDE_REGION"                  # label for an endpoint outside the nine counties

# scenarios: a = home and work inside, b = a plus commuters with one end outside
ROUTE_SETS = {"a": ["inside"], "b": ["inside", "outside"]}

# emissions
POLLUTANTS = ["NOX", "PM25", "VOC", "SOx", "CO2"]
PER_MILE_PROCESSES = ["RUNEX", "PMBW", "PMTW"]
SPEED_BINS = list(range(5, 95, 5))          # emfac running-exhaust speed bins, mph
SPEED_FALLBACK = 35                         # used when osrm gives no duration
SOAK_HOME_MIN = 720                         # overnight soak before the morning start
SOAK_WORK_MIN = 540                         # workday soak before the evening start
WEIGHT_COL = "S000"                         # lodes job count = commuters on the od row

# routing
OSRM_HOST = os.environ.get("OSRM_HOST", "http://localhost:5000")
WORKERS = int(os.environ.get("EVEQUITY_WORKERS", 8))
CHUNK = 5000                                # routes per checkpoint file
CRS_LONLAT, CRS_METRIC = "EPSG:4326", "EPSG:3310"

# analysis
DI_HIGH = 80                                # ejscreen demographic index percentile, statewide
CES_TOP = 75                                # calenviroscreen percentile for a disadvantaged tract
LOCALES = ["Rural + Town", "City + Suburban"]
MIN_RECEPTOR_KG = 0.01                      # below this the outside-share map shows no value
NET_ZERO_KG = 0.001
STATS_MIN_POP = 200                         # stats and per-resident group tables skip smaller block groups
JOBS_HI, JOBS_LO = 0.60, 0.40               # job-end share of od rows: jobs center / residential
HEALTH_TOP = 75                             # ces health percentile counted as top quartile
