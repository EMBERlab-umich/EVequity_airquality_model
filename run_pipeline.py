"""
runs the evequity pipeline from raw data to figures, one step or all of them.

steps, in order: acs (download census tables), od (lodes commute pairs), rates (emfac running
and cold-start rates), route (osrm round trips, needs a running osrm server and is the slow
step, run it once per route set), burden (weighted nox per block group for scenarios a and b),
analysis (regional tables, socio-demographic group tables and the statistical tests) and figures
(maps, group charts, statistics charts and sankey diagrams). every step reads only what the
earlier steps wrote, so any step can be rerun on its own.

    python run_pipeline.py acs od rates
    python run_pipeline.py route --route-set inside
    python run_pipeline.py route --route-set outside
    python run_pipeline.py burden analysis figures
"""
import argparse
import logging

from src import (analysis_regional, analysis_sociodemo, analysis_stats, burden, data_demographics, data_od,
                 emission_rates, figures_groups, figures_maps, figures_sankey, figures_stats, routing)

STEPS = ["acs", "od", "rates", "route", "burden", "analysis", "figures"]


# command-line options
def parse():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("steps", nargs="+", choices=STEPS + ["all"])
    ap.add_argument("--route-set", choices=["inside", "outside"], help="which od rows to route")
    ap.add_argument("--sample", type=int, help="route only the first n rows, for a smoke test")
    ap.add_argument("--workers", type=int)
    ap.add_argument("--force", action="store_true", help="rebuild cached tables")
    return ap.parse_args()


# run the chosen steps in pipeline order
def main():
    a = parse()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    todo = [s for s in STEPS if s in a.steps or ("all" in a.steps and s != "route")]
    for step in todo:
        logging.info(f"== {step} ==")
        if step == "acs":
            data_demographics.download_acs()
        elif step == "od":
            data_od.build_od_pairs(force=a.force)
        elif step == "rates":
            emission_rates.build_running_rates(force=a.force)
            emission_rates.build_cold_start_rates(force=a.force)
        elif step == "route":
            sets = [a.route_set] if a.route_set else ["inside", "outside"]
            for s in sets:
                routing.run_routing(s, sample=a.sample, workers=a.workers)
        elif step == "burden":
            burden.build_burdens()
        elif step == "analysis":
            analysis_regional.run_regional()
            analysis_sociodemo.run_sociodemo()
            analysis_stats.run_stats()
        elif step == "figures":
            figures_maps.run_figures()
            figures_groups.run_figures_groups()
            figures_stats.run_figures_stats()
            figures_sankey.run_sankey()


if __name__ == "__main__":
    main()
