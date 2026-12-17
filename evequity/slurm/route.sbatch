#!/bin/bash
# routes one route set on a cluster node with a local osrm server.
# usage: sbatch --export=ROUTE_SET=inside slurm/route.sbatch   (then again with outside)
# resubmitting the same command resumes from the last finished chunk.

#SBATCH --job-name=evequity_route
#SBATCH --nodes=1
#SBATCH --ntasks-per-node=1
#SBATCH --cpus-per-task=22
#SBATCH --mem-per-cpu=8gb
#SBATCH --time=100:00:00
#SBATCH --output=route_%x_%j.log

ROUTE_SET=${ROUTE_SET:-inside}
OSRM_DIR=${OSRM_DIR:-$HOME/osrm}            # holds osrm-backend.sif and the norcal .osrm files

cd "$SLURM_SUBMIT_DIR" || exit 1
module load singularity

# start osrm and stop it whatever happens
singularity exec -B "$OSRM_DIR":/data "$OSRM_DIR"/osrm-backend.sif \
    osrm-routed --algorithm mld --port 5000 /data/norcal-latest.osrm &
OSRM_PID=$!
trap 'kill $OSRM_PID 2>/dev/null' EXIT

# wait up to two minutes for the server
for i in $(seq 1 24); do
    curl -s "http://localhost:5000/route/v1/driving/-122.4,37.7;-122.3,37.8" | grep -q '"Ok"' && break
    sleep 5
done

python run_pipeline.py route --route-set "$ROUTE_SET" --workers "$SLURM_CPUS_PER_TASK"
