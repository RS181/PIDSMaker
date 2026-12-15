#!/bin/bash
#SBATCH --job-name=pids-edge-pert
#SBATCH --gres=gpu:1
#SBATCH --output=slurm-logs/%x-%j.out

# Run from the PIDSMaker folder (after running setup_once.sh once)
cd "$SLURM_SUBMIT_DIR"
source .env                                   # POSTGRES_DIR, ARTIFACTS_DIR
source ~/pids-env/bin/activate                # the environment unpacked by setup_once.sh
export PYTHONPATH="$SLURM_SUBMIT_DIR"           # so Python finds the pidsmaker package
PG_PORT=5432
PGDATA_DIR="$POSTGRES_DIR/pgdata"

# 1) Start postgres (stopping a leftover one from a cancelled job first)
pg_ctl -D "$PGDATA_DIR" status >/dev/null && pg_ctl -D "$PGDATA_DIR" stop -m fast
pg_ctl -D "$PGDATA_DIR" -l "slurm-logs/postgres-$SLURM_JOB_ID.log" -w \
       -o "-p $PG_PORT -c listen_addresses=localhost -k /tmp" start
trap 'pg_ctl -D "$PGDATA_DIR" stop -m fast' EXIT    # stop it when the job ends

# 2) Run the perturbations (on the GPU SLURM gave this job).
#    Without Docker there is no "postgres" host or /home/artifacts, so tell
#    pidsmaker where they are; edge_perturbations.py adds these to every command.
# PyTorch >= 2.6 refuses to torch.load files that contain Python objects (e.g. the
# networkx graphs PIDSMaker saves). These files are made by PIDSMaker itself, so
# restore the old behaviour (only where PIDSMaker does not set weights_only itself).
export TORCH_FORCE_NO_WEIGHTS_ONLY_LOAD=1

mkdir -p "$ARTIFACTS_DIR"
export PIDS_EXTRA_ARGS="--database_host=localhost --database_port=$PG_PORT --artifact_dir=$ARTIFACTS_DIR/"
python -u perturbation_tests/edge_perturbations.py   # -u: print progress to the .out file right away