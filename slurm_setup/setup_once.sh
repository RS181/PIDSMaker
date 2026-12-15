#!/bin/bash
# Run on khimera, from the PIDSMaker folder, after copying pids-env.tar.gz here:
#     bash setup_once.sh
# Needs no internet:
#   1. unpacks the "pids" environment (built with build_env.sh) into ~/pids-env
#   2. creates the database and loads the .dump files from INPUT_DIR (from .env)
# Safe to stop (Ctrl+C) and run again: postgres is stopped on exit, finished
# datasets are skipped, and a dataset that was only partly loaded is reloaded.
set -e
source .env              # INPUT_DIR, POSTGRES_DIR
PG_PORT=5432
PGDATA_DIR="$POSTGRES_DIR/pgdata"

# Which dumps to load (file names without .dump). Empty = every .dump in INPUT_DIR.
# Loading only what you use saves a lot of time and disk, e.g. DATASETS="cadets_e3"
DATASETS="${DATASETS:-}"

# 1) Unpack the environment
if [ ! -f ~/pids-env/bin/activate ]; then
    [ -f pids-env.tar.gz ] || { echo "pids-env.tar.gz not found in $(pwd)"; exit 1; }
    rm -rf ~/pids-env                      # remove any half-unpacked copy
    mkdir -p ~/pids-env
    echo "Unpacking pids-env.tar.gz into ~/pids-env (takes a few minutes)..."
    tar -xzf pids-env.tar.gz -C ~/pids-env
    source ~/pids-env/bin/activate
    conda-unpack            # fixes the paths inside the environment for this machine
else
    source ~/pids-env/bin/activate
fi
python -c "import torch; print('PyTorch', torch.__version__)"

# 2) Database
if [ ! -f "$PGDATA_DIR/PG_VERSION" ]; then
    mkdir -p "$POSTGRES_DIR"
    echo postgres > /tmp/pgpass-$USER
    initdb -D "$PGDATA_DIR" -U postgres --pwfile=/tmp/pgpass-$USER \
           --auth-local=peer --auth-host=scram-sha-256
    rm /tmp/pgpass-$USER
fi

# Stop a postgres left running by an earlier, interrupted run
pg_ctl -D "$PGDATA_DIR" status >/dev/null && pg_ctl -D "$PGDATA_DIR" stop -m fast
pg_ctl -D "$PGDATA_DIR" -l postgres-setup.log -w \
       -o "-p $PG_PORT -c listen_addresses=localhost -k /tmp -c max_wal_size=8GB" start
trap 'pg_ctl -D "$PGDATA_DIR" stop -m fast' EXIT     # also runs on Ctrl+C

export PGPASSWORD=postgres
PSQL="psql -h localhost -p $PG_PORT -U postgres"
for dump in "$INPUT_DIR"/*.dump; do
    name=$(basename "$dump" .dump)                   # e.g. optc_h051
    # PIDSMaker's database names: same as the file, except OpTC drops the "h"
    # (dataset optc_h051 -> database optc_051, see pidsmaker/config/config.py)
    db=${name/#optc_h/optc_}
    if [ -n "$DATASETS" ] && ! [[ " $DATASETS " == *" $name "* ]]; then
        continue                                     # not in DATASETS
    fi
    if [ -f "$POSTGRES_DIR/loaded_$name" ]; then
        echo "$db: already loaded, skipping"
        continue
    fi
    # Not marked as loaded: start from an empty database (removes a partial load)
    echo "Loading $dump into database $db"
    $PSQL -q -c "DROP DATABASE IF EXISTS \"$db\";"
    $PSQL -q -c "CREATE DATABASE \"$db\";"
    pg_restore -h localhost -p $PG_PORT -U postgres -j 8 --no-owner --no-privileges -d "$db" "$dump" \
        || echo "  pg_restore reported errors for $db (often harmless)"
    touch "$POSTGRES_DIR/loaded_$name"                 # only reached if not interrupted
done
$PSQL -c '\l'

echo "Setup done. Submit with: sbatch run_edge_perturbations.sbatch"