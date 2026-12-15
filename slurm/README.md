# PIDSMaker SLURM setup

This folder holds the scripts to run PIDSMaker (4.x) on a SLURM machine **without Docker, Apptainer or root access**: everything is installed in your home folder. It includes:

- a Python environment with PIDSMaker's packages, plus PostgreSQL;
- the PostgreSQL database, loaded from the dataset `.dump` files;
- a SLURM job that starts the database and runs `perturbation_tests/edge_perturbations.py`.

The commands below assume this folder is `slurm/` inside the PIDSMaker repository. Run them **from the PIDSMaker root folder**, the one that contains `pidsmaker/`, `perturbation_tests/` and `.env`.

## Files

| File | What it does | Where to run it |
|---|---|---|
| `build_env.sh` | Installs Miniforge (conda) and creates the `pids` environment: PIDSMaker's Python packages, PostgreSQL 17 and PyTorch 2.7.1 for CUDA 12.8. Then packs it into one file, `pids-env.tar.gz`. | A Linux x86_64 machine **with internet access**. |
| `setup_once.sh` | Unpacks `pids-env.tar.gz` into `~/pids-env`. Creates the PostgreSQL database in `POSTGRES_DIR` and loads the `.dump` files from `INPUT_DIR`. Needs no internet. Safe to stop with Ctrl+C and run again. | The SLURM machine, once (again only to load more datasets). |
| `run_edge_perturbations.sbatch` | The SLURM job. Starts PostgreSQL, runs `perturbation_tests/edge_perturbations.py` on the GPU SLURM assigns, and stops PostgreSQL when the job ends. | Submitted with `sbatch` on the SLURM machine. |

## Requirements

- **On the SLURM machine:**
  - **SLURM** with a GPU partition.
  - An NVIDIA driver supporting **CUDA 12.8 or newer**. Check the "CUDA Version" in the top-right corner of `nvidia-smi`.
- **For the build:** a Linux x86_64 machine with internet access, to run `build_env.sh`. This can be the SLURM machine itself if it has internet.
- **The dataset dumps,** e.g. `cadets_e3.dump` and `optc_h051.dump`, copied onto the SLURM machine.
- **Disk space in your home folder:**
  - about 10 GB for the environment;
  - the loaded database, which is much larger than the dumps. CADETS_E3, for example, is 1.4 GB as a dump and about 10 GB once loaded;
  - the artifacts PIDSMaker generates.

## Setup, step by step

### 1. Build the environment (machine with internet)

Copy `build_env.sh` to a machine with internet access and run:

```bash
bash build_env.sh
```

- **What it does:** installs conda in `~/miniforge3` and creates the `pids` environment, which takes a while. It finishes with the file `pids-env.tar.gz`, of a few GB.
- **PyTorch version:** the environment uses **PyTorch 2.7.1 + CUDA 12.8**, not the Dockerfile's 2.1.2. Newer GPUs, such as the RTX PRO 6000 Blackwell, need it. 

Copy the packed environment to the PIDSMaker root folder on the SLURM machine:

```bash
scp pids-env.tar.gz <user>@<slurm-machine>:<path>/PIDSMaker/
```

### 2. Get the code and data onto the SLURM machine

1. **Clone your copy of the repository,** the one containing `perturbation_tests/`, and go into it:
   ```bash
   git clone <your-repo-url> PIDSMaker
   cd PIDSMaker
   mkdir -p slurm-logs           # SLURM writes the job output here; it must exist
   ```
2. **Copy the `.dump` files** into a folder on the SLURM machine, e.g. `~/pidsmaker/data/`.

### 3. Configure `.env`

The scripts read three paths from `.env` in the PIDSMaker root. Other variables, used only by Docker, are ignored.

```bash
INPUT_DIR=/users/home/<user>/pidsmaker/data               # folder with the .dump files
POSTGRES_DIR=/users/home/<user>/pidsmaker/postgres_data   # where the database is stored
ARTIFACTS_DIR=/users/home/<user>/pidsmaker/artifacts      # graphs, models, results
```

Use folders in your home or project space. **Do not use `/dev/shm`:** it is RAM and is emptied on reboot.

### 4. Make sure `edge_perturbations.py` passes the database and artifact settings

PIDSMaker's defaults (`--database_host=postgres`, `--artifact_dir=/home/artifacts`) only exist inside Docker. The SLURM job puts the correct values in the variable `PIDS_EXTRA_ARGS`, and `edge_perturbations.py` must add them to every command. Under Docker the variable is empty, so this changes nothing there.

The script needs these three pieces:

```python
# below STATUS_FILE = ...
EXTRA_ARGS = os.environ.get("PIDS_EXTRA_ARGS", "")

# in construct_command(), the baseline:
        return f"python pidsmaker/main.py {MODEL} {DATASET} {viz_arg} {EXTRA_ARGS}"

# in construct_command(), the last line:
    return f"{base} {arguments} {viz_arg} {EXTRA_ARGS}"
```

Check:

```bash
grep -n 'EXTRA_ARGS}' perturbation_tests/edge_perturbations.py   # must list the two return lines
```

### 5. Run the setup (SLURM machine)

Check that port 5432 is free. The command should print nothing:

```bash
ss -ltn | grep 5432
```

Then, from the PIDSMaker root:

```bash
bash slurm/setup_once.sh                          # loads every .dump in INPUT_DIR
DATASETS="cadets_e3 optc_h051" bash slurm/setup_once.sh   # or only these (file names without .dump)
```

- **Environment check:** it prints `PyTorch 2.7.1+cu128` once the environment is unpacked.
- **How long it takes:** loading a dataset takes from minutes to hours, depending on its size.
- **Stopping and resuming:** you can stop it with Ctrl+C and run it again. Finished datasets are skipped, and a partially loaded one is reloaded from scratch.
- **When it's done:** it lists the databases and prints `Setup done`.

Database names follow PIDSMaker's configuration: `cadets_e3.dump` becomes `cadets_e3`, but `optc_h051.dump` becomes `optc_051` (OpTC drops the "h").

### 6. Test the GPU

```bash
srun --gres=gpu:1 bash -c 'source ~/pids-env/bin/activate; python -c "import torch; print(torch.__version__, torch.cuda.get_device_name(0), torch.ones(2).cuda() + 1)"'
```

Expected: `2.7.1+cu128 <GPU name> tensor([2., 2.], device='cuda:0')`.

## Running the experiments

### 1. Choose what to run

Edit `perturbation_tests/edge_perturbations.py`:

- **`MODEL` and `DATASET`:** the dataset must be loaded, e.g. `"kairos"` and `"CADETS_E3"`.
- **Which scenarios run:** `TARGETS`, `EDGE_RULES`, `FRACTIONS`, `SELECTIONS` and `SEEDS`.
- **`MAX_PARALLEL`:** how many scenarios run at the same time, all on the same GPU.

### 2. Adjust the SLURM resources

Open `slurm/run_edge_perturbations.sbatch`. It only requests one GPU, and SLURM often gives a job a single CPU core unless asked for more. With `MAX_PARALLEL` above 1, add more CPUs and memory below the `#SBATCH --gres=gpu:1` line, for example:

```bash
#SBATCH --cpus-per-task=16
#SBATCH --mem=128G
#SBATCH --time=2-00:00:00        # if your cluster has time limits
```

`sinfo -o "%n %c %m"` shows each machine's CPUs and memory (MB).

### 3. Submit

```bash
sbatch slurm/run_edge_perturbations.sbatch
```

What the job does:
1. The baseline (no perturbation) runs first, alone.
2. Then all perturbation scenarios run, `MAX_PARALLEL` at a time.

Run **one job at a time**: all jobs use the same database folder and port 5432.

## Monitoring

| What | Command |
|---|---|
| Job state (`PD` = waiting, `R` = running) | `squeue -u $USER` |
| Job state after it ended | `sacct -j <jobid>` |
| Progress, one line per scenario (START / DONE / FAIL) | `cat perturbation_tests/logs/<model>-<dataset>/status.txt` |
| Number of finished scenarios | `grep -c DONE perturbation_tests/logs/<model>-<dataset>/status.txt` |
| Full output of one scenario | `tail -f perturbation_tests/logs/<model>-<dataset>/<scenario>.log` |
| Most recent scenario log | `tail -f "$(ls -t perturbation_tests/logs/<model>-<dataset>/*.log \| head -1)"` |
| Script summary (totals, START/DONE) | `tail -f slurm-logs/pids-edge-pert-<jobid>.out` |
| PostgreSQL log of a job | `cat slurm-logs/postgres-<jobid>.log` |

`<model>-<dataset>` follows the script's settings, e.g. `kairos-CADETS_E3`. The second line of each scenario log is the exact command that was run. It should end with `--database_host=localhost --database_port=5432 --artifact_dir=...`.

## Stopping and resuming

- **To stop:** run `scancel <jobid>`. PostgreSQL is stopped with the job.
- **To resume:** submit again with `sbatch slurm/run_edge_perturbations.sbatch`. Scenarios with a DONE line in `status.txt` are skipped. Failed or interrupted ones run again.
- **To rerun a finished scenario:** remove its DONE line from `status.txt`.
- **Code changes:** they apply to the next job you submit. SLURM keeps a copy of the `.sbatch` from submission time, so a running job keeps the old version.

## Loading more datasets later

Copy the new `.dump` files into `INPUT_DIR`, make sure no job is running, then:

```bash
DATASETS="optc_h201" bash slurm/setup_once.sh
```

## Starting over

- **To reset the database,** e.g. after a broken load:
  ```bash
  source .env && source ~/pids-env/bin/activate
  pg_ctl -D "$POSTGRES_DIR/pgdata" stop -m fast     # stop a leftover PostgreSQL, if any
  pgrep -u $USER -a postgres                        # must print nothing
  echo "$POSTGRES_DIR"                              # check the path before deleting!
  rm -rf "$POSTGRES_DIR"
  bash slurm/setup_once.sh
  ```
- **To replace the environment,** e.g. after rebuilding `pids-env.tar.gz`:
  ```bash
  rm -rf ~/pids-env
  bash slurm/setup_once.sh        # unpacks again; loaded datasets are skipped
  ```

## Troubleshooting

| Error | Cause | Fix |
|---|---|---|
| `Temporary failure in name resolution` when running `build_env.sh` | The machine has no internet. | Run `build_env.sh` on a machine with internet and copy `pids-env.tar.gz` over. |
| `conda: error: ... invalid choice: 'pack'` | Your conda has no `conda pack` subcommand. | Run `conda-pack -n pids -o pids-env.tar.gz --ignore-missing-files` (with a hyphen) inside the activated env. |
| `~/pids-env/bin/activate: No such file or directory` | The environment was never unpacked, or unpacking failed. | Check that `pids-env.tar.gz` is in the PIDSMaker root and is the full size, then run `bash slurm/setup_once.sh`. |
| `lock file "postmaster.pid" already exists` | A PostgreSQL from an interrupted run is still running. | `pg_ctl -D "$POSTGRES_DIR/pgdata" stop -m fast`, or `kill <PID>` with the PID from the message. |
| `CUDA error: no kernel image is available for execution on the device` / `sm_120 is not compatible` | PyTorch is too old for the GPU. | Rebuild the environment with `build_env.sh` (PyTorch 2.7.1+cu128) and replace `~/pids-env`. |
| `Weights only load failed ... networkx ... MultiDiGraph` | PyTorch 2.6+ blocks loading PIDSMaker's saved graphs by default. | The `.sbatch` sets `TORCH_FORCE_NO_WEIGHTS_ONLY_LOAD=1`. If the error persists, the job was submitted with an older `.sbatch`: cancel and resubmit. |
| `PermissionError: ... '/home/artifacts'` | The command lacks `--artifact_dir`; the second line of the scenario log shows it. | Add `{EXTRA_ARGS}` to that command in `edge_perturbations.py` (step 4 of the setup). |
| `database "xxx" does not exist` | The dataset was not loaded, or it has another name. | Load it with `DATASETS=... bash slurm/setup_once.sh`. For OpTC loaded with an older `setup_once.sh`, rename it: `psql -h localhost -U postgres -c 'ALTER DATABASE optc_h051 RENAME TO optc_051;'` (PostgreSQL must be running and no job connected). |
| `slurm-logs/pids-edge-pert-<jobid>.out` stays empty | `slurm-logs/` did not exist at submission, or the job uses an older `.sbatch` without `python -u`. | `mkdir -p slurm-logs` and resubmit. Meanwhile, `status.txt` and the scenario logs are always written live. |
| Scenarios run very slowly with `MAX_PARALLEL` > 1 | The job got a single CPU core. | Add `#SBATCH --cpus-per-task` and `--mem` (see "Adjust the SLURM resources"). |