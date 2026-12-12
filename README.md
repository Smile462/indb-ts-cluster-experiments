# In-database time series clustering experiments

This repository runs Sections 8.2–8.7 of *In-Database Time Series Clustering with Hierarchical Metadata*. Choose the small trial to measure one query condition and draw its plot, or the full procedure to run all six sections. Both guides start from a fresh checkout and use separate directories, so you can follow either one first. [Small trial](#small-trial) · [Full experiment](#full-experiment)

## Small trial

This example runs Chunk-K in RocksDB on 400 Air sequences (Section 8.4). It uses one warmup and five measured calls. Run the following block in Bash on Ubuntu 24.04 LTS, x86-64, as an ordinary user with `sudo` access for package installation.

```bash
set -eo pipefail
sudo apt-get update
sudo apt-get install -y git ca-certificates build-essential cmake pkg-config python3-venv
git clone https://github.com/Smile462/indb-ts-cluster-experiments.git "$HOME/indb-clustering-trial"
cd "$HOME/indb-clustering-trial"
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
export PYTHON="$VIRTUAL_ENV/bin/python"

bash scripts/build-linux.sh rocksdb
python scripts/prepare.py performance air
mkdir -p runs
python scripts/benchmark.py run 8.4 --dataset air --engine rocksdb --condition n=400 --method Chunk-K | tee runs/trial.log
batch_dir=$(sed -n 's/^Run directory: //p' runs/trial.log)
python scripts/plot_raw.py "$batch_dir" plots/air-rocksdb
```

The runner prints the batch directory containing the measurements. The plot in `plots/air-rocksdb/` shows the successful formal repeats. For another small run, `python scripts/benchmark.py plan 8.4 --dataset air --engine rocksdb` lists the available conditions. Choose one of its `n=…` values for `--condition`. For Sections 8.2–8.5, use `--dataset`, `--engine`, `--experiment` and `--method` to narrow the selection. Add `--limit 1` to select the first matching condition.

## Full experiment

Follow steps 1–5 in order in the same Bash session on native x86-64 Ubuntu 24.04 LTS with the standard Ubuntu and Universe repositories enabled. Use a local filesystem. IoTDB uses a 12 GiB heap and allows 2 GiB of direct memory, so allow additional RAM for the OS and clients and disk space for datasets and database snapshots. Run the benchmarks as an ordinary user.

### 1. Install the build tools and create the main Python environment

```bash
set -eo pipefail
sudo apt-get update
sudo apt-get install -y git ca-certificates build-essential cmake make pkg-config \
    bison flex perl openjdk-11-jdk-headless maven python3-venv octave octave-statistics
git clone https://github.com/Smile462/indb-ts-cluster-experiments.git "$HOME/indb-clustering-full"
cd "$HOME/indb-clustering-full"
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
export PYTHON="$VIRTUAL_ENV/bin/python"
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
export PATH="$JAVA_HOME/bin:$PATH"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1
```

### 2. Set up the Section 8.5 baselines

MuSL uses GNU Octave and its statistics package, installed in step 1. Time2Feat uses a separate Python 3.9 environment. These commands use `uv` to obtain that interpreter and install the baseline's pinned packages. [Python installation with uv](https://docs.astral.sh/uv/concepts/python-versions/)

```bash
python -m pip install uv
uv python install 3.9
mkdir -p build
uv venv --python 3.9 build/time2feat
export TIME2FEAT_PYTHON="$PWD/build/time2feat/bin/python"
uv pip install --python "$TIME2FEAT_PYTHON" -r requirements-time2feat.txt
export OCTAVE="$(command -v octave-cli)"
```

### 3. Build the three database engines

Each command checks out the experimental revision into `build/sources/` and installs the runtime in `programs/`. The IoTDB build also fetches the comparison-method sources and compiles the query client, layout inspector and timing agent. Keep the checkout at the same path after building.

```bash
bash scripts/build-linux.sh iotdb
bash scripts/build-linux.sh rocksdb
bash scripts/build-linux.sh postgresql
```

### 4. Prepare all inputs

Prepare the four performance datasets and all 20 labeled quality datasets before packaging Sections 8.6 and 8.7. Section 8.6 includes the datasets present at packaging time. The packager writes each section directory once. To check an existing package later, add `--verify` to the packaging command.

```bash
python scripts/prepare.py performance air ecg gw ty
python scripts/prepare.py quality all
python scripts/sections86_87/prepare_data.py --sections 8.6 8.7
```

### 5. Run Sections 8.2–8.7 in order

Copy the whole block to run every condition and method. The first three commands explicitly select **Air, ECG, GW and TY**. Section 8.4 runs both backends in its workload matrix. Section 8.5 runs all 11 methods on all 20 quality datasets.

```bash
# 8.2. Vary sequence count and length in IoTDB. Each length query covers 400 sequences.
python scripts/benchmark.py run 8.2 --dataset air --dataset ecg --dataset gw --dataset ty

# 8.3. Vary complementary-page ratio, overlapping-page ratio and overlap length in IoTDB.
python scripts/benchmark.py run 8.3 --dataset air --dataset ecg --dataset gw --dataset ty

# 8.4. Vary sequence count in RocksDB and PostgreSQL. Section 8.2 supplies the IoTDB comparison.
python scripts/benchmark.py run 8.4 --dataset air --dataset ecg --dataset gw --dataset ty

# 8.5. Measure Rand index and execution time on all 20 labeled UCR datasets.
python scripts/benchmark.py run 8.5

# 8.6. Measure allocated disk blocks for S0, SP and SH, and query RSS for all six database methods.
python scripts/sections86_87/run_experiments.py run --sections 8.6

# 8.7. Measure Rand index and query time for four methods across ten thresholds and three windows per dataset.
python scripts/sections86_87/run_experiments.py run --sections 8.7
```

### Plot the completed runs

Sections 8.2–8.5 each print a `runs/batch-…` directory. Sections 8.6 and 8.7 each create a formal round under `runs/sections86_87/formal/`. From the full checkout, the following commands plot each batch or round separately.

```bash
for batch_dir in runs/batch-*; do
    python scripts/plot_raw.py "$batch_dir" "plots/$(basename "$batch_dir")"
done
for round_dir in runs/sections86_87/formal/run_*; do
    python scripts/plot_raw.py "$round_dir" "plots/sections86_87/$(basename "$round_dir")"
done
```

## Inputs and protocol

| Workload | Input used by the runner |
| --- | --- |
| Air and ECG performance | The pinned pandas parser converts the conference streams to timestamp–value pairs in their original order. Preparation verifies the benchmark CSV hashes and splits length inputs into files of up to 10,240 observations. |
| GW and TY quantity sweeps | Preparation verifies the public conference Git LFS objects and extracts the first 9,600,000 points of each, preserving numeric tokens. This gives 50,000 GW and 100,000 TY sequences. The Section 8.6 quantity sweep uses the first 960,000 points of each. |
| GW and TY length and layout sweeps | Sections 8.2 and 8.6 use the first 1,095,360 GW points and 1,002,240 TY points from the same anonymous streams. Section 8.3 uses the first 960,000 points of each to build layouts on demand. The paper's lengths, query windows and layout parameters are applied to the publicly available values. |
| Quality and thresholds | Section 8.5 uses the 20 UCR reference series and their labels in TRAIN-then-TEST order. Preparation verifies the import streams, fixed-width sample matrices and labels against the benchmark hashes and preserves the input values. Section 8.7 uses ChlorineConcentration (Air), ECG5000, FreezerRegularTrain and Haptics. |

The sources are the conference experimental repository for the anonymous datasets and the fixed UCR reference artifact for the quality inputs, labels and comparison methods. For offline GW and TY preparation, `scripts/industrial.py` accepts `--offline` with the directory containing the two conference CSVs. For offline UCR data and baseline sources, `scripts/prepare.py` and `scripts/setup_baselines.py` accept `--reference` with the reference checkout. [Conference data](https://github.com/indb-ts-cluster/indb-ts-cluster/tree/e442890cf376e6188b33b614060c22d0faf9d693) · [UCR and comparison methods](https://github.com/KennyL0423/MShapeRelated/tree/9bb34ed93f46ebb2fcb5b6dd032eb3dfdec2317c)

Each condition starts with one warmup. Sections 8.2–8.4 and 8.6–8.7 use five formal repeats with a 1,000-second query limit. Section 8.5 uses three with a 3,600-second limit. The database runners record engine time, client time and Rand index evaluation separately. The primary time for an external learner includes the database read and clustering computation. The plotter reads each run's `repeat_*/accepted.json` files, draws one marker per successful formal observation and reports timeout and skipped counts separately. [Run settings](scripts/config.json) · [Section 8.2–8.5 workload matrix](protocol/workloads.csv)

Database revisions are pinned in the build manifest. [IoTDB 0.13.3](https://github.com/Smile462/iotdb-kshape-mshape-clustering/tree/1daa3fbef3167437a8773c145f18aa85eeaf6c46) · [RocksDB](https://github.com/Smile462/indb-ts-cluster-rocksdb/tree/d737c2f970d5ceedf026dfb6dc581821a2f51d98) · [PostgreSQL 18.6](https://github.com/Smile462/indb-ts-cluster-postgresql/tree/6162bc2ed413812683fc9ea1180fd74fd9c1671a) · [Engine pins](protocol/engines.json) · [Dependencies and source provenance](DEPENDENCIES.md)

The pinned IoTDB revision retains the dense-page Medoid-Shape fix in `33d6bbd6`, which includes complete candidate windows ending at the last observation of a dense page.

Section 8.7 records both `engine_query_seconds` and `metadata_processing_seconds` for successful queries. Metadata processing covers selection (including boundary repair), nearest-center matching and aggregation. These stages are recorded separately in seconds and exclude final shape extraction, candidate sampling and medoid search. The executor's original millisecond Total time cost is also recorded as `total_time_cost_seconds`. The timing agent and the engine-time definition are unchanged.
