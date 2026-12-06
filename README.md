# In-database time series clustering experiments

This repository runs the benchmarks from Sections 8.2–8.7 of *In-Database Time Series Clustering with Hierarchical Metadata*. Each run imports the selected input, executes the clustering methods and records its own measurements. The workloads include both K-Shape and Medoid-Shape at page and chunk granularity.

## Build an engine

Use a native x86-64 Linux checkout on a local filesystem. Run as an ordinary user. Use Python 3.11 or newer. The build scripts fetch the following revisions into `build/sources/` and install the runtime under `programs/`.

| Engine | Experiment source revision |
| --- | --- |
| IoTDB 0.13.3 | [4239b90](https://github.com/Smile462/iotdb-kshape-mshape-clustering/tree/4239b909ca82a7b800d55cbe11f85a60dc875efc) |
| RocksDB | [d737c2f](https://github.com/Smile462/indb-ts-cluster-rocksdb/tree/d737c2f970d5ceedf026dfb6dc581821a2f51d98) |
| PostgreSQL 18.6 | [6162bc2](https://github.com/Smile462/indb-ts-cluster-postgresql/tree/6162bc2ed413812683fc9ea1180fd74fd9c1671a) |

Install Git, a C/C++20 toolchain, CMake, Make and pkg-config. PostgreSQL also needs Flex, Bison and Perl. IoTDB needs a full JDK 11 and Maven. Set `JAVA_HOME` to the JDK directory. The benchmark uses a 12 GiB IoTDB heap and allows 2 GiB of direct memory. Allow additional space for import snapshots and the original input files. Keep the checkout at the same path after building.

```sh
git clone https://github.com/Smile462/indb-ts-cluster-experiments.git
cd indb-ts-cluster-experiments
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
export PYTHON="$(command -v python)"
bash scripts/build-linux.sh rocksdb
```

Use `bash scripts/build-linux.sh iotdb` for Sections 8.2, 8.3 and 8.5–8.7. Build `postgresql` for the other Section 8.4 backend. The shell script builds only the selected engine. IoTDB setup also compiles the query client, the physical-layout inspector and the timing agent. The two raw clustering UDFs use the benchmark classes in `vendor/`. Their dependencies and provenance are described in [DEPENDENCIES.md](DEPENDENCIES.md).

## First run

This example downloads the published Air data, builds the inputs, imports them into RocksDB, and measures Chunk-K on 400 sequences. The program prints a unique run directory. Replace `<batch>` with its name in the plotting command.

```sh
python scripts/prepare.py performance air
python scripts/benchmark.py run 8.4 --dataset air --engine rocksdb --condition n=400 --method Chunk-K
python scripts/plot_raw.py runs/<batch> plots/air-rocksdb
```

## Prepare data

| Workload | Input and preparation |
| --- | --- |
| Air and ECG performance | The conference numeric streams are read with the pinned pandas parser and written as timestamp–value pairs. The script verifies the exact benchmark CSV hashes, preserves the existing order, and splits length inputs into at most 10,240 observations per file. |
| Quality and thresholds | The 20 UCR series use the conference reference numeric tokens and labels in TRAIN-then-TEST order. Samples are consecutive fixed-width rows. Import streams, sample matrices and label files are individually verified against the benchmark hashes. No additional scaling or shuffling is applied during preparation. |
| GW and TY quantity sweeps | The original conference repository publishes anonymized inputs through Git LFS. The script verifies the public LFS objects and extracts the first 9,600,000 points of each, preserving the numeric tokens. This gives 50,000 GW and 100,000 TY sequences. The 8.6 quantity sweep uses their first 960,000 points. |
| GW and TY length and layout sweeps | These runs require a separate author-processed stream provided by the reader. Place headerless ASCII `timestamp,value` CSVs at `data/private/gw/length.csv` and `data/private/ty/length.csv` with contiguous zero-based timestamps. GW uses 1,095,360 rows, TY 1,002,240. The first 960,000 observations of each supply the Section 8.3 layouts. The scripts verify the original input digests. |

The conference paper's experimental repository provides the anonymized data. The fixed reference artifact supplies the UCR numerical inputs, labels and comparison-method sources used in these experiments. [Conference experimental repository](https://github.com/indb-ts-cluster/indb-ts-cluster/tree/e442890cf376e6188b33b614060c22d0faf9d693) · [UCR numerical and baseline reference](https://github.com/KennyL0423/MShapeRelated/tree/9bb34ed93f46ebb2fcb5b6dd032eb3dfdec2317c)

```sh
python scripts/prepare.py quality all
python scripts/prepare.py performance all
python scripts/industrial.py gw ty
# Run the next line when the two author-processed input streams are available.
python scripts/prepare.py performance gw ty
```

Here `performance all` prepares Air and ECG. A named dataset works for smaller runs, for example `quality Plane`. For offline preparation, use `--reference <reference-checkout>` with `prepare.py` or `setup_baselines.py`, or `--offline <directory-with-anonymous-CSVs>` with `industrial.py`. Downloads, processed inputs and run outputs live in ignored directories.

Prepare 8.6 and 8.7 after choosing the datasets for the run. Section 8.6 includes each prepared quantity input and its length sweep when available. Section 8.7 needs the four quality inputs named below. Preparation creates immutable section directories. Choose the intended input scope before generating them and use `--verify` to check an existing package.

```sh
python scripts/sections86_87/prepare_data.py --sections 8.6 8.7
python scripts/sections86_87/prepare_data.py --sections 8.6 8.7 --verify
```

## Run the experiments

| Section | Experiment | Runner |
| --- | --- | --- |
| 8.2 | IoTDB clustering time versus sequence count and sequence length. Each length query covers 400 sequences. | `benchmark.py run 8.2` |
| 8.3 | IoTDB time versus complementary-page ratio, overlapping-page ratio, and interval overlap length. Each layout preserves the unique timestamps and explicitly assigns pages to chunks. | `benchmark.py run 8.3` |
| 8.4 | Quantity sweep on RocksDB and PostgreSQL. The corresponding IoTDB quantity sweep is in 8.2. | `benchmark.py run 8.4` |
| 8.5 | Rand index and execution time on the 20 labeled UCR datasets, with six database methods and five comparison methods. | `benchmark.py run 8.5` |
| 8.6 | Allocated disk blocks under S0, SP and SH, and query memory for the six database methods. Formal disk and RSS measurements require Linux. | `run_experiments.py run --sections 8.6` |
| 8.7 | Rand index and query time across ten thresholds, four methods and three windows per dataset. Datasets are ChlorineConcentration (Air), ECG5000, FreezerRegularTrain and Haptics. | `run_experiments.py run --sections 8.7` |

Use `scripts/benchmark.py plan <section>` to list exact query windows and condition labels. The default scope for 8.2–8.4 is Air and ECG. Repeat `--dataset` to choose any other combination. Repeat `--method` to choose methods; `--engine`, `--experiment` and `--condition` further restrict the workload. These selections retain the formal protocol. For example:

```sh
python scripts/benchmark.py run 8.2 --dataset gw --dataset ty --experiment sequence_number
python scripts/benchmark.py run 8.3 --dataset air --experiment overlap_length
python scripts/benchmark.py run 8.5 --dataset Plane --method Raw-M --method Page-M --method Chunk-M
python scripts/sections86_87/run_experiments.py plan --sections 8.6 --part disk
python scripts/sections86_87/run_experiments.py check --sections 8.7
python scripts/sections86_87/run_experiments.py run --sections 8.7
```

To run all 8.5 methods, install GNU Octave with the statistics package for MuSL. Create a separate CPython 3.9 environment for Time2Feat, install `requirements-time2feat.txt` in it and set `TIME2FEAT_PYTHON` to its interpreter. Set `OCTAVE` if `octave-cli` is outside your search path. Keep numerical libraries single-threaded with `OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1`.

## Measurements and raw plots

Each condition starts with one warmup. Sections 8.2–8.4 use five formal calls with a 1,000-second limit each. Section 8.5 uses three with a 3,600-second limit. Sections 8.6–8.7 use five with a 1,000-second query limit. The database runners keep engine time, client time and RI evaluation separate. External learners include the database read and clustering computation in the primary timer. Configuration and the per-condition matrix are in [scripts/config.json](scripts/config.json) and [protocol/workloads.csv](protocol/workloads.csv).

The raw plotter reads the selected round's `repeat_*/accepted.json` records. Each marker represents one successful formal observation. It reports timeout and skipped counts separately and makes no adjustments to the values. For 8.6 and 8.7, select `runs/sections86_87/formal/run_001` (or the actual formal round directory) as its input. For 8.2–8.5 select the batch printed by the runner. Exact timings depend on the local hardware, JVM and storage.
