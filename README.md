# Distributed Retail Demand Forecasting at Scale (Apache Spark 3.5.0 + Docker)

End-to-end distributed Big Data pipeline for daily retail demand forecasting on the **Corporación Favorita Grocery Sales** dataset (`125,497,040` raw rows), built with **Apache Spark 3.5.0**, **Spark MLlib**, **Snappy Parquet**, and **Docker Compose**.

> **Transparency Standard:** Every metric in this repository and report strictly separates **`[MEASURED]`** cluster outputs (logged in `src/ml_experiments/results/`) from **`[ESTIMATED]`** analytical projections (125.5M Pandas OOM extrapolation, GCP Dataproc cost, hypothetical financial model).

---

## 1. Repository Structure

```text
big_data_final/
├── BigData_Task_Tracker.xlsx          # Team task tracker, rubric, report budget, data registry, Q&A
├── README.md                          # Reproducibility guide (this file)
├── docker/
│   └── docker-compose.yml             # 1 Spark Master + 3 Spark Workers + JupyterLab driver
├── src/
│   ├── etl/
│   │   ├── 01_eda.ipynb                # Full 125.5M-row 5V EDA on Spark
│   │   ├── 02_subset_and_join.py       # 2D stratified filter (10 stores, 2016–2017) + 6-table join
│   │   ├── subset_representativeness.py# 10-store vs. 54-store quantitative validation
│   │   ├── experiment0_bigdata_justification.py  # Pandas 1%–100% RAM/time profiling + 125.5M extrapolation
│   │   ├── experiment1_storage_benchmark.py      # CSV vs. Snappy Parquet size & query latency (3 runs)
│   │   └── results/                    # ETL / Exp 0 / Exp 1 & subset representativeness logs
│   └── ml_experiments/
│       ├── common.py                   # SparkSession config, time-split dates, umask-mode=000
│       ├── make_dev_sample.py          # Deterministic series-preserving 1% dev sample
│       ├── features.py                 # Single-shuffle Window.rangeBetween lag/rolling features
│       ├── train_models.py             # Exp 2: Baseline, Ridge LR, Random Forest, GBT (seed=42)
│       ├── run_pipeline.py             # Exp 3 & 4: End-to-end benchmark runner
│       └── results/                    # Measured CSV/JSON logs & markdown summaries
├── results/
│   └── experiment1/                    # Supplementary Exp 1 benchmark summary + Spark UI captures
├── scripts/
│   ├── run_experiments_3_and_4.sh      # Automated Exp 3 (2M/5M/10M) & Exp 4 (1/2/3 workers) runner
│   └── generate_charts.py              # Generates 4 SVG charts dynamically from measured CSVs
├── docs/
│   ├── FINAL_REPORT_EN.md              # Full academic report (with Appendices A–C, AI Usage, References)
│   ├── PRESENTATION_SLIDES_EN.md       # 15-minute presentation script & slide deck source
│   ├── THANH_PRESENTATION_GUIDE.md     # Thành speaker script, live demo & Q&A guide
│   └── images/                         # Generated SVG charts + Spark UI screenshots
└── archive_simulated/                  # Archived pre-measured simulation files (kept separate from results/)
```

---

## 2. System Requirements & Software Versions

| Component | Version / Specification |
| :--- | :--- |
| **Compute Engine** | Apache Spark `3.5.0` (`apache/spark:3.5.0-python3`) |
| **Driver / Notebook** | `jupyter/pyspark-notebook:latest` (Java 17, Hadoop 3.3, Python 3.10/3.11) |
| **Container Runtime** | Docker Engine + Docker Compose v2 |
| **Host Hardware Tested** | macOS Docker Desktop (`4` VM CPUs, `5.784 GiB` VM RAM) & Windows/WSL2 (`~7.2 GB` usable RAM) |
| **Local Chart / Doc Tools** | Python 3.10+ (stdlib only for `generate_charts.py`) |

### Executor Memory & Seed Configuration
- **`docker/docker-compose.yml`** sets container limits to `2.0 CPUs` and `3G` RAM per worker (`9G` across 3 workers).
- **Actual measured runs** override JVM executor heap to **`EXECUTOR_MEMORY=1200m`** and driver heap to **`DRIVER_MEMORY=1g`** (with `spark.sql.shuffle.partitions=16`, `spark.hadoop.fs.permissions.umask-mode=000`, and `seed=42` in `train_models.py` / `run_pipeline.py`) so 2–3 concurrent executors fit inside a ~5.8–7.2 GB host without OS OOM kills.
- **Zero Python UDFs:** Because driver and worker containers ship slightly different Python minor versions, all transformations and ML pipelines stay 100% inside the Spark JVM (`DataFrame` / `Window` / `MLlib`).

---

## 3. Dataset Setup

Download the **Corporación Favorita Grocery Sales Forecasting** dataset from Kaggle:
- **Source:** https://www.kaggle.com/competitions/favorita-grocery-sales-forecasting/data

Place the extracted raw CSV files in `data/raw/` at the repository root:
```text
data/raw/
├── train.csv                  # 125,497,040 rows (~5.00 GB)
├── stores.csv                 # 54 rows
├── items.csv                  # 4,100 rows
├── transactions.csv           # 83,488 rows
├── oil.csv                    # 1,218 rows
└── holidays_events.csv        # 350 rows
```

---

## 4. Step-by-Step Reproducibility Guide

### Step 1: Start the Spark Docker Cluster
```bash
cd docker
docker compose up -d
# Verify Spark Master UI at http://localhost:8080 (3 ALIVE workers, 6 cores)
# Verify JupyterLab at http://localhost:8888 (Spark Driver UI at http://localhost:4040 during jobs)
```

### Step 2: Run ETL (125.5M → 10.075M Stratified Subset)
```bash
docker exec -it jupyter-pyspark spark-submit /home/jovyan/src/etl/02_subset_and_join.py
# Output: data/processed/favorita_full_subset.parquet (10,075,199 rows, 17 columns)

# Optional: verify 10-store vs. 54-store representativeness across all 125.5M rows
docker exec -it jupyter-pyspark spark-submit /home/jovyan/src/etl/subset_representativeness.py
```

### Step 3: Run Experiment 1 (CSV vs. Snappy Parquet Benchmark) & Experiment 0 (Pandas vs. Spark)
```bash
docker exec -it jupyter-pyspark spark-submit /home/jovyan/src/etl/experiment1_storage_benchmark.py
docker exec -it jupyter-pyspark python /home/jovyan/src/etl/experiment0_bigdata_justification.py
```

### Step 4: Feature Engineering & Experiment 2 (Model Comparison)
```bash
# Quick dev smoke test (~97k rows)
docker exec -w /home/jovyan/src/ml_experiments jupyter-pyspark spark-submit make_dev_sample.py --fraction 0.01
docker exec -w /home/jovyan/src/ml_experiments jupyter-pyspark spark-submit features.py --dev
docker exec -w /home/jovyan/src/ml_experiments jupyter-pyspark spark-submit train_models.py --dev

# Full 10.075M subset (outputs 9,653,492 feature rows -> Experiment 2)
docker exec -w /home/jovyan/src/ml_experiments jupyter-pyspark \
  bash -c "EXECUTOR_MEMORY=1200m DRIVER_MEMORY=1g spark-submit features.py"
docker exec -w /home/jovyan/src/ml_experiments jupyter-pyspark \
  bash -c "EXECUTOR_MEMORY=1200m DRIVER_MEMORY=1g spark-submit train_models.py"
```
> **Note (Git Bash on Windows):** Run `export MSYS_NO_PATHCONV=1` before `docker exec` so `/home/jovyan/...` paths are not rewritten.

### Step 5: Run Experiments 3 & 4 (Data Scalability & Worker Scaling)
From the repository root (with Docker running):
```bash
chmod +x scripts/run_experiments_3_and_4.sh
./scripts/run_experiments_3_and_4.sh
```
This sequentially executes `exp3_2M`, `exp3_5M`, `exp3_10M` (2 workers) and `exp4_1w`, `exp4_2w`, `exp4_3w` (1, 2, 3 workers), appending timestamped rows to `src/ml_experiments/results/pipeline_runs.csv`.

### Step 6: Regenerate Charts from Measured CSVs
```bash
python3 scripts/generate_charts.py
# Outputs: docs/images/chart1_storage_io.svg .. chart4_resource_scaling.svg
```

---

## 5. How to Read the Results

| Artifact | Content | Status |
| :--- | :--- | :--- |
| `src/ml_experiments/results/experiment0_bigdata_justification.csv` | Pandas 1%–100% RAM/time + 125.5M extrapolation | `MEASURED` (1–100%) / `ESTIMATED` (125.5M) |
| `src/ml_experiments/results/experiment1_storage_benchmark.csv` | CSV vs. Parquet size & 3-run median latency | `MEASURED` |
| `src/ml_experiments/results/experiment2_full.csv` | Baseline, Ridge LR, Random Forest, GBT metrics (`seed=42`) | `MEASURED` |
| `src/ml_experiments/results/pipeline_runs.csv` | Exp 3 (2M/5M/10M) & Exp 4 (1/2/3 workers) timings & NWRMSLE | `MEASURED` |
| `src/ml_experiments/results/subset_representativeness.json` | 10-store subset vs. all 54 stores comparison | `MEASURED` |
| `src/etl/results/` & `results/experiment1/` | Supplementary Exp 0/Exp 1/Subset JSONs, CSVs & Spark UI captures | `MEASURED` |
