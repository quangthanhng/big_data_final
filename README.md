# Distributed Retail Demand Forecasting at Scale (Apache Spark + Docker)

End-to-end Big Data ETL, distributed calendar-window feature engineering, and Spark MLlib demand forecasting pipeline on the **Corporación Favorita Grocery Sales** dataset (`125,497,040` raw transactions).

**Team Members:**
- **Nguyễn Quang Thành** — Data & Infrastructure Engineer (Docker Spark cluster, 5V EDA, Stratified Subset, ETL, Exp 0 & Exp 1)
- **Bùi Trần Tiến** — ML & Feature Engineer (Calendar-Window Feature Engineering, Spark MLlib Models, Exp 2)
- **Phạm Ngọc Thiện** — System Performance, Report & Pitch Lead (Scalability Exp 3 & 4, Resource/Cost Analysis, Report & Pitch)

---

## 1. Prerequisites & Hardware Requirements

- **OS:** macOS (Apple Silicon / Intel) or Linux / Windows 11 with WSL2
- **RAM:** 16 GB recommended (minimum 8 GB; lower `EXECUTOR_MEMORY=1200m DRIVER_MEMORY=1g` on 8 GB hosts)
- **Disk Space:** ~10 GB free (~5.2 GB raw Kaggle CSVs + ~1.1 GB processed Parquet/CSV outputs)
- **Software Versions:**
  - **Docker & Docker Compose v2**
  - **Apache Spark:** `3.5.0` (`apache/spark:3.5.0-python3` for Master & Workers; `jupyter/pyspark-notebook:latest` for Driver)
  - **Scala:** `2.12.18` | **OpenJDK:** `17.0.8.1`
  - **Random Seeds:** `42` (100k dev sample, RF/GBT trees), `7` (Experiment 3 series subsampling)

---

## 2. Repository Structure

```text
Bigdata_final/
├── docker/
│   └── docker-compose.yml              # 1 Spark Master + 3 Spark Workers (2 CPU, 3G limit) + JupyterLab
├── data/
│   ├── raw/                            # Kaggle CSV files (gitignored)
│   ├── sample/                         # 100k & dev parquet samples (gitignored)
│   └── processed/                      # favorita_full_subset.parquet & features (gitignored)
├── src/
│   ├── etl/
│   │   ├── 01_eda.ipynb                # 5V Big Data EDA on 125.5M raw rows
│   │   ├── 02_subset_and_join.py       # Stratified 10-store subset, cleaning, 6-table join
│   │   ├── subset_representativeness.py# 10-store vs 54-store quantitative validation
│   │   ├── experiment0_bigdata_justification.py # Pandas vs Spark RAM & runtime + 125M extrapolation
│   │   ├── experiment1_storage_benchmark.py     # CSV vs Parquet (3 runs, median/min)
│   │   └── results/                    # JSON/CSV/MD outputs from ETL & Exp 0/1
│   └── ml_experiments/
│       ├── common.py                   # SparkSession factory, paths, time-split constants
│       ├── make_dev_sample.py          # Series-preserving dev sample
│       ├── features.py                 # Single-shuffle calendar-day rangeBetween features
│       ├── train_models.py             # Exp 2: Baseline vs Ridge LR vs RF vs GBT
│       ├── run_pipeline.py             # End-to-end runner for Exp 3 & Exp 4
│       └── results/                    # Exp 2/3/4 outputs
├── results/
│   └── experiment1/                    # Exp 1 benchmark summary + Spark UI screenshots
├── scripts/
│   ├── run_experiments_3_and_4.sh      # Automated runner for Exp 3 & Exp 4
│   └── generate_charts.py              # Pure-Python SVG chart generator
└── docs/
    ├── FINAL_REPORT_EN.md              # Academic final report
    ├── PRESENTATION_SLIDES_EN.md       # 15-minute English pitch deck
    ├── THANH_PRESENTATION_GUIDE.md     # Thành speaker script, Q&A & live demo guide
    └── images/                         # SVG charts & Spark UI PNG captures
```

---

## 3. Dataset Setup

Download the dataset from Kaggle:
- **Competition:** [Corporación Favorita Grocery Sales Forecasting](https://www.kaggle.com/competitions/favorita-grocery-sales-forecasting/data)

Extract all raw CSVs into `data/raw/`:
- `train.csv` (`125,497,040` rows, ~4.7 GB)
- `stores.csv` (`54` rows)
- `items.csv` (`4,100` rows)
- `transactions.csv` (`83,488` rows)
- `oil.csv` (`1,218` rows)
- `holidays_events.csv` (`350` rows)

---

## 4. Step-by-Step Reproducibility Commands

### Step 1 — Start the Distributed Spark Cluster
```bash
cd docker
docker compose up -d
docker ps
```
Verify Spark Master UI at `http://localhost:8080` shows **3 ALIVE Workers** (2 cores & 3.0 GiB memory limit each) and JupyterLab is available at `http://localhost:8888`.

### Step 2 — Run ETL & Stratified Subset Construction
```bash
docker exec jupyter-pyspark spark-submit /home/jovyan/src/etl/02_subset_and_join.py
```
Outputs:
- `data/sample/favorita_sample_100k.parquet` (100,000 rows)
- `data/processed/favorita_full_subset.parquet` (`10,075,199` rows, `143.10 MiB`, 10 part files)

*(Optional — verify 10-store vs 54-store representativeness across all 125.5M rows):*
```bash
docker exec jupyter-pyspark spark-submit /home/jovyan/src/etl/subset_representativeness.py
```

### Step 3 — Run Experiment 0 (Big Data Justification) & Experiment 1 (CSV vs Parquet)
Run sequentially (never concurrently on a single host):
```bash
# Experiment 1 (3 repetitions, median/min; omit --skip-export on first run to generate CSV baseline)
docker exec jupyter-pyspark spark-submit /home/jovyan/src/etl/experiment1_storage_benchmark.py --runs 3

# Experiment 0 (Pandas RAM/runtime scaling + 125.5M extrapolation vs Spark)
docker exec jupyter-pyspark spark-submit /home/jovyan/src/etl/experiment0_bigdata_justification.py
```

### Step 4 — Feature Engineering & Experiment 2 (Model Comparison)
```bash
# Quick dev smoke test (~97k rows)
docker exec -w /home/jovyan/src/ml_experiments jupyter-pyspark spark-submit make_dev_sample.py --fraction 0.01
docker exec -w /home/jovyan/src/ml_experiments jupyter-pyspark spark-submit features.py --dev
docker exec -w /home/jovyan/src/ml_experiments jupyter-pyspark spark-submit train_models.py --dev

# Full subset (9,653,492 feature rows -> 9,354,342 train / 299,150 test)
# On 8 GB RAM hosts, prefix with EXECUTOR_MEMORY=1200m DRIVER_MEMORY=1g
docker exec -w /home/jovyan/src/ml_experiments jupyter-pyspark spark-submit features.py
docker exec -w /home/jovyan/src/ml_experiments jupyter-pyspark spark-submit train_models.py
```

### Step 5 — Experiments 3 & 4 (Data & Resource Scaling)
```bash
chmod +x scripts/run_experiments_3_and_4.sh
./scripts/run_experiments_3_and_4.sh
```

### Step 6 — Regenerate Charts & Inspect Results
```bash
python3 scripts/generate_charts.py
```
Key output files:
- `src/etl/results/experiment0_bigdata_justification.{json,csv}`
- `src/etl/results/subset_representativeness.{json,csv}`
- `results/experiment1/experiment1_results.json`, `experiment1_summary.csv`, `benchmark_results.md`
- `src/ml_experiments/results/experiment2_full.{json,csv}`
- `src/ml_experiments/results/pipeline_runs.csv`
- Spark UI monitoring while jobs run: `http://localhost:8080` (Master/Workers) and `http://localhost:4040` (Jobs/Stages/SQL DAG).
