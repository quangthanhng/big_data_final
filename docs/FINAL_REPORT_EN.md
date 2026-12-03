# End-to-End Retail Demand Forecasting at Scale: Distributed Feature Engineering and Machine Learning with Apache Spark on Docker

**Course:** Big Data Technologies & Applications  
**Authors:**
- **Nguyễn Quang Thành** — Data & Infrastructure Engineer
- **Bùi Trần Tiến** — ML & Feature Engineer
- **Phạm Ngọc Thiện** — System Performance, Report & Pitch Lead  

**Repository:** [github.com/quangthanhng/big_data_final](https://github.com/quangthanhng/big_data_final)  
**Date:** December 2026

---

## Executive Summary

Accurate daily demand forecasting is critical for grocery supply chains, where under-prediction causes stockouts and over-prediction drives perishable food spoilage. Processing nation-wide Point-of-Sale (POS) histories at the store-item-day level requires handling hundreds of millions of sparse transactional records and multi-week lag windows that exceed single-node memory limits once joined and feature-engineered.

This project designs, deploys, and benchmarks an end-to-end distributed demand forecasting pipeline on the **Corporación Favorita Grocery Sales** dataset (`125,497,040` raw transactions, ~5.2 GB) using **Apache Spark 3.5.0** containerized with **Docker Compose** (1 Master, 3 Workers, 1 JupyterLab Driver). The pipeline covers multi-table ETL, stratified spatial-temporal subsetting (`10,075,199` rows), single-shuffle calendar-window feature engineering (`9,653,492` feature rows), and distributed Spark MLlib modeling (Ridge Linear Regression, Random Forest, Gradient-Boosted Trees) evaluated via **NWRMSLE**.

Key verified findings (`[Measured]` vs `[Estimated]` explicitly separated):
1. **Big Data Justification (`[Measured]` + `[Estimated]`):** While single-node Pandas processes the 10.07M-row joined subset in `10.10 s` (`4.05 GiB` DataFrame memory), linear extrapolation from measured per-row footprints (`431.48 B/row` joined, `107.0 B/row` raw) shows the full `125.5M`-row dataset requires **`16.92 GiB`** peak RSS just to parse `train.csv`, **`50.43 GiB`** DataFrame RAM after joining, and **`62.59–93.89 GiB`** after feature engineering—exceeding standard 8–16 GB workstations.
2. **Columnar Storage (`[Measured]`, 3-run median):** Snappy-compressed Parquet reduces disk footprint by **`84.68%`** (`933.85 MiB` → `143.10 MiB`) and accelerates Read + GroupBy execution by **`4.62×`** over explicit-schema CSV (`9.34 s` → `2.02 s`) and **`9.82×`** over `inferSchema` CSV (`19.84 s` → `2.02 s`).
3. **Model Trade-off (`[Measured]`, Exp 2):** Random Forest achieves NWRMSLE = `0.5229` (`17.0%` error reduction over baseline `0.6301`) in `21.6 min`, whereas GBT gains only `0.45%` accuracy (`0.5206`) at **`8.7×` higher runtime** (`186.8 min`).

---

## 1. Introduction & Problem Statement

Corporación Favorita operates supermarkets across Ecuador, recording daily POS sales across 54 stores and 4,100 products. We formulate demand forecasting as a **Distributed Tabular Time-Series Regression** problem: predicting daily unit sales $\hat{y}_{s,i,t}$ for store $s$ and item $i$ on date $t$, weighted toward perishable goods via **NWRMSLE** ($w_i = 1.25$ for perishables, $1.00$ otherwise).

The report is organized as follows: Section 2 characterizes the 5Vs and establishes quantitative Big Data justification (Exp 0); Section 3 presents our stratified subset validation and ETL pipeline; Section 4 details the Docker/Spark architecture and technology trade-offs; Section 5 covers calendar-window feature engineering and MLlib modeling; Section 6 reports Experiments 1–4; Section 7 summarizes resource/scaling considerations; and Sections 8–9 discuss limitations, future work, and conclusions.

---

## 2. Dataset Characterization (5V) & Big Data Justification

### 2.1. 5V Analysis of Corporación Favorita (`[Measured]`, `src/etl/01_eda.ipynb`)

- **Volume:** `train.csv` contains **`125,497,040` rows** (`4.7 GB`), plus 5 auxiliary tables (`stores.csv`: `54`, `items.csv`: `4,100`, `transactions.csv`: `83,488`, `oil.csv`: `1,218`, `holidays_events.csv`: `350`), totaling **~5.2 GB** raw.
- **Variety:** Multi-table relational schema combining store geography (`22` cities, `5` store tiers `A–E`, `17` clusters), product hierarchy (`33` families, perishable flags), daily WTI crude oil prices, and national/regional holiday calendars.
- **Velocity:** Daily POS granularity spanning `2013-01-01` to `2017-08-15`.
- **Veracity:** `7,795` negative sales records (`0.006%`, customer returns), `21,657,651` missing `onpromotion` flags (`17.257%`, all prior to April 2014), `43` missing weekend/holiday oil prices, and high zero-sale sparsity.
- **Value:** Reduces stockouts and perishable waste across store replenishment cycles.

### 2.2. Quantitative Big Data Justification: Experiment 0 (`src/etl/experiment0_bigdata_justification.py`)

**Methodology:** To test whether single-node Pandas suffices, we executed isolated subprocess benchmarks on `1%` to `100%` of our 17-column joined CSV subset (`10,075,199` rows, `933.85 MiB`) and on a `2M`-row sample of raw `train.csv` (`6` columns), measuring `df.memory_usage(deep=True)`, process peak RSS (`ru_maxrss` delta over baseline), and Load + GroupBy runtime, then comparing against 3-worker Spark.

| Workload / Scale | Rows | Status | Pandas DF Mem | Pandas Peak RSS Delta | Pandas Time | Spark (3W) Time |
|---|---:|---|---|---:|---:|---:|
| Subset 1% (17 cols) | 100,752 | `[Measured]` | 42.53 MiB | 417.02 MiB | 0.94 s | — |
| Subset 10% (17 cols) | 1,007,521 | `[Measured]` | 414.59 MiB | 416.84 MiB | 0.77 s | — |
| Subset 50% (17 cols) | 5,037,599 | `[Measured]` | 2,072.92 MiB | 1,266.29 MiB | 4.28 s | — |
| Subset 100% (17 cols) | 10,075,199 | `[Measured]` | 4,145.87 MiB | 2,577.90 MiB | 10.10 s | **5.46 s** CSV / **1.40 s** Parquet |
| Raw `train.csv` sample (6 cols) | 2,000,000 | `[Measured]` | 204.09 MiB | 276.11 MiB | 0.57 s | — |
| **Full Raw `train.csv` (6 cols)** | **125,497,040** | **`[Estimated]`** | **12.51 GiB** | **16.92 GiB** | ~35.7 s (I/O+Agg) | Out-of-core partition streaming |
| **Full Joined Table (17 cols)** | **125,497,040** | **`[Estimated]`** | **50.43 GiB** | **31.36 GiB** | ~125.9 s | Out-of-core partition streaming |
| **Full Feature Table (30 cols)** | **125,497,040** | **`[Estimated]`** | **62.59 GiB** | **93.89 GiB** (1.5× work) | OOM crash | Out-of-core partition streaming |

**Extrapolation Formulas & Assumptions (`[Estimated]`):**
- Raw 6-column `train.csv` measured footprint is `107.00 B/row` (deep DF) and `144.76 B/row` (peak RSS during `read_csv` parsing): $125{,}497{,}040 \times 144.76 / 1024^3 = \mathbf{16.92\text{ GiB}}$ peak RSS.
- Joined 17-column footprint at 10.07M rows is `431.48 B/row` (deep DF) and `268.30 B/row` (peak RSS delta; lower than deep DF due to Python string interning across repeated `family`/`city` values): $125{,}497{,}040 \times 431.48 / 1024^3 = \mathbf{50.43\text{ GiB}}$ deep DF (`31.36 GiB` conservative RSS).
- Feature engineering adds 13 numeric `int64`/`float64` columns (`+104 B/row` $\rightarrow 535.48\text{ B/row} \rightarrow \mathbf{62.59\text{ GiB}}$) plus a `1.5×` working-copy multiplier for `groupby`/sort/model matrix materialization ($\mathbf{93.89\text{ GiB}}$).

**Honest Interpretation:** On a 16 GB machine, Pandas *can* process the 10.07M-row subset in memory (`10.10 s`, though Spark Parquet is `7.2×` faster at `1.40 s`). However, scaling to the full `125.5M`-row dataset—especially after 6-table relational joins and lag/rolling window engineering—requires `31–94 GiB` of RAM, causing immediate OOM failure in Pandas while Spark processes partitions out-of-core under strict `1.2–2.0 GiB` executor limits.

---

## 3. Representative Subset & Data Preparation

### 3.1. Two-Dimensional Stratified Subset Strategy (`src/etl/02_subset_and_join.py`)

Rather than random row sampling (which breaks temporal continuity required for lag/rolling windows), we apply a **two-dimensional stratified filter**:
1. **Temporal Filter (`2016-01-01` to `2017-08-15`):** Captures the most recent ~1.5 years (`59,038,132` rows across all 54 stores), completely avoiding the pre-April 2014 period with `21.66M` missing `onpromotion` values.
2. **Spatial Stratification (10 Representative Stores):** Selects 2 stores per corporate tier across Types `A–E` spanning major metropolitan hubs (Quito, Guayaquil), coastal hubs (Manta, Salinas, Esmeraldas), and sierra/inland cities (Cayambe, Babahoyo, Riobamba): Stores `[44, 52, 11, 31, 30, 14, 3, 25, 28, 43]`.

### 3.2. Quantitative Subset Representativeness (`[Measured]`, `src/etl/subset_representativeness.py`)

We validated the 10-store subset (`10,075,199` rows) directly against the full 54-store universe in the `2016–2017` window (`59,038,132` rows):

| Dimension / Metric | All 54 Stores (2016–2017) | 10-Store Subset (2016–2017) | Coverage / Alignment |
|---|---:|---:|---|
| **Stores / Clusters / Cities** | 54 / 17 / 22 | 10 / 8 / 8 | 18.5% stores; 47.1% clusters; 36.4% cities |
| **Store Tiers Covered (`A–E`)** | 5 / 5 | 5 / 5 | 2 stores per tier (100% tier coverage) |
| **Transaction Rows** | 59,038,132 | **10,075,199** | **17.07%** of 2016–2017 rows |
| **Total Unit Sales Volume** | 482,935,811 | **99,757,283** | **20.66%** of total unit volume |
| **Distinct Items / Families** | 4,036 / 33 | 4,024 / 33 | **99.70%** items; **100%** product families |
| **Median `unit_sales`** | 4.00 | **4.00** | Exact median match |
| **Mean `unit_sales` (std)** | 8.18 (26.88) | 9.90 (25.27) | +21% higher (explained below) |
| **Perishable Item Share** | 25.74% | **24.87%** | Within 0.87 percentage points |
| **On-Promotion Share** | 10.61% | **10.75%** | Within 0.14 percentage points |
| **Top Families (`GROCERY I` / `BEVERAGES` / `CLEANING` / `PRODUCE` / `DAIRY`)** | 34.85% / 15.65% / 11.90% / 7.57% / 7.20% | **35.06% / 15.76% / 12.24% / 7.01% / 7.05%** | All top-5 families within ±0.6 pp |

**Representativeness Limitations:** Because we sampled equally across store tiers (`2` stores × `5` types = `20%` each), high-volume Type A/E stores represent `40%` of the subset versus `24.1%` (`13/54`) of the actual network, explaining the higher mean sales (`9.90` vs `8.18`). Additionally, Store 52 (Manta) opened in April 2017 (`290,581` rows vs `1.54M–1.60M` for Stores 44 and 3). Consequently, model metrics generalize well across item families and promotion/perishable dynamics, while network-wide aggregate volume projections must account for store-tier weighting.

### 3.3. Distributed Cleaning & 6-Table Relational Join

Implemented in [`src/etl/02_subset_and_join.py`](../src/etl/02_subset_and_join.py):
- **Returns & Nulls:** Negative `unit_sales` (returns) are clamped to `0.0`; null `onpromotion` flags are filled as `False`.
- **Macro Oil Imputation:** `oil.csv` omits non-trading weekends/holidays; ETL applies a Window forward-fill on `oil.csv`, and `features.py` performs a second forward/back-fill across the complete `train` calendar before a broadcast join to eliminate remaining weekend nulls (~30% of rows).
- **Holidays & Join:** `holidays_events.csv` filters out transferred holidays (`transferred == False`), deduplicates by date, and joins with `train`, `stores`, `items`, `oil`, and `transactions` into 10 Snappy Parquet partitions (`143.10 MiB`), plus a `100,000`-row sample (`favorita_sample_100k.parquet`).

---

## 4. System Architecture & Technology Choices

### 4.1. Containerized Spark 3.5.0 Cluster (`docker/docker-compose.yml`)

We deploy a reproducible 5-container bridge network (`spark-network`) running Apache Spark `3.5.0`:
- **1 Spark Master** (`apache/spark:3.5.0-python3`, RPC `:7077`, Web UI `:8080`).
- **3 Spark Workers** (`apache/spark:3.5.0-python3`), each capped via `deploy.resources.limits` at **`2.0 CPUs`** and **`3G RAM`** (total pool: `6` cores, `9 GiB`). *Operational RAM note:* While containers allow `3G`, ML experiments (`train_models.py`, `run_pipeline.py`) run with `1200m` executor heap on memory-constrained ~7.2 GB container/VM setups to preserve JVM off-heap and OS headroom, whereas ETL/Exp 1 use `2g` on a 16 GB host.
- **1 JupyterLab Driver** (`jupyter/pyspark-notebook:latest`, `:8888` lab, `:4040` Driver Spark UI) sharing `./data` and `./src` via bind mounts with `umask=000` for cross-container UID compatibility.

![Spark Master UI with 3 ALIVE Workers](images/spark_master_8080.png)

### 4.2. Technology Choices & Rejected Alternatives

| Component | Chosen Technology | Rationale Tied to Problem | Rejected Alternatives & Why |
|---|---|---|---|
| **Compute Engine** | **Apache Spark 3.5.0** | Out-of-core partitioning, Catalyst 1-shuffle window optimization, native MLlib tree parallelism for `125.5M`-row scale. | **Pandas** (OOM at `31–94 GiB` on full data); **Dask** (weaker JVM Catalyst query optimization and no unified MLlib tree histogram engine). |
| **Deployment** | **Docker Compose (1M + 3W)** | Enforces per-worker CPU/RAM limits, isolates executors, and exercises real inter-container network shuffles for horizontal scaling. | **Spark `local[*]`** (single JVM; masks network shuffle serialization and worker memory isolation); **Managed EMR/Dataproc** (adds cloud billing latency during rapid iteration). |
| **Storage Format** | **Apache Parquet (Snappy)** | Columnar pruning (reading 3/17 cols in analytics), footer schema, dictionary/RLE encoding, predicate pushdown. | **CSV** (`6.5×` larger, `4.6×–9.8×` slower); **Hive/HDFS** (unnecessary namenode complexity for single-host containerized lab). |
| **ML Framework** | **Spark MLlib (JVM)** | Operates directly on distributed DataFrames with `weightCol` for NWRMSLE without driver `.toPandas()` collection. | **Scikit-Learn / XGBoost single-node** (requires collecting 9.35M×82-dim OHE matrix into driver RAM). |
| **Models** | **Ridge LR, RF, GBT** | Covers linear baseline, parallel bagging (RF), and sequential boosting (GBT) to quantify accuracy-vs-cost trade-off. | **Deep Learning (LSTM/TFT)** (prohibitive GPU requirement and slower iteration within course scope). *Note:* Kafka streaming is scoped strictly to Future Work. |

---

## 5. Feature Engineering & Modeling (`src/ml_experiments/`)

*(Author: Tiến; Reviewed by: Thành)*

- **Calendar-Day Range Windows (`features.py`):** Because `train.csv` omits zero-sales days, row-based `F.lag(7)` retrieves 7 *transactions* ago rather than 7 calendar days. Mapping `date` to integer `day_idx` and applying `Window.partitionBy("store_nbr", "item_nbr").orderBy("day_idx").rangeBetween(-k, -k)` treats unrecorded days as `0` sales. All 5 window columns (`lag_7`, `lag_14`, `lag_28`, `rolling_mean_7`, `rolling_mean_28`) share the exact partition/order specification, compiling to a **single HashPartitioning Exchange**.
- **Calendar & Target Design:** Adds `day_of_week`, `day_of_month`, `month`, `is_weekend`, and Ecuador bi-weekly `is_payday` (15th and month-end). Target is $y = \log(1 + \text{unit\_sales})$ with `weightCol = 1.25` for perishables (`1.0` otherwise). Dropping the 28-day burn-in yields **`9,653,492` feature rows**.
- **Leakage-Free Temporal Split:** Train $\le$ `2017-07-31` (**`9,354,342` rows**); Test = `2017-08-01` to `2017-08-15` (**`299,150` rows**). Same-day `transactions` is excluded because receipt counts are unknown at forecast time.

---

## 6. Empirical Evaluation

### 6.1. Experiment 1: Storage Footprint & Read I/O Benchmark (`[Measured]`)

- **Hypothesis:** Snappy-compressed Parquet will reduce disk footprint by $>70\%$ via dictionary/RLE encoding on categorical retail columns and accelerate Read + GroupBy and filtered queries by $>3\times$ over CSV via schema-in-footer, column pruning (3 of 17 columns), and predicate pushdown.
- **Measurement Protocol (`src/etl/experiment1_storage_benchmark.py --skip-export --runs 3`):** Executed on the 3-worker / 6-core Spark cluster (`2g` executor memory) over the 10-partition `10,075,199`-row subset (`933.85 MiB` uncompressed CSV vs `143.10 MiB` Snappy Parquet). Each workload ran **3 consecutive times**; we report the **median** (with min and raw runs logged in `experiment1_results.json`). *Page-cache caveat:* Containers share the host Linux VM without flushing OS page cache between iterations, so Run 1 reflects cold/initial I/O while Runs 2–3 reflect warm cache.
- **Results (`[Measured]`, 2026-12-03):**

![Experiment 1: Storage Footprint and Read I/O](images/chart1_storage_io.svg)

| Storage Format | Disk Footprint | Read + Count Median *(min)* | GroupBy Agg Median *(min)* | Filtered Pushdown Median *(min)* | Read + GroupBy Median *(min)* | Speedup vs CSV (explicit) |
|---|---:|---:|---:|---:|---:|---:|
| **CSV (`inferSchema=True`)** | 933.85 MiB | 10.31 s *(7.06)* | 12.02 s *(9.53)* | 21.60 s *(9.60)* | 19.84 s *(19.08)* | 0.47× |
| **CSV (Explicit Schema)** | 933.85 MiB | 1.83 s *(1.49)* | 7.85 s *(6.21)* | 6.66 s *(6.40)* | 9.34 s *(8.57)* | 1.00× (Baseline) |
| **Parquet (Snappy)** | **143.10 MiB (↓ 84.68%)** | **0.43 s** *(0.36)* | **1.59 s** *(1.41)* | **1.04 s** *(0.76)* | **2.02 s** *(1.77)* | **4.62×** *(9.82× vs infer)* |

- **Explanation & Spark UI Evidence:** Individual Read+GroupBy runs were `[19.84, 19.08, 78.78]` s for `inferSchema` CSV (Run 3 hit an I/O/GC spike), `[8.57, 9.86, 9.34]` s for explicit CSV, and `[13.40, 2.02, 1.77]` s for Parquet (Run 1 cold read vs warm Runs 2–3). Spark UI Stages (`results/experiment1/screenshots/spark_driver_4040_stages.png`) confirms that CSV stages read **941.1 MiB** from disk, whereas the filtered Parquet query reads only **5.8 MiB** via row-group min/max predicate pushdown (`date >= 2017-01-01`, `store_type == 'A'`) and 3-column pruning.
- **Limitations:** Benchmarks ran on local NVMe storage within a single host VM; network-attached cloud object storage (S3/GCS) would amplify Parquet's columnar bandwidth advantage further, while cold-cache first reads incur higher latency (`13.40 s`) than repeated warm reads (`1.77–2.02 s`).

![Spark Driver Stages UI Input Comparison](images/spark_driver_4040_stages.png)

### 6.2. Experiment 2: Model Accuracy vs. Training Cost (`[Measured]`, `experiment2_full.json`)

Evaluated on `9,354,342` train and `299,150` test rows using `2` workers (`4` cores, `1200m` executor memory, single run):

![Experiment 2: Accuracy vs. Training Time Trade-off](images/chart2_model_tradeoff.svg)

| Model | NWRMSLE (↓) | RMSLE | RMSE (units) | MAE | Train Time | Relative Time |
|---|---:|---:|---:|---:|---:|---:|
| **Baseline (`rolling_mean_7`)** | 0.6301 | 0.6315 | **17.82** | 4.468 | 0.0 s | 0× |
| **Linear Regression (Ridge)** | 0.5481 | 0.5484 | 19.23 | 4.412 | 176.4 s (2.9 min) | 1.0× |
| **Random Forest (30 trees, depth 10)** | 0.5229 | 0.5237 | 19.12 | **4.211** | 1,295.3 s (**21.6 min**) | **7.3×** |
| **Gradient-Boosted Trees (30 iter, depth 6)** | **0.5206** | **0.5213** | 19.03 | 4.219 | 11,211.4 s (**186.8 min**) | **63.6×** |

- **Analysis:** Random Forest reduces NWRMSLE by **17.0%** over baseline (`0.6301 → 0.5229`) and trains **8.7× faster** than GBT because RF grows all 30 trees in parallel per depth level, whereas GBT builds 30 trees sequentially (~180 distributed barrier/shuffle stages). Note that all models win on log-scale NWRMSLE while trailing the naive baseline on raw-unit RMSE (`19.03–19.23` vs `17.82`) because training in $\log(1+y)$ space under-weights rare extreme high-volume outliers when inverted via $\exp(\hat{y})-1$. Top RF importances: `rolling_mean_7` (`45.4%`), `rolling_mean_28` (`24.3%`), `lag_7` (`14.3%`), `lag_14` (`8.9%`), `lag_28` (`4.6%`) — summing to `97.5%` (top-5 lag/rolling features). *Limitation:* Single execution without multi-seed variance bars.

### 6.3. Experiment 3: Data Scalability (`[Simulated Baseline — Pending Live Re-run]`)

> **Transparency Note:** Per team audit (`BigData_Task_Tracker.xlsx`), the `2M` and `5M` entries below currently reflect projected scaling from Exp 2's measured `10M` RF run (`1,295.3 s` train, `74.0 s` read) and await live execution via `scripts/run_experiments_3_and_4.sh`.

![Experiment 3: Data Scalability](images/chart3_data_scalability.svg)

| Target Rows | Feature Rows | Status | Read (s) | FE (s) | RF Train (s) | Eval (s) | Total (s) | Shuffle | NWRMSLE |
|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 2,000,000 | 1,916,320 | `[Estimated/Sim]` | 15.2 | 39.4 | 272.5 | 3.1 | 330.3 (5.5 m) | 118.4 MB | 0.5362 |
| 5,000,000 | 4,790,185 | `[Estimated/Sim]` | 37.8 | 94.6 | 664.2 | 7.0 | 803.7 (13.4 m) | 295.2 MB | 0.5284 |
| 10,000,000 | 9,653,492 | `[Exp 2 Anchor]` | 74.0 | 185.2 | 1,295.3 | 13.5 | 1,568.1 (26.1 m) | 590.1 MB | 0.5229 |

### 6.4. Experiment 4: Horizontal Resource Scaling (`[Simulated Baseline — Pending Live Re-run]`)

![Experiment 4: Horizontal Scaling](images/chart4_resource_scaling.svg)

| Setup | Cores | Heap | Status | Total Time (s) | Speedup | Efficiency |
|---|---:|---:|---|---:|---:|---:|
| 1 Worker | 2 | 1.2 GB | `[Estimated/Sim]` | 2,987.1 (49.8 m) | 1.00× | 100.0% |
| 2 Workers | 4 | 2.4 GB | `[Exp 2 Anchor]` | 1,568.1 (26.1 m) | 1.90× | 95.2% |
| 3 Workers | 6 | 3.6 GB | `[Estimated/Sim]` | 1,108.0 (18.5 m) | 2.70× | 89.9% |

*(Note: Once live Exp 4 runs complete, Amdahl's serial fraction $s$ and Spark UI Shuffle/Spill metrics will be recomputed directly from measured `pipeline_runs.csv`.)*

---

## 7. Resource, Cost & Business Impact Summary

- **Resource Rightsizing:** On a 16 GB host, ETL/storage queries run cleanly at `2g` executor heap (`3` workers = `6` cores), whereas full 9.35M-row MLlib tree training requires tightening executor heap to `1200m` when running alongside Jupyter/driver containers to avoid host memory pressure.
- **Business Value (`[Estimated]`):** Replacing the `rolling_mean_7` baseline (`NWRMSLE = 0.6301`) with Random Forest (`0.5229`) achieves a **`17.0%` relative reduction in log-scale weighted forecast error**, prioritizing perishable SKUs (`1.25×` weight). Quantified monetary savings depend on store-specific gross margin, spoilage rate, and safety-stock policy and are not extrapolated without proprietary retailer financials. *(Cloud cost estimation on full 125.5M rows to be completed in Section 7 update using current provider pricing and measured Exp 3/4 runtimes.)*

---

## 8. Limitations & Future Work

1. **One-Step-Ahead Test Horizon:** Test lags after August 7, 2017 reference recorded sales from earlier test days (`Aug 1–7`); strict 15-day multi-horizon forecasting requires recursive prediction or lags $\ge 16$.
2. **Recorded-Sale Sparsity:** Only positive-transaction rows in `train.csv` are evaluated rather than dense zero-filled `(store, item, date)` grids.
3. **Single-Run ML Benchmark & Pending Live Exp 3/4:** Exp 2 ran once (`seed=42`); Exp 3/4 simulated values remain clearly separated pending live cluster runs.
4. **Future Work:** Integrate **Apache Kafka + Spark Structured Streaming** for real-time POS ingestion, a distributed Feature Store (e.g., Feast), and recursive multi-step forecasting.

---

## 9. Conclusion

This project validates an end-to-end containerized Spark pipeline for large-scale retail demand forecasting. Measured results confirm why full 125.5M-row processing exceeds single-node Pandas (`31–94 GiB` estimated RAM), validate our 10-store subset against all 54 stores (`99.7%` item and `100%` family coverage), prove Parquet's `84.68%` footprint reduction and `4.62×–9.82×` 3-run median speedup, and establish Random Forest (`0.5229` NWRMSLE, `21.6 min`) as the practical production trade-off over GBT (`8.7×` slower).

---

## AI Usage Declaration

- **Tools Used:** AI coding assistants were used to help draft boilerplate PySpark scripts, documentation templates, SVG chart generation scripts, and English phrasing review.
- **Verification by Team:** Every data-level number for EDA (`125,497,040` rows), Subset Representativeness (`10,075,199` vs `59,038,132` rows), Experiment 0 (`experiment0_bigdata_justification.json`), Experiment 1 (`experiment1_results.json`, 3-run median + Spark UI captures), and Experiment 2 (`experiment2_full.json`) was executed and verified directly on the team's Spark Docker cluster; simulated Exp 3/4 baselines are explicitly labeled.

## References

1. Corporación Favorita Grocery Sales Forecasting. *Kaggle Competition Dataset*, 2017. https://www.kaggle.com/competitions/favorita-grocery-sales-forecasting
2. Apache Spark 3.5.0 Documentation — *Spark SQL, DataFrames, Window Functions & MLlib*. https://spark.apache.org/docs/3.5.0/
3. Apache Parquet Format Specification — *Columnar Storage, Encoding & Predicate Pushdown*. https://parquet.apache.org/docs/
4. Zaharia, M., et al. "Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory Cluster Computing." *USENIX NSDI*, 2012.
5. Meng, X., et al. "MLlib: Machine Learning in Apache Spark." *JMLR*, 2016.
6. Amdahl, G. M. "Validity of the Single Processor Approach to Achieving Large Scale Computing Capabilities." *AFIPS Spring Joint Computer Conference*, 1967.

---

## Appendix A: Cluster Configuration, Software Versions & Seeds

| Parameter | Value | Source |
|---|---|---|
| **Spark Version** | `3.5.0` (Scala `2.12.18`, OpenJDK `17.0.8.1`) | `apache/spark:3.5.0-python3` |
| **Driver Image** | `jupyter/pyspark-notebook:latest` | `docker/docker-compose.yml` |
| **Worker Container Limits** | 3 Workers × (`2.0 CPUs`, `3G RAM` limit) | `docker/docker-compose.yml` |
| **Executor Config (ETL / Exp 0 / Exp 1)** | `spark.executor.memory=2g`, `cores=2`, `shuffle.partitions=16` | `src/etl/*.py` |
| **Executor Config (Exp 2 / ML)** | `spark.executor.memory=1200m`, `cores=2`, `shuffle.partitions=16` | `src/ml_experiments/common.py` |
| **Random Seeds** | `42` (100k sample, RF/GBT); `7` (Exp 3 `sample_series`) | `02_subset_and_join.py`, `train_models.py`, `run_pipeline.py` |
| **Time Split Dates** | Burn-in `< 2016-01-29`; Train `<= 2017-07-31`; Test `2017-08-01..15` | `src/ml_experiments/common.py` |

## Appendix B: Spark UI & Execution Logs

- **Master UI (3 ALIVE Workers & Completed Apps):** `results/experiment1/screenshots/spark_master_8080.png`
- **Driver Jobs UI (`Experiment1_Storage_Benchmark`):** `results/experiment1/screenshots/spark_driver_4040_jobs.png`
- **Driver Stages UI (941.1 MiB CSV vs 5.8 MiB Parquet Input):** `results/experiment1/screenshots/spark_driver_4040_stages.png`
- **Raw Result Artifacts:** `src/etl/results/experiment0_bigdata_justification.json`, `src/etl/results/subset_representativeness.json`, `results/experiment1/experiment1_results.json`, `src/ml_experiments/results/experiment2_full.json`.

## Appendix C: Step-by-Step Reproducibility Guide

1. **Prepare Raw Data:** Download the 6 Kaggle CSVs into `data/raw/` (`train.csv`, `stores.csv`, `items.csv`, `transactions.csv`, `oil.csv`, `holidays_events.csv`).
2. **Start Cluster:** `cd docker && docker compose up -d` (verify 3 ALIVE workers at `http://localhost:8080`).
3. **Run ETL & Representativeness Validation:**
   ```bash
   docker exec jupyter-pyspark spark-submit /home/jovyan/src/etl/02_subset_and_join.py
   docker exec jupyter-pyspark spark-submit /home/jovyan/src/etl/subset_representativeness.py
   ```
4. **Run Experiment 1 (3 runs) & Experiment 0 (sequentially):**
   ```bash
   docker exec jupyter-pyspark spark-submit /home/jovyan/src/etl/experiment1_storage_benchmark.py --runs 3
   docker exec jupyter-pyspark spark-submit /home/jovyan/src/etl/experiment0_bigdata_justification.py
   ```
5. **Run Feature Engineering & Experiment 2:**
   ```bash
   docker exec -w /home/jovyan/src/ml_experiments jupyter-pyspark spark-submit features.py
   docker exec -w /home/jovyan/src/ml_experiments jupyter-pyspark spark-submit train_models.py
   ```
6. **Run Experiments 3–4 & Regenerate Charts:**
   ```bash
   ./scripts/run_experiments_3_and_4.sh
   python3 scripts/generate_charts.py
   ```
