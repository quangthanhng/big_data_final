# End-to-End Retail Demand Forecasting at Scale: Distributed Feature Engineering and Machine Learning with Apache Spark on Docker

**Course:** Big Data Technologies & Applications  
**Authors:**
- **Nguyễn Quang Thành** — Data & Infrastructure Engineer
- **Bùi Trần Tiến** — ML & Feature Engineer
- **Phạm Ngọc Thiện** — System Performance & Scaling Lead
- **Hồ Hoàng Sơn** — Documentation, Verification & Presentation Lead  
**Project Repository:** [github.com/quangthanhng/big_data_final](https://github.com/quangthanhng/big_data_final)  
**Date:** December 2026  
**Contents:** Executive Summary · 1. Introduction & 5V · 2. Big Data Justification (Exp 0) · 3. Subset & ETL · 4. Architecture & Tech Choices · 5. Feature Engineering & ML · 6. Experiments 1–4 · 7. Resource & Cloud Cost · 8. Business Impact & Limitations · 9. Conclusion · AI Usage · References · Appendices A–C  

---

## Academic Honesty, Reproducibility & Measured vs. Estimated Distinction

### 1. Explicit Separation of Measured Results vs. Analytical Estimates
In strict compliance with course evaluation guidelines, every numerical figure in this report is explicitly tagged:
- **`[MEASURED]`**: Direct empirical measurements recorded on the live Apache Spark 3.5.0 Docker cluster and committed in repository artifacts:
  - **EDA & 5V Counts** (`src/etl/01_eda.ipynb`): 125,497,040 `train.csv` rows, 54 stores, 4,100 items, 7,795 negative sales, 21,657,651 null `onpromotion` rows, 43 null oil days.
  - **ETL Subset Filtering & Join** (`src/etl/02_subset_and_join.ipynb`): 10,075,199 rows (`favorita_full_subset.parquet`).
  - **Feature Engineering Output** (`src/ml_experiments/results/EXPERIMENT2.md`): 9,653,492 feature rows (9,354,342 train / 299,150 test).
  - **Experiment 0 Subset & Post-FE Profiling** (`src/ml_experiments/results/experiment0_bigdata_justification.csv`, `src/ml_experiments/features.py`): Real Pandas memory & timing across 1%–100% of `favorita_full_subset.parquet` (`100,751` to `10,075,199` rows; 100% takes `3,552.6 MB` DF RAM / `2,925.1 MB` Peak RSS in `13.72 s`), plus direct measurement of `favorita_features.parquet` (`9,653,492` rows × `27` cols = `210.74 MB` on disk, `4,310.2 MB` Pandas Deep RAM, `3,434.0 MB` load-only Peak RSS).
  - **Experiment 1 Storage & Query Benchmark** (`src/ml_experiments/results/experiment1_storage_benchmark.json`): Uncompressed CSV (`933.85 MB`) vs. Snappy Parquet (`143.10 MB`, ↓ **84.68%**), Query A full scan (`16.22 s` vs. `1.09 s` median, **14.88×** speedup), and Query B filtered scan (`13.14 s` vs. `0.46 s` median, **28.57×** speedup) across 3 workers (`1200m` executors).
  - **Experiment 2 Model Benchmarks** (`src/ml_experiments/results/experiment2_full.json`): Parquet feature load/cache time (`74.04 s`), training/prediction times, NWRMSLE, RMSLE, RMSE, MAE, and feature importances for Baseline, Ridge Linear Regression, Random Forest, and GBT on 2 workers × 2 cores (`1200m` executor memory).
  - **Experiment 3 & 4 End-to-End Scalability Benchmarks** (`src/ml_experiments/results/pipeline_runs.csv`): Live multi-scale (`2M`/`5M`/`10M` on 2 workers) and multi-worker (`1`/`2`/`3` workers on full 10.07M subset) Random Forest pipeline runs executed on macOS Docker Desktop (`4` VM CPUs, `5.784 GiB` VM RAM, `1200m` executors).
- **`[ESTIMATED]`**: Analytical projections and economic models not directly executed at cloud/full-125M scale:
  - **Experiment 0 Extrapolation** (125.5M joined rows and 125.5M post-FE + sort/shuffle projection)
  - **Section 7 & Section 8.1** (Cloud Dataproc cost extrapolation and supply chain financial model)

### 2. Hardware Platform & Reproducibility Constraints
- **Host System:** Experiment 2 was executed on a host with **~7.2 GB usable RAM**; live cluster verification (Dec 1, 2026) was performed on macOS Docker Desktop allocated **~5.78 GiB (`6.21 GB`)** VM RAM and 4 host CPUs.
- **Container vs. Actual Executor Memory Discrepancy:** While `docker/docker-compose.yml` sets container deploy limits and Spark worker registration to `3G` (`3072 MB` per worker, `9216 MB` across 3 workers) and `common.py` defaults to `2g`, actual experiments and live 3-worker verification override JVM executor heap to **`1.2 GB`** (`--executor-memory 1200m`, `--driver-memory 1g`) so 2–3 concurrent executors fit safely within host memory without triggering OS OOM kills.
- **Live 3-Worker Verification (`[MEASURED]` Dec 1, 2026):** `docker compose up -d` started all 5 containers (`spark-master`, `spark-worker-1..3`, `jupyter-pyspark`), Spark Master registered **3 ALIVE workers (6 cores total)**, and Spark verified `data/processed/favorita_full_subset.parquet` at **`10,075,199` rows** (**`144 MB`** on disk).
- **Software Stack:** Apache Spark 3.5.0, Hadoop 3.3, Java 17, Python 3.10/3.11, `spark.sql.shuffle.partitions=16`. *(See **AI Usage Declaration**, **References**, and **Appendices A–C** at the end of this report.)*

---

## Executive Summary

Accurate retail demand forecasting is vital for modern supply chain management, directly preventing inventory stockouts and mitigating the spoilage of perishable grocery items. Analyzing point-of-sale (POS) data across nationwide retail networks requires processing tens to hundreds of millions of sparse, multi-variate records where single-node libraries like Pandas face severe memory and single-thread bottlenecks.

In this project, we architect, implement, and evaluate an end-to-end distributed Big Data demand forecasting pipeline on the **Corporación Favorita Grocery Sales** dataset (**125,497,040** raw transactions `[MEASURED]`, ~5.2 GB). We deploy a multi-node **Apache Spark 3.5.0** cluster containerized with **Docker Compose**, handling:
1. Distributed EDA and relational ETL across 6 heterogeneous tables (`[MEASURED]`).
2. Calendar-day Spark Window transformations to engineer lag and rolling indicators over sparse time-series in a single shuffle (`[MEASURED]` code & dataset generation).
3. Distributed machine learning via **Spark MLlib** (Ridge Linear Regression, Random Forest, and Gradient-Boosted Trees) optimized for **NWRMSLE** (`[MEASURED]`).

**Summary of Results (Measured vs. Estimated):**
1. **Model Selection Trade-off (`[MEASURED]` — Exp 2):** Random Forest is the production sweet-spot on 9.35M train / 299k test rows (**NWRMSLE = 0.5229**, **21.6 min** training time). GBT lowers error by only **0.45%** (**0.5206**) while costing **8.7× longer** (**186.8 min / 3.1 h**) due to ~180 sequential tree-level passes and uncheckpointed RDD lineage overhead.
2. **Big Data Justification (`[MEASURED]` 1%–100% Subset + `[ESTIMATED]` 125.5M — Exp 0):** Single-node Pandas **succeeds** on the 10.07M-row subset (`2,925.1 MB` Peak RSS / `3,552.6 MB` DF RAM, `13.72 s` for Parquet load + GroupBy + 1 rolling sort), confirming that a 10M subset fits on a single laptop. However, extrapolating linearly to the full **125.5M** dataset (`12.46×`) requires **~36.4 GB Peak RSS** (`~44.3 GB` DF RAM) before feature engineering, and **~52.8 GB Peak RSS** (`~64.2 GB` DF RAM) after adding lag/rolling/calendar features and sort buffers—causing OOM crashes on 16–32 GB machines.
3. **Columnar Storage (`[MEASURED]` — Exp 1):** Parquet (Snappy) cuts data disk footprint by **84.68%** (`933.85 MB` CSV → `143.10 MB` Parquet, **6.53× smaller**) and delivers **14.88×** median speedup on full-scan GroupBy (`16.22 s` → `1.09 s`) and **28.57×** median speedup on date-filtered GroupBy (`13.14 s` → `0.46 s`).
4. **Data & Resource Scalability (`[MEASURED]` — Exp 3 & 4):** On 2 workers (4 cores), pipeline runtime scales sub-linearly at **4.38×** for **5.06×** more feature rows (`98.90 s` at 1.90M → `433.41 s` at 9.59M). Scaling workers on a single 4-CPU Docker VM reaches an optimal peak at **2 workers (`432.02 s`, `1.20×` speedup)** vs. 1 worker (`519.51 s`), while 3 workers (`6` virtual cores oversubscribing `4` physical VM CPUs) degrades to **`527.42 s` (`0.985×`)** due to CPU contention and 3-way bridge shuffle overhead.

---

## 1. Problem Statement & Operational 5V Implications (`[MEASURED]`)

Corporación Favorita is one of Ecuador's largest supermarket chains. Under-forecasting leads to stockouts and lost revenue, while over-forecasting causes perishable food waste. We formulate the problem as **Tabular Time-Series Regression**: predicting daily `unit_sales` for each `(store_nbr, item_nbr, date)` tuple.

```mermaid
graph TD
    subgraph 5V["5V Characteristics & Architectural Consequences [MEASURED in 01_eda.ipynb]"]
        V1["Volume: 125,497,040 POS rows (5.00 GB train.csv / 5.17 GB raw dir) -> OOM after 6-table join + FE"]
        V2["Variety: 6 relational tables (33 families, 4,100 items, 54 stores, oil, holidays) -> Multi-key joins"]
        V3["Velocity: 1,688 daily snapshots (2013-01-01 to 2017-08-15) -> Calendar-range Window shuffles"]
        V4["Veracity: 7,795 returns; 21.66M null promotions; 43 null oil days; sparse rows -> Imputation & rangeBetween"]
        V5["Value: Minimize NWRMSLE (1.25x perishable weight) via distributed RF vs. baseline"]
    end
```

### Empirical Dataset & 5V Architecture Drivers (`[MEASURED]` via PySpark & Disk Audit):
- **Volume (`5.17 GB` Decimal / `4.81 GiB` Binary Raw Corpus):** `train.csv` holds **125,497,040 rows × 6 cols** (`4,997,452,288 bytes` ≈ `5.00 GB` / `4.65 GiB`), accompanied by `stores.csv` (`54` rows, `1.4 KB`), `items.csv` (`4,100` rows, `99 KB`), `transactions.csv` (`83,488` rows, `1.5 MB`), `oil.csv` (`1,218` rows, `20 KB`), `holidays_events.csv` (`350` rows, `22 KB`), `test.csv` (`120 MB`), and `sample_submission.csv` (`39 MB`)—totaling **`5,165,759,650 bytes` (`~5.17 GB` decimal / `4.81 GiB`)**. Joining and expanding schema from 6 → 27 columns multiplies RAM footprint more than `10×` over compressed CSV size.
- **Variety (Heterogeneous Schema Fusion):** Combining transactional POS logs with static master tables (`33` families, `22` cities, `5` store formats `A`–`E`, `17` clusters) and daily exogenous series (WTI crude oil prices, transferred/local holidays) expands row width from **6 → 17 → 27 columns**.
- **Velocity & Temporal Continuity:** Daily transactions span **2013-01-01 to 2017-08-15** (`1,688` days), forcing strictly chronological train/test splits and preventing random shuffling that leaks future prices/promotions.
- **Veracity & Sparsity Constraints (Why Simple Rolling Fails):**
  - **7,795** records (`0.006%`) carry `unit_sales < 0` (clamped to `0.0`); **21,657,651** records (`17.257%`) have `onpromotion = NULL` prior to April 2014; **43** weekend/holiday rows lack `dcoilwtico` (forward/back-filled).
  - **Missing-Day Sparsity:** Only positive-activity `(date, store_nbr, item_nbr)` days exist in `train.csv`, so naive row-based lags (`F.lag(col, 7)`) misalign dates and require calendar-indexed `Window.rangeBetween(-k, -k)` over explicit `day_idx`.
- **Value:** Reducing stockouts and spoilage weighted `1.25×` for `perishable` goods under the Kaggle **NWRMSLE** metric.

---

## 2. Dataset & Big Data Justification: Experiment 0 & Post-FE Memory Analysis (`[MEASURED]` + `[ESTIMATED]`, Criteria A1)

Rather than asserting Big Data need purely from raw CSV file size (`5.17 GB`), we quantify **exactly how much RAM and disk space each pipeline stage consumes** using empirical single-node measurements (`[MEASURED]`) combined with explicit schema-aware extrapolation (`[ESTIMATED]`).

### 2.1. Measurement & Extrapolation Methodology
1. **Isolated Subprocess Profiling (`[MEASURED]` — Joined Subset):** [`src/etl/experiment0_bigdata_justification.py`](../src/etl/experiment0_bigdata_justification.py) reads `1%`, `5%`, `10%`, `25%`, `50%`, and `100%` of `favorita_full_subset.parquet` (`100,751` to `10,075,199` rows, `17` cols) into fresh Python subprocesses via `pyarrow.ParquetDataset`, timing: (a) Parquet load, (b) `groupby("store_nbr")` aggregation, and (c) `sort_values(["store_nbr", "item_nbr", "date"]) + rolling(7).mean()`. Memory is logged via `df.memory_usage(deep=True)` (`DF Deep RAM`) and OS `resource.getrusage(RUSAGE_SELF).ru_maxrss` (`Peak OS RSS`), saved in [`experiment0_bigdata_justification.csv`](../src/ml_experiments/results/experiment0_bigdata_justification.csv) and [`experiment0_bigdata_justification.json`](../src/ml_experiments/results/experiment0_bigdata_justification.json).
   - *Measurement nuance:* At `100%` (`10.075M` rows), Pandas `DF Deep RAM` (`3,552.6 MB`) exceeds `Peak OS RSS` (`2,925.1 MB`) because `deep=True` sums per-element Python object headers across string columns (`city`, `state`, `family`, `store_type`, `holiday_type`), whereas OS `ru_maxrss` reflects shared/interned physical memory pages and PyArrow zero-copy buffer reuse.
2. **Direct Post-Feature-Engineering Measurement (`[MEASURED]` — `27` Cols):** Running [`src/ml_experiments/features.py`](../src/ml_experiments/features.py) on the live 3-worker Spark cluster generated `favorita_features.parquet` (**`9,653,492` rows × `27` cols** across `16` Snappy Parquet files after dropping the 28-day burn-in window = `95.81%` row retention). Measuring this artifact directly gives **`210.74 MB`** Parquet data (`212.39 MB` directory), **`4,310.2 MB`** Pandas Deep DF RAM, and **`3,434.0 MB`** load-only Peak OS RSS (`2.77 s` read, before sort or model training copies).
3. **Extrapolation Formulas to Full `125.5M` Dataset (`[ESTIMATED]`):**
   - **Row scale factor (`10.075M → 125.5M`):** $k = 125,497,040 / 10,075,199 = \mathbf{12.456\times}$.
   - **Full Joined (`125.5M × 17 cols`):** Linearly scales 100% Subset `[MEASURED]` disk (`933.85 MB` CSV; `143.10 MB` Parquet), Pandas Deep RAM (`3,552.6 MB × 12.456 = 44,251.3 MB`), and Peak RSS (`2,925.1 MB × 12.456 = 36,435.2 MB`).
   - **Full Post-FE (`~120.25M` rows at `95.8%` retention × `27` cols, scaling factor $k_{\text{fe}} = 120.25\text{M} / 9.653\text{M} = 12.457\times$):**
     - *Conservative Load-Only Floor (scaled from measured `favorita_features.parquet`):* Parquet disk scales to **`~2,625 MiB` (`~2.56 GiB` / `~2.63 GB`)** (`210.74 MiB × 12.457`), Pandas Deep RAM reaches **`~53,691 MiB` (`52.4 GiB`)**, and load-only Peak RSS reaches **`~42,776 MiB` (`41.8 GiB`)** just to materialize the engineered table in memory.
     - *Working-Set with Sort/Shuffle Buffers (`1.45×` model in Exp 0 JSON):* Accounting for the `+10` `float64`/`int32` features (`+45%` schema width factor) and non-in-place sort/window buffers drives working-set estimates to **`~64,164.4 MiB` (`62.7 GiB`) DF Deep RAM / `~52,831.0 MiB` (`51.6 GiB`) Peak OS RSS**.

### 2.2. Pipeline Stage Footprint Progression (`[MEASURED]` vs. `[ESTIMATED]`)

| Pipeline Stage | Columns | 10-Store Subset (`[MEASURED]`) | Full 54-Store `125.5M` Network (`[ESTIMATED]` unless noted) | Single-Node Verdict |
| :--- | :---: | :--- | :--- | :--- |
| **1. Raw `train.csv` (+5 aux CSVs)** | 6 *(train)* | — *(filtered in Spark)* | **`125,497,040`** rows; **`5.00 GB` (`4.65 GiB`)** `train.csv` / **`5.17 GB` (`4.81 GiB`)** raw dir **`[MEASURED]`** | Fits on disk; slow full CSV parse |
| **2. Joined Table (`favorita_full_subset`)** | 17 | **`10,075,199`** rows; **`933.85 MiB`** CSV / **`143.10 MiB`** Parquet; **`3,552.6 MiB`** DF / **`2,925.1 MiB`** Peak RSS **`[MEASURED]`** | `125,497,040` rows; **`~11.4 GiB`** CSV / **`~1.74 GiB`** Parquet; **`~44,251 MiB` (`43.2 GiB`)** DF / **`~36,435 MiB` (`35.6 GiB`)** Peak RSS **`[ESTIMATED]`** | Exceeds 16–32 GB laptop RAM |
| **3. Post-FE Load-Only (`favorita_features`)** | 27 | **`9,653,492`** rows; **`210.74 MiB`** Parquet (`+47.3%`); **`4,310.2 MiB`** DF / **`3,434.0 MiB`** load Peak RSS **`[MEASURED]`** | `~120,250,000` rows; **`~2.56 GiB`** Parquet; **`~53,691 MiB` (`52.4 GiB`)** DF / **`~42,776 MiB` (`41.8 GiB`)** load RSS **`[ESTIMATED]`** | Immediate OOM on load (`>32 GB`) |
| **4. Post-FE + Sort/Window (`1.45×` Exp 0)** | 27 | Included above (`+sort/rolling` on pre-FE: `13.72 s`) | `~120,250,000` rows; **`~64,164 MiB` (`62.7 GiB`)** DF / **`~52,831 MiB` (`51.6 GiB`)** Peak RSS **`[ESTIMATED]`** | OOM crash without out-of-core spill |

### 2.3. Single-Node Pandas Scaling Benchmark (`[MEASURED]` 1%–100% + `[ESTIMATED]` 125.5M)

| Dataset Scale | Row Count | DF Deep RAM (MB) | Peak OS RSS (MB) | Load (s) | GroupBy (s) | Sort+Rolling (s) | Total (s) | Status |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **1% Subset** | 100,751 | 36.9 MB | 360.1 MB | 0.25 s | 0.01 s | 0.56 s | 0.81 s | **`[MEASURED]`** |
| **5% Subset** | 503,759 | 179.0 MB | 418.1 MB | 0.38 s | 0.02 s | 1.52 s | 1.92 s | **`[MEASURED]`** |
| **10% Subset** | 1,007,519 | 355.3 MB | 588.3 MB | 0.19 s | 0.02 s | 1.65 s | 1.86 s | **`[MEASURED]`** |
| **25% Subset** | 2,518,799 | 886.9 MB | 907.9 MB | 0.58 s | 0.04 s | 2.49 s | 3.11 s | **`[MEASURED]`** |
| **50% Subset** | 5,037,599 | 1,776.3 MB | 1,485.6 MB | 0.67 s | 0.23 s | 4.51 s | 5.41 s | **`[MEASURED]`** |
| **100% Subset (Joined)** | **10,075,199** | **3,552.6 MB** | **2,925.1 MB** | **1.70 s** | **0.19 s** | **11.84 s** | **13.72 s** | **`[MEASURED]`** |
| **100% Subset (Post-FE Load)** | **9,653,492** | **4,310.2 MB** | **3,434.0 MB** | **2.77 s** | — | — | — | **`[MEASURED]`** |
| **Full 125.5M (Joined)** | 125,497,040 | ~44,251.3 MB (~43.2 GiB) | ~36,435.2 MB (~35.6 GiB) | ~21.18 s | ~2.37 s | ~147.48 s | ~171.02 s | **`[ESTIMATED]`** |
| **Full 125.5M + FE + Sort** | ~120,250,000 | **~64,164.4 MB (~62.7 GiB)** | **~52,831.0 MB (~51.6 GiB)** | ~21.18 s | ~3.43 s | ~213.85 s | ~247.98 s | **`[ESTIMATED]`** |

### 2.4. Honest Architectural Conclusion: Why Spark Is Still Essential
1. **Transparency on the 10M Subset:** Single-node Pandas **succeeds** on the already-filtered 10.07M joined subset (`2,925.1 MB` Peak OS RSS, `3,552.6 MB` DF deep RAM, `13.72 s`) and even loads the `9.65M` post-FE table (`3,434.0 MB` Peak RSS, `4,310.2 MB` DF RAM). We do *not* falsely claim that 10M rows alone crash a 16 GB laptop in Pandas.
2. **Four Concrete Triggers Requiring Apache Spark:**
   - **Full-Scale ETL (`125.5M` rows):** Before subsetting can even occur, `01_eda.ipynb` and `02_subset_and_join.py` must scan `5.17 GB` of CSV and join 6 tables across `125.5M` rows (`~35.6 GiB` Peak RSS / `~43.2 GiB` Pandas DF RAM `[ESTIMATED]`), exceeding 16–32 GB machines.
   - **Schema Expansion in Feature Engineering (`6 → 17 → 27` cols):** Adding 14 engineered columns (lags, rolling means, calendar flags, `day_idx`, `label`, `weight`) increases on-disk Snappy Parquet by **`+47.3%`** (`143.10 → 210.74 MiB` `[MEASURED]`) and per-row Pandas RAM density by **`+26.6%`** (`369.7 → 468.2 bytes/row`), pushing full-network post-FE RAM to **`~52.4–62.7 GiB` (`~51.6 GiB` Peak RSS `[ESTIMATED]`)**.
   - **Calendar-Range Window Shuffles on Sparse Series:** Computing `lag_7/14/28` and `rolling_mean_7/28` via `Window.rangeBetween` over sparse `(store_nbr, item_nbr, date)` series requires hash-partitioning and external sorting across thousands of store-item keys—handled natively by Spark Exchange + Sort in `32–44 s` on 10M rows without holding all groups simultaneously in heap.
   - **Bounded `1.2 GB` Executor Discipline:** On memory-tight hosts (`~7.2 GB` usable Windows/WSL RAM in Exp 2; `5.784 GiB` Docker VM in Exp 3/4), Pandas/scikit-learn ML pipelines duplicate feature matrices (`VectorAssembler` + tree copies) and OOM alongside OS services, whereas Spark bounded each executor JVM at **`1.2 GB` (`1200m`)** via partitioned execution across all 4 experiments (`Disk Used = 0.0 B` confirmed on Exp 4 Spark UI).

---

## 3. Representative Stratified Subset Selection Strategy (`[MEASURED]`)

Rather than taking a random sample (which breaks daily time-series continuity for lag features), [`src/etl/02_subset_and_join.py`](../src/etl/02_subset_and_join.py) executes a **two-dimensional stratified filter** over the 125.5M rows:

1. **Temporal Filter (`2016-01-01` to `2017-08-15`):** Excludes pre-April 2014 rows where 21.6M `onpromotion` values are `NULL`, capturing ~1.5 years of complete, modern POS behavior.
2. **Stratified Store Filter (10 Representative Stores):** Covers all 5 store types (`A`–`E`) and diverse Ecuadorian cities/clusters:
   - **Type A:** Store 44 (Quito, Cluster 5), Store 52 (Manta, Cluster 11)
   - **Type B:** Store 11 (Cayambe, Cluster 6), Store 31 (Babahoyo, Cluster 10)
   - **Type C:** Store 30 (Guayaquil, Cluster 3), Store 14 (Riobamba, Cluster 7)
   - **Type D:** Store 3 (Quito, Cluster 8), Store 25 (Salinas, Cluster 1)
   - **Type E:** Store 28 (Guayaquil, Cluster 10), Store 43 (Esmeraldas, Cluster 10)

**Measured Output:** **10,075,199 rows** exported to `favorita_full_subset.parquet` (plus a 100k sample for rapid development).

### 3.1. Subset Representativeness (`[MEASURED]` 10 Stores vs. All 54 Stores)

To verify how accurately the 10-store subset represents the full Favorita network, we ran [`src/etl/subset_representativeness.py`](../src/etl/subset_representativeness.py) over all `125,497,040` raw POS records (`train.csv`, `stores.csv`, `items.csv`), persisted in [`src/ml_experiments/results/subset_representativeness.json`](../src/ml_experiments/results/subset_representativeness.json) and [`src/etl/results/subset_representativeness.json`](../src/etl/results/subset_representativeness.json):

| Dimension | 10-Store Subset (`2016–2017`) | All 54 Stores (`2016–2017`) | All 54 Stores (`2013–2017`) |
| :--- | :--- | :--- | :--- |
| **Total Records** | `10,075,199` (`17.1%` of `2016–2017`) | `59,038,132` | `125,497,040` |
| **Store Type Mix (`A / B / C / D / E`)** | `2 / 2 / 2 / 2 / 2` (`20.0%` each) | `9 / 8 / 15 / 18 / 4` (`16.7 / 14.8 / 27.8 / 33.3 / 7.4%`) | `9 / 8 / 15 / 18 / 4` |
| **Clusters & Cities Covered** | `8 / 17` clusters (`47.1%`), `8 / 22` cities (`36.4%`) | `17` clusters, `22` cities | `17` clusters, `22` cities |
| **Unit Sales (`mean ± std`)** | `9.901 ± 25.269` (`+21.0%` vs. 54-store `2016–2017`) | `8.180 ± 26.884` | `8.556 ± 23.527` |
| **Product Coverage (`families / SKUs`)** | `33 / 33` (`100%`), `4,024 / 4,036` SKUs (`99.7%`) | `33`, `4,036` | `33`, `4,036` |
| **Top-5 Family Share (`GROCERY I`, `BEVERAGES`, `CLEANING`, `DAIRY`, `PRODUCE`)** | `35.06% / 15.76% / 12.24% / 7.05% / 7.01%` (`77.12%` total) | `34.85% / 15.65% / 11.90% / 7.20% / 7.57%` (`77.17%` total) | `36.36% / 14.00% / 13.56% / 7.17% / 5.70%` (`76.79%` total) |
| **Perishable Share** | `24.87%` (`-0.87 pp` vs. `2016–2017`) | `25.74%` | `25.26%` |

**Subset Representativeness:** Evaluated over the complete `125,497,040`-row dataset, the 10-store stratified subset (`10,075,199` rows) preserves product taxonomy and basket mix with high fidelity: it retains **100% of product families** (`33/33`), **99.7% of active SKUs** (`4,024/4,036`), nearly identical Top-5 family revenue-line shares (`77.12%` vs. `77.17%` in `2016–2017`), and a closely aligned perishable share (`24.87%` vs. `25.74%` in `2016–2017`, `25.26%` overall). However, the equal-allocation sampling (`2` stores per type `A`–`E`) introduces two structural limitations: (1) **format and geographic skew** — Type `E` (`20.0%` vs. `7.4%`) and Type `A` (`20.0%` vs. `16.7%`) are over-represented relative to Type `D` (`20.0%` vs. `33.3%`) and Type `C` (`20.0%` vs. `27.8%`), while covering `8/17` clusters and `8/22` cities; and (2) **upward volume bias** — because major urban stores (such as Quito Store 44 and Guayaquil Stores 28/30) and Type `A` formats carry higher basket sizes, mean `unit_sales` in the subset is `+21.0%` higher than the 54-store `2016–2017` average (`9.901` vs. `8.180`). Consequently, model accuracy (NWRMSLE) generalizes across product families and perishable dynamics, whereas aggregate volume forecasts or global feature weights should not be extrapolated linearly to un-sampled rural stores without store-type reweighting.

---

## 4. Architecture & Technology Choices

### 4.1. End-to-End Batch Architecture (Scope Discipline)
Our deployed system is a **distributed batch processing and ML pipeline** (`Spark SQL/Window ETL → Snappy Parquet → Spark MLlib`). Because the Favorita dataset comprises static historical daily POS tables (`2013–2017`) rather than live event streams, real-time messaging frameworks (**Apache Kafka**, **Spark Structured Streaming**, **Airflow**) are intentionally **excluded** from the implemented architecture (avoiding unnecessary infrastructure bloat) and reserved for **Section 8.3 (Future Architectural Roadmap)**.

```mermaid
flowchart LR
    RAW["data/raw/*.csv (5.17 GB, 125.5M rows)"] --> ETL["Spark ETL: Filter 10 Stores + 6-Table Join"]
    ETL --> PQ["Snappy Parquet (143.10 MiB subset)"]
    PQ --> FE["Single-Shuffle RangeBetween FE (27 cols, 9.65M rows)"]
    FE --> ML["Spark MLlib (RF / LR / GBT on log1p + weightCol)"]
    subgraph INFRA["Docker Compose Cluster (1 Master + 1..3 Workers @ 1200m JVM + Driver 1g)"]
        ETL
        FE
        ML
    end
```

### 4.2. Technology Choices & Rejected Alternatives

Every layer of the stack was selected against the specific bottlenecks of sparse grocery POS forecasting and bounded host memory, explicitly rejecting alternatives that failed accuracy, scalability, or reproducibility criteria:

| Layer | Chosen Technology | Problem-Specific Justification | Alternatives Considered & Rejected |
| :--- | :--- | :--- | :--- |
| **Compute Engine** | **Apache Spark 3.5.0** (`DataFrame` / `Window`) | Scans & joins `125.5M` raw rows across 6 tables (`5.17 GB` CSV); Catalyst plans 5 sparse calendar-day lags/rolling metrics in **1 hash shuffle** (`Window.rangeBetween`, `143.0 MiB` shuffle) inside **`1.2 GB`** executors with out-of-core execution support. | **Pandas/Polars:** Completes 10M subset (`2.93 GiB` RSS), but hits OOM at `125.5M` post-FE (`~52–63 GiB`) and cannot scale horizontally. **Dask/Ray:** Lacks Catalyst whole-stage codegen, broadcast-join optimization, and unified JVM MLlib tree passes. **Hive/MapReduce:** Materializes intermediate splits to disk on every join/iteration. |
| **Cluster Packaging** | **Docker Compose** (`1` Master, `1..3` Workers, Jupyter) | Enforces strict node-level container limits (`2c / 3G`, `1200m` JVM heap), models real cross-container shuffle over bridge networking (`Exp 4`), and ensures host portability (WSL2 & Apple Silicon) with **0 Python UDFs**. | **Spark `local[*]`:** Masks network/serialization overhead and prevents testing multi-worker scaling (`1w` vs `2w` vs `3w`). **Kubernetes / YARN HA:** Excessive control-plane operational complexity for single-host cluster benchmarking (cloud scaling is addressed via Dataproc in Section 7). |
| **Storage Format** | **Apache Parquet (Snappy)** | Columnar storage prunes unused features among `17 → 27` columns and pushes down date predicates (`2016–2017`, `2017-08` split), cutting disk size by **84.68%** (`933.85 → 143.10 MiB`) and speeding filtered queries **28.57×** (`Exp 1`). | **Raw CSV:** Requires slow text parsing (`16.22 s` vs `1.09 s`) and takes `6.53×` more disk space. **Avro:** Row-oriented, poor analytical column pruning. **ORC:** Less universal PyArrow/Pandas interoperability than Parquet outside Hive-centric stacks. |
| **ML Framework** | **Spark MLlib** (`log1p` + `weightCol`) | Trains directly on partitioned DataFrames without `toPandas()` driver OOM; training MSE on `label = log1p(unit_sales)` with `weightCol = 1.25` (perishables) maps mathematically to **NWRMSLE**. | **scikit-learn:** Single-node RAM limit; cannot hold replicated `float64` design matrices for `9.35M+` rows inside `4.8–5.8 GiB` hosts or scale to `125M`. **XGBoost4J / SynapseML:** Extra native JNI dependencies risk `aarch64`/x86 portability issues across team machines. |
| **3 Evaluated Models** | **Ridge LR, Random Forest, GBT** *(vs. `rolling_mean_7`)* | Spans linear, parallel-bagged, and sequential-boosted bias–variance regimes (`Exp 2`): **Random Forest (`30 trees, depth=10`)** trains all trees in parallel (`21.6 min` Exp 2 / `7.2 min` Exp 4 `2w`, **NWRMSLE `0.5229`**) cleanly beating Ridge LR (`0.5481`, misses non-linear promo/payday rules). | **GBT (`30 iter, depth=6`):** Rejected for production & Exp 3–4 scaling because `+0.45%` accuracy gain (`0.5206`) costs **8.7× longer (`3.1 h`)** across `~180` sequential tree passes and growing RDD lineage. **Deep Learning (LSTM):** Over-parameterized for sparse 1.5-year SKU series dominated by window aggregates (`97.3%` RF importance). |

### 4.3. Deployment Topology & Live Verification (`[MEASURED]` Dec 1, 2026)

Configured in [`docker/docker-compose.yml`](../docker/docker-compose.yml):
- **Spark Master (`apache/spark:3.5.0-python3`):** RPC on port `7077`, Web UI on `8080`.
- **Spark Workers (`1` to `3` nodes):** Container resource limits of `2.0 CPUs` and `3G` RAM (`deploy.resources.limits`), with active JVM executors tuned to **`1200m` (`1.2 GB`)** to fit host RAM.
- **JupyterLab Driver (`jupyter/pyspark-notebook`):** `--driver-memory 1g`, connects to `spark://spark-master:7077`, exposes Spark driver UI on `4040`.
- **Shared Bind Volumes (`./data`, `./src`):** Synchronized with `spark.hadoop.fs.permissions.umask-mode=000` in [`src/ml_experiments/common.py`](../src/ml_experiments/common.py) to prevent cross-container UID permission errors.

Running `Verify_3Workers_SubsetCount` across the 3-worker cluster verified `data/processed/favorita_full_subset.parquet` at **`10,075,199` rows** (`144 MB` total directory on disk). As shown in the Spark Master and Executors UIs below, each worker container is registered with `3.0 GiB` configured capacity (`9.0 GiB` cluster total) while active JVM executors run at **`1200.0 MiB` (`1.2 GB`)** (`540 MiB` Spark Storage Memory, `2` cores per executor):

![Spark UI Executors Tab (3 Active Workers + Driver, 1200 MiB Executor Heap)](images/screenshots/spark_ui_executors.jpg)

![Spark Master Web UI (3 ALIVE Workers, 6 Cores, 3.0 GiB Configured / 1200 MiB Used per Executor)](images/screenshots/spark_master_3workers.jpg)

---

## 5. Scalable Data Engineering & Feature Engineering (`[MEASURED]` Implementation)

### 5.1. Distributed Cleaning & 6-Table Join
- Negative `unit_sales` (returns) clamped to `0.0`; `NULL` `onpromotion` set to `False`.
- `oil.csv` missing weekend prices imputed via `Window.orderBy("date")` forward-fill (`last(..., ignorenulls=True)`).
- `holidays_events.csv` filtered for `transferred == False` or `NULL`.
- Joined across `stores`, `items`, `oil`, `holidays_events`, and `transactions` (`transactions` excluded from ML features to prevent same-day leakage).

### 5.2. Single-Shuffle Calendar Window Feature Engineering
Because `train.csv` omits zero-sales days, `F.lag(col, 7)` would jump back 7 *transactions* rather than 7 *calendar days*. In `src/ml_experiments/features.py`, we convert `date` to integer `day_idx = datediff(date, "2016-01-01")` and use `Window.partitionBy("store_nbr", "item_nbr").orderBy("day_idx")` with calendar-day frames:
- **Lag Features (`rangeBetween(-k, -k)`):** `lag_7`, `lag_14`, `lag_28` (exact calendar lookback on $\log(1 + \text{unit\_sales})$; missing days coalesce to `0.0`).
- **Rolling Features (`rangeBetween(-n, -1)`):** `rolling_mean_7`, `rolling_mean_28` (mean over the previous $n$ calendar days excluding today, dividing `sum` by $n$ so missing zero-sale days are properly averaged as `0.0`).
- **Single-Shuffle Execution:** Sharing the identical partition and sort specification allows Spark Catalyst to plan a **single `Exchange hashpartitioning(store_nbr, item_nbr)`** and local sort for all five window columns (`10,075,199` shuffled records, **`143.0 MiB` Shuffle Write / `143.1 MiB` Shuffle Read** observed in Spark UI SQL DAG & Stages).

![Spark UI SQL DAG — Single-Shuffle Exchange & Window Sort (143.0 MiB Shuffle)](images/spark_ui_exp3_sql_dag.png)
- **Calendar & Payday Features:** `day_of_week`, `day_of_month`, `month`, `is_weekend`, `is_payday` (15th and last day of month).
- **Burn-in & Time-Based Split (`[MEASURED]`):** Dropping the first 28 days yields **9,653,492 rows** in `favorita_features.parquet`:
  - **Train (`2016-01-29` – `2017-07-31`):** **9,354,342 rows**
  - **Test (`2017-08-01` – `2017-08-15`):** **299,150 rows**
- **Metric & Weighting:** Target is $\log(1 + \text{unit\_sales})$ trained with `weightCol` (`1.25` for `perishable == 1`, `1.0` otherwise), directly optimizing Kaggle's **NWRMSLE**.

---

## 6. Experimental Results & Analytical Projections

### 6.1. Experiment 1: Storage Footprint & Query Latency (`[MEASURED]`)

**Hypothesis:** Converting row-oriented uncompressed CSV to columnar Snappy-compressed Parquet will reduce disk footprint by over `75%` and accelerate selective analytical aggregations and date-filtered scans via column pruning, dictionary/RLE encoding, footer schema metadata, and row-group predicate pushdown.

**Setup & Measurement Protocol:** We executed [`src/etl/experiment1_storage_benchmark.py`](../src/etl/experiment1_storage_benchmark.py) live on the 3-worker Spark cluster (`1200m` executor memory, 2 cores/executor, 10,075,199 verified rows). Uncompressed CSV (`favorita_full_subset.csv`, materialized in `43.71 s`) was compared against Snappy-compressed Parquet (`favorita_full_subset.parquet`). Each query ran 3 times with `spark.catalog.clearCache()` between runs; results are saved in [`src/ml_experiments/results/experiment1_storage_benchmark.json`](../src/ml_experiments/results/experiment1_storage_benchmark.json).

![Experiment 1: Storage Footprint & Query Latency [MEASURED]](images/chart1_storage_io.svg)

| Storage Format | Data Size (Total Dir) | Compression | Query A Full Scan (`min` / `median`) | Query B Filtered (`min` / `median`) | Status |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Uncompressed CSV** | `933.85 MB` (`941.15 MB`) | 1.00× (Baseline) | `14.60 s` / **`16.22 s`** | `11.57 s` / **`13.14 s`** | **`[MEASURED]`** |
| **Parquet (Snappy)** | **`143.10 MB`** (`144.22 MB`) | **0.153× (↓ 84.68%)** | `0.99 s` / **`1.09 s` (14.88×)** | `0.41 s` / **`0.46 s` (28.57×)** | **`[MEASURED]`** |

**Measured Insights:**
- **Disk Footprint:** Parquet reduces on-disk storage by **84.68%** (**6.53× smaller** than CSV) via columnar dictionary/RLE encoding + Snappy compression.
- **Query A (Full Scan + GroupBy `store_nbr, family`, 316 groups):** Parquet runs **14.88× faster** (`1.09 s` vs. `16.22 s` median; raw runs `[1.35, 0.99, 1.09]` vs. `[16.22, 14.60, 24.22]`), avoiding CSV text parsing and `inferSchema` double-pass overhead while pruning unused columns.
- **Query B (Filtered Scan `date >= '2017-01-01'` + GroupBy `store_nbr`, 10 groups):** Parquet reaches **28.57× speedup** (`0.46 s` vs. `13.14 s` median; raw runs `[1.01, 0.41, 0.46]` vs. `[16.75, 11.57, 13.14]`) thanks to Parquet row-group min/max **predicate pushdown** and column pruning.
- **Measurement Limitations & Page-Cache Caveat:** Because runs were executed sequentially inside a containerized Linux VM without dropping the host OS page cache between iterations, Run 1 reflects cold/initial disk read (`1.35 s` Query A / `1.01 s` Query B on Parquet) while Runs 2–3 reflect warm OS page cache (`0.99–1.09 s` and `0.41–0.46 s`); we therefore report **median** alongside **min** and all raw runs. Supplementary 3-run `inferSchema` vs. `explicitSchema` validation archived in [`results/experiment1/experiment1_results.json`](../results/experiment1/experiment1_results.json) (Spark UI Stages: `5.8 MiB` filtered Parquet input vs. `941.1 MiB` CSV) confirms `4.62×–9.82×` Read+GroupBy speedups.

---

### 6.2. Experiment 2: Model Accuracy vs. Computational Cost (`[MEASURED]`)

All results below are **directly measured empirical outputs** from [`src/ml_experiments/results/experiment2_full.json`](../src/ml_experiments/results/experiment2_full.json) (single run at `run_at: 2026-11-25T09:57:19` with `seed=42` in [`train_models.py`](../src/ml_experiments/train_models.py), `2` workers × `2` cores = 4 cores, `1200m` executor memory, `16` shuffle partitions, `9,354,342` train rows, `299,150` test rows; Spark UI screenshots from this 3.1-hour GBT run were not archived in the repository).

![Experiment 2: Accuracy vs. Training Time [MEASURED]](images/chart2_model_tradeoff.svg)

| Model Architecture | NWRMSLE (↓) | RMSLE | RMSE (units) | MAE | Train Time (s) | Train Time (min) | Predict Time (s) | Status |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Baseline (`rolling_mean_7`)** | 0.6301 | 0.6315 | **17.82** | 4.468 | 0.0 s | 0.0 min | — | **`[MEASURED]`** |
| **Linear Regression (Ridge, `regParam=0.01`)** | 0.5481 | 0.5484 | 19.23 | 4.412 | 176.39 s | 2.9 min | 8.07 s | **`[MEASURED]`** |
| **Random Forest (`30 trees, depth=10`)** | 0.5229 | 0.5237 | 19.12 | **4.211** | 1,295.33 s | **21.6 min** | 13.49 s | **`[MEASURED]`** |
| **Gradient-Boosted Trees (`30 iter, depth=6`)** | **0.5206** | **0.5213** | 19.03 | 4.219 | 11,211.40 s | **186.8 min (3.1 h)** | 36.72 s | **`[MEASURED]`** |

#### Measured Insights:
1. **Best Accuracy/Cost Compromise:** Random Forest reduces NWRMSLE by **17.0%** vs. baseline and **4.6%** vs. Ridge Linear Regression in 21.6 minutes. GBT improves NWRMSLE by only **0.45%** over Random Forest while taking **8.7× longer** (63.6× slower than LR).
2. **Why GBT Is Slow on Spark:** Random Forest grows all 30 trees in parallel (one distributed `collectAsMap` pass per depth level), whereas GBT is sequential (30 iterations × ~6 levels ≈ 180 sequential passes with split-statistics shuffles and growing uncheckpointed RDD lineage on `1.2 GB` executors; no Spark UI screenshot was archived from the Exp 2 host to verify whether disk spill occurred).
3. **Measured Feature Importances (Random Forest):**
   - `rolling_mean_7`: **45.37%** | `rolling_mean_28`: **24.25%** | `lag_7`: **14.27%** | `lag_14`: **8.88%** | `lag_28`: **4.56%** | `is_weekend`: **0.95%** | `city_idx`: **0.53%**
   - The 5 window features account for **97.3%** of total split importance, directly validating the Window feature stage.
4. **Log-Space Optimization vs. RMSE:** All ML models beat the baseline on NWRMSLE, RMSLE, and MAE, while scoring higher on unit RMSE (19.0–19.2 vs. 17.82) because minimizing squared error in $\log(1+y)$ behaves like a geometric mean and under-predicts rare extreme-volume outliers—appropriate for the competition's NWRMSLE objective.

---

### 6.3. Experiment 3: Data Scalability Benchmark (`[MEASURED]`)

We executed [`src/ml_experiments/run_pipeline.py`](../src/ml_experiments/run_pipeline.py) sequentially via [`scripts/run_experiments_3_and_4.sh`](../scripts/run_experiments_3_and_4.sh) across 2M, 5M, and 10M target rows on a fixed **2-worker** cluster (4 cores, `1200m` executor memory, 16 shuffle partitions). All logs are recorded in [`src/ml_experiments/results/pipeline_runs.csv`](../src/ml_experiments/results/pipeline_runs.csv):

![Experiment 3: Data Scalability & Stage Breakdown [MEASURED]](images/chart3_data_scalability.svg)

| Run Label | Feature Rows | Read (s) | Feature Eng (s) | RF Train (s) | Eval (s) | Total Time (s) | NWRMSLE | RMSE | Status |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `exp3_2M` | 1,895,171 | 4.06 s | 17.63 s | 73.76 s | 3.20 s | **98.90 s** (1.65 min) | 0.52162 | 21.09 | **`[MEASURED]`** |
| `exp3_5M` | 4,776,835 | 3.30 s | 23.91 s | 191.39 s | 2.72 s | **221.49 s** (3.69 min) | 0.52520 | 20.50 | **`[MEASURED]`** |
| `exp3_10M` | 9,590,861 | 3.27 s | 32.26 s | 391.45 s | 6.22 s | **433.41 s** (7.22 min) | **0.52337** | **19.72** | **`[MEASURED]`** |

#### Measured System Insights:
- **Sub-linear / Near-Linear Scalability ($O(N)$):** Increasing feature rows by **5.06×** (1.90M → 9.59M) increased total runtime by only **4.38×** (`98.90 s` → `433.41 s`).
- **Stage Breakdown:** Random Forest training accounts for **74.6% → 90.3%** of total runtime (`73.76 s` → `391.45 s`), whereas Single-Shuffle Window Feature Engineering grew only **1.83×** (`17.63 s` → `32.26 s`) and Parquet reads stayed flat (`3.27–4.06 s`).
- **RMSE Convergence:** Larger multi-store training series lowered unit RMSE consistently (`21.09` → `20.50` → `19.72`).

---

### 6.4. Experiment 4: Horizontal Resource Scaling on Single Host (`[MEASURED]`)

We ran the full 10,075,199-row subset (`9,653,492` feature rows) across 1, 2, and 3 Docker workers (`2`, `4`, and `6` virtual executor cores; `1200m` per executor) on the 4-CPU (`5.784 GiB` RAM) Docker Desktop VM:

![Experiment 4: Horizontal Scaling on Single Docker Host [MEASURED]](images/chart4_resource_scaling.svg)

| Run Label | Workers (Cores) | Exec RAM | Read (s) | FE (s) | RF Train (s) | Eval (s) | Total Time (s) | Speedup | Parallel Eff. | Status |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `exp4_1w` | 1 (`2` cores) | 1.2 GB | 2.58 s | 54.91 s | 455.84 s | 5.89 s | **519.51 s** (8.66 min) | **1.00×** | 100.0% | **`[MEASURED]`** |
| `exp4_2w` | 2 (`4` cores) | 2.4 GB | 3.06 s | 42.09 s | 382.61 s | 4.13 s | **432.02 s** (7.20 min) | **1.20×** ★ | **60.1%** | **`[MEASURED]`** |
| `exp4_3w` | 3 (`6` vCPUs) | 3.6 GB | 3.24 s | 44.27 s | 470.52 s | 9.17 s | **527.42 s** (8.79 min) | **0.985×** | 32.8% | **`[MEASURED]`** |

#### Measured Amdahl's Law & Architectural Analysis (`1w` → `2w` → `3w`)
1. **Optimal Match at 2 Workers (`1.2025×` Speedup, `60.1%` Parallel Efficiency):** Matching 2 workers (`4` cores) to the Docker VM's **4 physical host CPUs** reduced Window FE by **23.3%** (`54.91 s` → `42.09 s`) and RF training by **16.1%** (`455.84 s` → `382.61 s`).
2. **Empirical Amdahl / Karp–Flatt Serial Fraction (`[MEASURED]` vs. Naive `~5%`):**
   - Computing the **Karp–Flatt effective serial fraction ($s_{\text{eff}}$)** from the measured `1w → 2w` speedup ($P = 2$, $S_2 = 519.51 / 432.02 = \mathbf{1.2025\times}$) gives:
     $$s_{\text{eff}}(1\text{W} \to 2\text{W}) = \frac{1/S_2 - 1/P}{1 - 1/P} = \frac{0.83159 - 0.50000}{0.50000} = \mathbf{0.6632\;(66.3\%)}$$
     *(Stage breakdown: Window FE $S_{\text{FE}} = 1.3046\times \Rightarrow s_{\text{eff,FE}} = \mathbf{53.3\%}$; RF Training $S_{\text{RF}} = 1.1914\times \Rightarrow s_{\text{eff,RF}} = \mathbf{67.9\%}$.)*
   - By contrast, strictly serial driver/I/O stages (`Read + Eval`) account for only **`1.63%` (`1w`) → `1.66%` (`2w`) → `2.35%` (`3w`)** of wall time. An idealized `~5%` assumption (which would predict $1.90\times$ at $P=2$) fails here because on a single 4-CPU VM: (a) `1w` already saturates `2/4` physical host CPUs while avoiding cross-container traffic, and (b) `2w` introduces cross-container Docker bridge serialization (`73.4 MiB` remote shuffle read in Spark UI) plus `~30` RF depth-level `collectAsMap()` driver barriers—capping the single-host Amdahl ceiling at $1 / 0.6632 = \mathbf{1.51\times}$.
3. **CPU Oversubscription & Retrograde Scaling at 3 Workers (`0.985×`):** Deploying 3 workers (`6` virtual cores + Master + Driver) onto **4 physical host CPUs** and `5.784 GiB` RAM triggers CPU context-switching and 3-way all-to-all bridge shuffle overhead (`143.1 MiB` across 3 executors), pushing runtime back to `527.42 s` (`S_3 = 0.985×`, outside Amdahl's positive-scaling regime). Achieving near-linear horizontal scaling requires separate physical cluster nodes.

#### Spark UI Visual Verification & Spill Audit (`[MEASURED]` 1, 2, and 3 Workers)
The Spark UI captures below document exact runtime behavior for Window exchange across 1, 2, and 3 workers (`1200m` / `540 MiB` Storage Memory per executor):
- **Shuffle Volume & Coalescing:** Stage `1 → 3` transfers **`143.0–143.1 MiB`** (`10,075,199` records across 16 shuffle partitions, coalesced by AQE to `5` partitions / `151.2 MiB` in `spark_ui_exp3_sql_dag.png`); `2w` transfers `69.7 MiB` local + `73.4 MiB` remote over the Docker bridge.
- **No Observed Disk Spill on Spark UI:** Across `1w`, `2w`, and `3w` **Executors** tabs (`spark_ui_exp4_*_executors.png`) and the `Exchange` DAG node, **`Disk Used = 0.0 B`** and **`remote bytes read to disk = 0.0 B`** on every executor, with minimal GC time (`0.5 s` on `1w`, `1 s` on `2w`, `3 s` on `3w`). Thus, no disk spill is evidenced in the captured Window-shuffle UI runs.

| Configuration | Spark UI Stages (Shuffle Read/Write) | Spark UI Executors / Master |
| :--- | :--- | :--- |
| **1 Worker (2 Cores)** | ![1W Stages](images/spark_ui_exp4_1w_stages.png) | ![1W Master](images/spark_ui_exp4_1w_master.png) |
| **2 Workers (4 Cores)** | ![2W Stages](images/spark_ui_exp4_2w_stages.png) | ![2W Executors](images/spark_ui_exp4_2w_executors.png) |
| **3 Workers (6 vCPUs)** | ![3W Stages](images/spark_ui_exp4_3w_stages.png) | ![3W Executors](images/spark_ui_exp4_3w_executors.png) |

#### Reproducibility Comparison: Exp 2 (`train_models.py`) vs. Exp 4 `2w` (`run_pipeline.py`)
Running the same Random Forest configuration (`numTrees=30`, `maxDepth=10`, `maxBins=64`, `subsamplingRate=0.7`, `seed=42`, `2` workers × `2` cores, `1200m` executor memory) across two team hosts yielded nearly identical accuracy (`NWRMSLE = 0.52294` in Exp 2 vs. **`0.52340`** in Exp 4 `2w`, `Δ = +0.00046` or `0.09%`), while `train_s` differed by **3.39×** (`1,295.33 s` vs. **`382.61 s`**):
1. **Minor Accuracy Variance (`0.52294` vs. `0.52340`, `RMSE 19.12` vs. `19.80`):** `train_models.py` reads pre-materialized `favorita_features.parquet` (`16` sorted files) and persists `train`/`test` separately, whereas `run_pipeline.py` holds in-memory `build_features(raw)` partitions after AQE coalescing (`AQEShuffleRead`) and lazy-filters `train`. Because Spark MLlib `RandomForestRegressor` performs partition-local subsampling (`seed + partitionIndex`) and quantile-binning sketches, differing partition boundaries cause slight deterministic shifts (`0.09%` in NWRMSLE; small RMSE drift from high-volume outliers).
2. **3.39× Runtime Difference (`1,295.33 s` vs. `382.61 s`):** Exp 2 ran on a `~7.2 GB` Windows/WSL2 host (`~4.8 GB` Docker VM cap, x86 CPU) and persisted both `train` (`9.35M` rows) and `test` immediately after `LinearRegression`, whereas Exp 4 `2w` ran in a clean `SparkSession` on an **Apple Silicon Mac (`aarch64`, 16 GB host RAM, `5.784 GiB` Docker VM)** with higher per-core IPC. *(Because no Spark UI screenshot was archived from Exp 2's WSL2 run, disk spill cannot be confirmed as the cause—unlike Exp 4 where `Disk Used = 0.0 B` is verified.)*

---

## 7. Resource & Cost Analysis: Local Cluster vs. Cloud Deployment (Criteria B2)

### 7.1. Measured Resource Allocation & Execution by Worker Count (`[MEASURED]` 10M Subset)

Per [`docker/docker-compose.yml`](../docker/docker-compose.yml), each worker container is capped at **`2` vCPUs / `3 GB` RAM**, while live benchmarks override JVM heap to `--executor-memory 1200m` (`1.2 GB`) and `--driver-memory 1g` (`1.0 GB` in `jupyter-pyspark`) so concurrent containers fit inside host RAM:

| Environment & Configuration | Workers (Total Exec Cores) | Configured Container Cap | Active JVM Heap (Exec + Driver) | Host Physical Envelope | Measured Runtime (RF End-to-End / Train) | Speedup & Status |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| **Local `1` Worker (`exp4_1w`, 10.075M)** | 1 (`2` cores) | `2`c / `3 GB` | `1.2 GB` + `1.0 GB` = **`2.2 GB`** | `4` CPU / `5.784 GiB` VM | **519.51 s (`8.66 min`)** *(FE 54.9s, Train 455.8s)* | `1.00×` baseline **`[MEASURED]`** |
| **Local `2` Workers (`exp4_2w`, 10.075M)** | 2 (`4` cores) | `4`c / `6 GB` | `2.4 GB` + `1.0 GB` = **`3.4 GB`** | `4` CPU / `5.784 GiB` VM | **432.02 s (`7.20 min`)** *(FE 42.1s, Train 382.6s)* | **`1.20×` ★ optimal** **`[MEASURED]`** |
| **Local `2` Workers (`exp2_full`, WSL2 Host)** | 2 (`4` cores) | `4`c / `6 GB` | `2.4 GB` + `1.0 GB` = **`3.4 GB`** | x86 / `~4.8 GB` WSL cap | **RF: `1,295.33 s` (`21.6 min`)**; GBT: **`11,211.40 s` (`3.1 h`)** *(train only)* | x86 / WSL2 host baseline **`[MEASURED]`** |
| **Local `3` Workers (`exp4_3w`, 10.075M)** | 3 (`6` vCPUs) | `6`c / `9 GB` | `3.6 GB` + `1.0 GB` = **`4.6 GB`** | `4` CPU / `5.784 GiB` VM *(oversubscribed)* | **527.42 s (`8.79 min`)** *(FE 44.3s, Train 470.5s)* | `0.985×` *(CPU thrash)* **`[MEASURED]`** |

---

### 7.2. Extrapolation to Full `125.5M` Dataset (`[ESTIMATED]`)

Scaling from the 10-store subset (`10,075,199` raw / `9,653,492` FE rows) to all 54 stores (`125,497,040` raw / `~120,250,000` FE rows, factor **$12.456\times$**) pushes local `1.2 GB` executors into unsustainable runtime and tight heap headroom:
- **Hypothetical Local `2`-Worker (`4`-core) Extrapolation (`[ESTIMATED]`):** Even ignoring non-linear memory-pressure overhead, pure linear scaling from `exp4_2w` yields $432.02\text{ s} \times 12.456 = \mathbf{89.7\text{ min}}$ (`~1.5 h`) on Apple Silicon IPC, or **`~277.6 min` (`~4.6 h`)** scaling from the x86/WSL2 Exp 2 RF baseline (`1,337 s` FE+RF)—while sequential GBT would require **~38.7 hours**.
- **Provisioned Cloud Dataproc Topologies (`us-central1`):**
  1. **10M Validation Cluster (`1 Master + 2 Workers` × `n2-standard-4`, `12 vCPUs`, `48 GiB RAM`, `300 GB pd-balanced`):** Scaling worker cores $4 \to 8$ ($2\times$) without single-host contention at assumed $\eta = 0.75\text{–}0.80$ parallel efficiency yields **`~4.5–4.8 min` compute** (**`~7.0 min` billed** incl. `~2.5 min` cluster startup/teardown).
  2. **125.5M Production Cluster (`1 Master + 8 Workers` × `n2-standard-8`, `72 vCPUs`, `288 GiB RAM`, `1,800 GB pd-balanced`):** `256 GiB` worker RAM holds `~120.25M` post-FE partitions (`~52.4–62.7 GiB` Pandas equiv., Section 2) and Spark MLlib split histograms comfortably in memory:
     - *Fast Compute Bound (scaled from `exp4_2w` `432.02 s`):* $\frac{432.02\text{ s} \times 12.456}{16\times\text{ cores} \times 0.65\text{ eff.}} = \mathbf{8.6\text{ min}}$ compute (**`11.0 min` billed** with `2.4 min` spin-up/teardown).
     - *Conservative Host-Baseline Bound (scaled from `exp2` x86/WSL `~1,337 s` FE+RF at `7×` effective speedup):* $\frac{1,337\text{ s} \times 12.456}{7 \times 60} = \mathbf{39.7\text{ min}}$ (~**`38.5 min` compute** / **`41.0 min` billed** with `2.5 min` spin-up/teardown).

---

### 7.3. Explicit Pricing & Workload Assumptions Table (Accessed `2026-12-02`)

| Parameter / Component | Exact Rate / Assumption | Calculation Basis & Notes | Authoritative Source & Access Date |
| :--- | :--- | :--- | :--- |
| **Compute Engine `n2-standard-4`** (`us-central1`) | **`$0.194236 / node-hr`** | `4` vCPUs, `16 GiB` RAM, Linux On-Demand baseline | [Google Cloud VM Instance Pricing](https://cloud.google.com/compute/vm-instance-pricing) *(accessed `2026-12-02`)* |
| **Compute Engine `n2-standard-8`** (`us-central1`) | **`$0.388472 / node-hr`** | `8` vCPUs, `32 GiB` RAM, Linux On-Demand baseline | [Google Cloud VM Instance Pricing](https://cloud.google.com/compute/vm-instance-pricing) *(accessed `2026-12-02`)* |
| **Dataproc Control Plane Fee** | **`$0.010 / vCPU-hr`** | Applied to **all Master + Worker vCPUs**, per-second billing (1-min min); `$0.04/hr` (`n2-std-4`), `$0.08/hr` (`n2-std-8`) | [Google Cloud Dataproc Pricing](https://cloud.google.com/dataproc/pricing) *(accessed `2026-12-02`)* |
| **Balanced Persistent Disk (`pd-balanced` SSD)** | **`$0.100 / GB-month`** | `us-central1` zonal SSD ≈ `$0.000137 / GB-hr` (`730 hr/mo`); provisioned only while ephemeral cluster lives | [Compute Engine Disk Pricing](https://cloud.google.com/compute/disks-image-pricing) *(accessed `2026-12-02`)* |
| **Cloud Storage (`Standard`, `us-central1`)** | **`$0.022 / GB-month`** | Persistent staging for Parquet datasets & saved ML models (`20 GB` ≈ `$0.44 / mo`; zero same-region egress to Dataproc) | [Google Cloud Storage Pricing](https://cloud.google.com/storage/pricing) *(accessed `2026-12-02`)* |
| **Workload Cadence & Billing Model** | **1 daily batch × 30 days/mo** | Ephemeral clusters spun up on schedule (`+2.4–2.5 min` provisioning overhead/run) and deleted immediately via Dataproc Workflows; Spot/SUD discounts excluded (conservative On-Demand ceiling) | Project ops design |

---

### 7.4. Cloud Spark Cost Summary (`[ESTIMATED]`, On-Demand `us-central1`)

$$\text{Hourly Rate (9 × n2-standard-8 + 1.8 TB SSD)} = 9 \times (\$0.388472 + \$0.080000) + 1{,}800 \times \frac{\$0.100}{730} = \$4.2162 + \$0.2466 = \mathbf{\$4.4628\text{ / hour}}$$

| Deployment Scenario | Cluster Sizing | Hourly Cluster Rate | Billed Duration / Run | Cost / Run | Monthly Cost (`30 runs` + GCS) | Status |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| **Dev 10M Validation (Ephemeral)** | `3 × n2-standard-4` (`12 vCPU, 48 GiB, 300 GB SSD`) | `$0.7438 / hr` | `7.0 min` (`0.1167 hr`) | **`$0.087`** | **`$2.71 / mo`** *(+`$0.11` 5 GB GCS)* | **`[ESTIMATED]`** |
| **Prod 125.5M — Fast IPC Bound (Ephemeral)** | `9 × n2-standard-8` (`72 vCPU, 288 GiB, 1.8 TB SSD`) | `$4.4628 / hr` | `11.0 min` (`0.1833 hr`) | **`$0.818`** | **`$24.99 / mo`** *(+`$0.44` 20 GB GCS)* | **`[ESTIMATED]`** |
| **Prod 125.5M — Conservative Bound (Ephemeral)** | `9 × n2-standard-8` (`72 vCPU, 288 GiB, 1.8 TB SSD`) | `$4.4628 / hr` | `41.0 min` (`0.6833 hr`) | **`$3.050`** | **`$91.93 / mo`** *(+`$0.44` 20 GB GCS)* | **`[ESTIMATED]`** |
| **Prod 125.5M — Always-On 24×7 (Anti-Pattern)** | `9 × n2-standard-8` (`72 vCPU, 288 GiB, 1.8 TB SSD`) | `$4.4628 / hr` | Continuous (`730 hr/mo`) | — | **`$3,258.30 / mo`** *(35×–130× higher)* | **`[ESTIMATED]`** |

> **FinOps Takeaway:** Running full 125.5M-row daily Random Forest retraining on ephemeral auto-terminated **Cloud Dataproc** clusters costs **`$24.99–$91.93 USD / month`** (`$0.82–$3.05 / run`)—eliminating **`97%–99%`** of idle compute waste compared to a persistent 24×7 Spark cluster (`$3,258.30 / month`), with further `60%–70%` reductions available if Worker nodes use Spot VMs.

---

## 8. Hypothetical Business Impact, Limitations & Future Work

### 8.1. Hypothetical Financial Impact Model (`[ESTIMATED]`)
Rather than asserting ungrounded savings, we define an explicit parameter-driven financial model (following Syntetos et al., 2016):
- **Assumptions:** Hypothetical 54-store network with **$1.0B** annual turnover; **30%** perishable share (**$300M**); **2.5%** baseline perishable waste (**$7.5M/yr**); elasticity $\eta = 0.35$ linking forecast error reduction to inventory waste reduction.
- **Measured Accuracy Input:** Transitioning from `rolling_mean_7` baseline (NWRMSLE = 0.6301) to Random Forest (NWRMSLE = 0.5229) is a **`[MEASURED]` 17.0% relative NWRMSLE reduction**.
- **Projected Annual Waste Savings (`[ESTIMATED]`):**
  $$\Delta\text{Savings} = \$300\text{M} \times 0.025 \times (0.170 \times 0.35) \approx \mathbf{\$446,250\text{ USD / year}}$$

### 8.2. Technical Limitations (`[MEASURED]` Observations)
1. **One-Step-Ahead Test Evaluation:** For test dates after `2017-08-07`, `lag_7` and `rolling_mean_7` read actual recorded sales from earlier test days (`2017-08-01`–`07`). A true 15-day-ahead forecast requires lags $\ge 16$ days or recursive prediction.
2. **Recorded-Sales-Only Subset:** Zero-sales `(store, item, date)` rows are omitted from the subset.
3. **Date-Only Holiday Join:** `is_holiday` marks local/regional Ecuadorian holidays uniformly across all 10 stores.
4. **Hardware Memory & Single-Host CPU Constraint (3G Configured vs. 1.2g Actual):** Although [`docker/docker-compose.yml`](../docker/docker-compose.yml) allocates `3G` (`3072 MB`) per worker (`9 GB` across 3 workers), host RAM limits (~7.2 GB host in Exp 2; `5.784 GiB` Docker VM with `4` physical CPUs in Exp 3/4) force active JVM executors to **`1.2 GB` (`1200m`)** via `EXECUTOR_MEMORY=1200m` and cause 3-worker runs (`6` vCPUs) to oversubscribe the 4 physical VM CPUs. GBT also accumulated uncheckpointed RDD lineage across ~180 sequential depth passes (note: no Spark UI screenshot was archived from Exp 2 to verify disk spill, whereas Exp 4 Spark UI captures show `Disk Used = 0.0 B`).
5. **Single-Run Variance in Experiment 2:** Because GBT training required `11,211.40 s` (~3.1 hours) on the resource-constrained host, [`experiment2_full.json`](../src/ml_experiments/results/experiment2_full.json) reflects a **single deterministic run (`seed=42`)** rather than multi-seed/multi-trial averages (`mean ± std`), and lacks archived Spark UI screenshots from that 3.1h GBT execution. Wait-state OS/JVM background variance is therefore unquantified for Exp 2, though cross-run comparisons with Exp 3 (`10M`: `0.52337`) and Exp 4 (`2w`: `0.52340`) on RF confirm stable model accuracy within `0.09%` relative to Exp 2 (`0.52294`).

### 8.3. Future Architectural Roadmap
1. **Multi-Node Cloud Verification:** Re-run Experiment 4 on dedicated Cloud Dataproc nodes to eliminate single-host CPU oversubscription and validate multi-node speedup.
2. **Real-Time Streaming:** Couple **Apache Kafka** POS ingestion with **Spark Structured Streaming** for intraday demand updates.
3. **GBT Checkpointing & Horizon-Safe Lags:** Enable `spark.sparkContext.setCheckpointDir` for GBT and restrict lags to $\ge 16$ days for strict multi-step forecasting.

---

## 9. Conclusion

We designed, deployed, and empirically benchmarked an end-to-end distributed retail demand forecasting pipeline on **Apache Spark 3.5.0** and **Docker**. All five experiments (**Exp 0** Pandas scaling on 1%–100% subset + live post-FE footprint, **Exp 1** CSV vs. Parquet storage/I/O, **Exp 2** model accuracy/cost trade-off, **Exp 3** 2M–10M data scalability, and **Exp 4** 1–3 worker resource scaling) are backed by **`[MEASURED]`** logs in `src/ml_experiments/results/`. Key findings include **84.68% storage savings** and **14.88×–28.57× query speedup** with Snappy Parquet, **Random Forest** (**NWRMSLE = 0.5229**, **21.6 min** Exp 2 / **7.20 min** Exp 4 `2w`) as the optimal MLlib trade-off over GBT (**3.1 h**), sub-linear **$O(N)$ data scaling** (`4.38×` time for `5.06×` rows), and the empirical proof that single-host container scaling peaks at **2 workers (`1.20×`)** when matching physical VM CPUs. Together with transparently labeled **`[ESTIMATED]`** projections for 125.5M Pandas OOM (>51.6 GiB Peak RSS) and Cloud Dataproc costs (`$24.99–$91.93/month` for ephemeral daily batches vs. `$3,258.30/month` 24×7), the project offers a reproducible blueprint for enterprise grocery forecasting.

---

## AI Usage Declaration
In accordance with academic integrity guidelines, generative AI tools (**Anthropic Claude** and **Google Gemini**) were used strictly as productivity assistants within clearly bounded scopes:
- **AI-Assisted Scope:** Drafting Markdown/LaTeX formatting, structuring `scripts/generate_charts.py` (SVG rendering from CSVs), creating `scripts/run_experiments_3_and_4.sh` runner boilerplate, and converting the slide deck from Markdown to `.pptx`.
- **Human-Verified & Team-Executed Scope:** All Spark ETL logic (`01_eda.ipynb`, `02_subset_and_join.py`, `subset_representativeness.py`), calendar-window feature engineering (`features.py`), model training and NWRMSLE evaluation (`train_models.py`), and all live cluster benchmarks (Experiments 0–4) were designed, executed on Docker/Spark, and cross-checked by the team against raw CSV/JSON logs (`src/ml_experiments/results/`, `src/etl/results/`, `results/experiment1/`) and Spark UI screenshots.

---

## References
1. Corporación Favorita Grocery Sales Forecasting. *Kaggle Competition Dataset*, 2017. Available: https://www.kaggle.com/competitions/favorita-grocery-sales-forecasting/data
2. Apache Software Foundation. *Apache Spark 3.5.0 Documentation: Spark SQL, Window Functions, and MLlib*. Available: https://spark.apache.org/docs/3.5.0/
3. Apache Software Foundation. *Apache Parquet Format Specification & Compression*. Available: https://parquet.apache.org/docs/
4. Amdahl, G. M. "Validity of the Single Processor Approach to Achieving Large Scale Computing Capabilities." *AFIPS Conference Proceedings*, vol. 30, 1967, pp. 483–485.
5. Karp, A. H., & Flatt, H. P. "Measuring Parallel Processor Performance." *Communications of the ACM*, vol. 33, no. 5, 1990, pp. 539–543.
6. Zaharia, M., et al. "Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory Cluster Computing." *USENIX NSDI*, 2012.
7. Meng, X., et al. "MLlib: Machine Learning in Apache Spark." *JMLR*, 2016.
8. Armbrust, M., et al. "Spark SQL: Relational Data Processing in Spark." *ACM SIGMOD*, 2015.
9. Syntetos, A. A., et al. "Supply Chain Forecasting: Best Practices & Benchmarking." *Int. J. Production Economics*, 2016.
10. Google Cloud Platform. "Cloud Dataproc Pricing (`$0.010/vCPU-hr`), Compute Engine VM Pricing (`n2-standard-4/8`), Persistent Disk (`pd-balanced`), and Cloud Storage Pricing (`us-central1`)." *Google Cloud Documentation*, accessed December 2, 2026. https://cloud.google.com/dataproc/pricing

---

## Appendix A: Cluster Configuration & Software Versions
- **Container Images & Core Runtime (`docker/docker-compose.yml`):**
  - Master & 3 Workers: `apache/spark:3.5.0-python3` (Spark `3.5.0`, Scala `2.12.18`, OpenJDK `17.0.8.1`; `2.0` CPUs, `3G` deploy limit per worker).
  - Driver / Notebook: `jupyter/pyspark-notebook:latest` (Java 17, Hadoop 3.3, Python 3.10/3.11).
- **Runtime Spark Configuration, Seeds & Splits (`src/ml_experiments/common.py`):**
  - `spark.executor.memory=1200m`, `spark.driver.memory=1g` (overridden via env vars during Exp 1–4; `2g` optional on 16 GB ETL runs).
  - `spark.executor.cores=2`, `spark.sql.shuffle.partitions=16`, `spark.hadoop.fs.permissions.umask-mode=000`.
  - Deterministic seeds & hyperparameters: `seed=42` (`02_subset_and_join.py` 100k sample, `make_dev_sample.py`, RF/GBT `subsamplingRate=0.7`, `maxBins=64`); `seed=7` (`run_pipeline.py` Exp 3 `sample_series`).
  - Chronological split boundaries: burn-in `< 2016-01-29`; Train `2016-01-29` – `2017-07-31` (`9,354,342` rows); Test `2017-08-01` – `2017-08-15` (`299,150` rows).

## Appendix B: Execution Logs & Spark UI Evidence
All raw `[MEASURED]` outputs are committed under `src/ml_experiments/results/` (with supplementary ETL/Exp 0/Exp 1 captures under `src/etl/results/` and `results/experiment1/`):
- `experiment0_bigdata_justification.csv/.json` — Pandas 1%–100% RAM/time profiling + 125.5M extrapolation.
- `experiment1_storage_benchmark.csv/.json` (and `results/experiment1/experiment1_results.json`) — CSV vs. Snappy Parquet disk footprint & 3-run query latencies.
- `experiment2_full.csv/.json` — Baseline, Ridge LR, Random Forest, and GBT evaluation (`9,354,342` train / `299,150` test).
- `pipeline_runs.csv` & `pipeline_exp{3_2M,3_5M,3_10M,4_1w,4_2w,4_3w}.json` — Timestamped Exp 3 & 4 runs.
- `subset_representativeness.json` — Full 54-store vs. 10-store comparison (`src/etl/subset_representativeness.py`).
- `docs/images/spark_ui_exp*.png`, `docs/images/screenshots/*.jpg`, and `results/experiment1/screenshots/*.png` — Spark Master, Executors (`Disk Used = 0.0 B`), Stages, and SQL DAG captures.

## Appendix C: Step-by-Step Reproducibility Guide
Full commands are documented in `README.md` at the repository root:
1. Place Kaggle CSVs in `data/raw/` and start cluster: `cd docker && docker compose up -d`.
2. Run ETL (`02_subset_and_join.py`) and optional representativeness check (`subset_representativeness.py`) → `data/processed/favorita_full_subset.parquet` (`10,075,199` rows).
3. Run Exp 1 (`experiment1_storage_benchmark.py`) and Exp 0 (`experiment0_bigdata_justification.py`).
4. Run Feature Engineering (`features.py`) and Exp 2 (`train_models.py`) with `EXECUTOR_MEMORY=1200m DRIVER_MEMORY=1g`.
5. Run Exp 3 & 4: `./scripts/run_experiments_3_and_4.sh`.
6. Regenerate SVG charts: `python3 scripts/generate_charts.py`.
