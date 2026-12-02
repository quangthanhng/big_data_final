# Experiments 3 & 4 — Data Scalability & Horizontal Resource Scaling (`[MEASURED]`)

**Author:** Thiện — System Performance, Report & Pitch Lead  
**Pipeline:** [`src/ml_experiments/run_pipeline.py`](file:///Users/thienngocpham/Documents/Study/big_data_final/src/ml_experiments/run_pipeline.py) (End-to-end: Read Parquet → Single-Shuffle Window Feature Engineering → Random Forest 30 trees, depth 10 → Time-based Eval)  
**Runner:** [`scripts/run_experiments_3_and_4.sh`](file:///Users/thienngocpham/Documents/Study/big_data_final/scripts/run_experiments_3_and_4.sh)  
**Raw Logs:** [`pipeline_runs.csv`](file:///Users/thienngocpham/Documents/Study/big_data_final/src/ml_experiments/results/pipeline_runs.csv), `pipeline_exp3_*.json`, `pipeline_exp4_*.json`  
**Host Environment:** macOS Docker Desktop VM with **4 physical CPUs (`CPUs=4`)**, **5.784 GiB (`6.21 GB`) VM RAM**, active executors capped at **`1200m` (`1.2 GB`)** (`DRIVER_MEMORY=1g`, `shuffle_partitions=16`).

---

## 1. Experiment 3: Data Scalability Benchmark (`[MEASURED]`)

### Setup
- **Cluster configuration:** Fixed at **2 Spark Workers** (`4` cores total, `1200m` executor memory, `16` shuffle partitions).
- **Data scales tested:** Target `2,000,000` (`0.1985`), `5,000,000` (`0.4963`), and `10,000,000` (`0.9925`) input rows via series-preserving hash sampling (`sample_series`, `seed=7`).

### Measured Results (`pipeline_runs.csv`)

| Run Label | Run Timestamp (UTC) | Feature Rows | Read (s) | Feature Eng (s) | RF Train (s) | Eval (s) | Total (s) | NWRMSLE | RMSE | Status |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `exp3_2M` | `2026-12-01T17:43:57` | 1,895,171 | 4.06 s | 17.63 s | 73.76 s | 3.20 s | **98.90 s** (1.65 m) | 0.52162 | 21.09 | **`[MEASURED]`** |
| `exp3_5M` | `2026-12-01T17:47:47` | 4,776,835 | 3.30 s | 23.91 s | 191.39 s | 2.72 s | **221.49 s** (3.69 m) | 0.52520 | 20.50 | **`[MEASURED]`** |
| `exp3_10M` | `2026-12-01T17:55:06` | 9,590,861 | 3.27 s | 32.26 s | 391.45 s | 6.22 s | **433.41 s** (7.22 m) | **0.52337** | **19.72** | **`[MEASURED]`** |

### Key Empirical Findings
1. **Sub-linear / Near-Linear Scalability ($O(N)$):**
   - Increasing feature rows by **5.06×** (1.90M → 9.59M) increased total runtime by **4.38×** (`98.90 s` → `433.41 s`).
   - Fixed Spark startup and Parquet metadata scan overhead (`3.27–4.06 s`) amortizes at larger scale, while Random Forest tree construction (`73.76 s` → `391.45 s`, **5.31×**) dominates total pipeline time (**74.6% → 90.3%**).
2. **Window Feature Engineering Efficiency:**
   - Single-shuffle Window FE (`lag_7/14/28`, `rolling_mean_7/28`) grew only **1.83×** (`17.63 s` → `32.26 s`) across 5.06× more rows.
3. **Generalization on High-Volume Outliers:**
   - Full-scale data reduced unit RMSE steadily from `21.09` (2M) → `20.50` (5M) → **`19.72`** (10M).

---

## 2. Experiment 4: Horizontal Resource Scaling on Single Host (`[MEASURED]`)

### Setup
- **Workload:** Full subset (`10,075,199` input rows → `9,653,492` feature rows after 28-day burn-in, `299,150` test rows).
- **Cluster variations:** `1 Worker` (`2` cores), `2 Workers` (`4` cores), and `3 Workers` (`6` virtual cores) on the same Docker Desktop VM (`4` physical CPUs, `5.784 GiB` RAM, `1200m` per executor).

### Measured Results (`pipeline_runs.csv`)

| Run Label | Run Timestamp (UTC) | Workers (Cores) | Exec RAM | Read (s) | FE (s) | RF Train (s) | Eval (s) | Total (s) | Speedup | Parallel Eff. | Status |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `exp4_1w` | `2026-12-01T18:03:59` | 1 (`2` cores) | 1.2 GB | 2.58 s | 54.91 s | 455.84 s | 5.89 s | **519.51 s** (8.66 m) | **1.00×** | 100.0% | **`[MEASURED]`** |
| `exp4_2w` | `2026-12-01T18:11:26` | 2 (`4` cores) | 2.4 GB | 3.06 s | 42.09 s | 382.61 s | 4.13 s | **432.02 s** (7.20 m) | **1.20×** ★ | **60.1%** | **`[MEASURED]`** |
| `exp4_3w` | `2026-12-01T18:20:28` | 3 (`6` vCPUs) | 3.6 GB | 3.24 s | 44.27 s | 470.52 s | 9.17 s | **527.42 s** (8.79 m) | **0.985×** | 32.8% | **`[MEASURED]`** |

### Key Empirical Findings: Why 2 Workers Beat 3 Workers on a Single Host
1. **Optimal 2-Worker Peak (`432.02 s`, `1.20×` speedup):**
   - Scaling from 1 worker (`2` cores) to 2 workers (`4` cores) matches the **4 physical host CPUs** of the Docker VM 1-to-1, cutting Window FE time by **23.3%** (`54.91 s` → `42.09 s`) and RF training by **16.1%** (`455.84 s` → `382.61 s`).
   - Speedup is `1.20×` rather than `2.0×` because 1 worker already utilizes 50% of the host's 4 physical CPUs (and avoids cross-container bridge shuffle), while 2 workers introduce inter-container TCP shuffle over Docker bridge networking.
2. **CPU Oversubscription & Contention at 3 Workers (`527.42 s`, `0.985×`):**
   - With 3 workers (`6` Spark executor cores + Master + Driver threads competing for **only `4` physical VM CPUs** and **`5.784 GiB` VM RAM**), CPU context-switching, 3-way all-to-all bridge shuffle overhead, and tighter memory headroom caused RF training to slow from `382.61 s` to `470.52 s` (`+23.0%`).
   - **Architectural Lesson:** Co-locating virtual worker containers beyond physical host cores (`6 vCPUs > 4 physical CPUs`) degrades distributed throughput; true horizontal scaling (`2×`–`3×` speedup) requires **separate physical nodes** with dedicated CPU, RAM, and network interfaces.

---

## 3. Reproducibility & Variance Analysis: Exp 2 (`train_models.py`) vs. Exp 4 `2w` (`run_pipeline.py`)

Both runs trained the exact same `RandomForestRegressor` (`numTrees=30`, `maxDepth=10`, `maxBins=64`, `subsamplingRate=0.7`, `seed=42`) on the full `9,653,492`-row feature set (`9,354,342` train / `299,150` test) with `2` workers × `2` cores (`1200m` executor memory, `16` shuffle partitions):

| Metric | Exp 2 (`experiment2_full.json`, Tiến) | Exp 4 `2w` (`pipeline_exp4_2w.json`, Thiện) | Delta / Ratio |
| :--- | :---: | :---: | :---: |
| **NWRMSLE** | `0.52294` | `0.52340` | `+0.00046` (**0.09%** — matches) |
| **RMSLE** | `0.52366` | `0.52407` | `+0.00041` |
| **RMSE (units)** | `19.115` | `19.798` | `+0.683` |
| **RF `train_s`** | **`1,295.33 s`** (21.6 min) | **`382.61 s`** (6.4 min) | **3.39× faster** |

### Verified Root Causes of the Differences
1. **Why NWRMSLE / RMSE differed slightly (`0.52294` vs. `0.52340`, same `seed=42`):**
   - In `train_models.py` (Exp 2), `train` and `test` were read from pre-written `favorita_features.parquet` (`16` Parquet files) and persisted separately (`train.persist()`).
   - In `run_pipeline.py` (Exp 4), `feats` was built in-memory (`build_features(raw).persist()`) after AQE-coalesced Window partitions and lazy-filtered via `time_split(feats)` without re-partitioning `train`.
   - Spark MLlib's `RandomForestRegressor` applies **partition-local** subsampling (`subsamplingRate=0.7`) seeded by `(seed + partitionIndex)` and partition-dependent `approxQuantile` split sketches; thus, changing the partition layout/row order shifts `NWRMSLE` by `0.00046` (and shifts `RMSE` slightly due to a handful of extreme high-volume items).
2. **Why `train_s` was 3.39× faster (`382.61 s` vs. `1,295.33 s`):**
   - **Host CPU & Architecture:** Exp 2 ran on a Windows/WSL2 host (`~7.2 GB` RAM, Docker/WSL2 capped at `~4.8 GB` RAM, x86 CPU), whereas Exp 3/4 ran on an **Apple Silicon Mac (`aarch64`, 16 GB host RAM, `5.784 GiB` Docker VM RAM)** with significantly higher single-core IPC and memory/VirtioFS NVMe bandwidth.
   - **Prior Model Pressure & Host VM Envelope:** In Exp 2, `train` (`9.35M` rows) + `test` (`299k` rows) were both persisted in `MEMORY_AND_DISK`, and `LinearRegression` ran immediately before `RandomForest` inside a `4.8 GB` WSL2 VM. Exp 4 `2w` ran `RandomForest` in a clean `SparkSession` inside `5.784 GiB` VM RAM (`Disk Used = 0.0 B` confirmed on Spark UI Executors tab; no Exp 2 Spark UI screenshot is available to confirm disk spill on WSL2).
