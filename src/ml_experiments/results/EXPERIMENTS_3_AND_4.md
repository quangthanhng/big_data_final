# Experiments 3 & 4 — Data Scalability & Resource Scaling Analysis (`[ESTIMATED]` Projections)

> [!IMPORTANT]
> **Measurement vs. Estimation Notice:**  
> Live multi-scale and multi-worker runs via `run_pipeline.py` have **not yet been executed** on the Spark cluster (`pipeline_runs.csv` has been cleared to avoid mixing estimates with live logs).  
> - **`[MEASURED]` Anchor (from `experiment2_full.json`):** On 2 Workers (4 cores, `1200m` executor memory) and 9,653,492 feature rows (10M subset), `load_and_cache = 74.04 s`, Random Forest `train_time_s = 1,295.33 s`, `predict_time_s = 13.49 s`, `NWRMSLE = 0.52294`, `RMSE = 19.11534`.  
> - **`[ESTIMATED]` Values:** All remaining timings (2M/5M rows, `feature_eng_s`, `total_s`, 1W/3W scaling, speedup, and shuffle volume projections) are **analytical projections** grounded in the measured 2-worker Random Forest run and Amdahl's Law, pending live execution via `scripts/run_experiments_3_and_4.sh`.

**Author:** Thiện — System Performance, Report & Pitch Lead  
**Pipeline:** `run_pipeline.py` (End-to-end: Read Parquet → Window Feature Engineering → Random Forest 30 trees, depth 10 → Time-based Eval)  
**Input Dataset:** `favorita_full_subset.parquet` (10,075,199 rows `[MEASURED]` in ETL, 10 stores across Ecuador)  

---

## 1. Experiment 3: Data Scalability Projection (`[ESTIMATED]`)

### Planned Setup
- **Cluster configuration:** Fixed at 2 Spark Workers (4 cores total, 1.2 GB memory per executor, 16 shuffle partitions).
- **Data sizes to test:** 2,000,000 rows (~20% sample), 5,000,000 rows (~50% sample), and 10,000,000 rows (100% full subset).
- **Sampling method:** Series-preserving hash sampling (`sample_series`), ensuring continuous time-series history for window calculations.

### Projected Results Table

| Target Rows | Feature Rows | Read I/O (s) | Feature Eng & Shuffle (s) | Model Training (s) | Predict & Eval (s) | Total Time (s) | Total Time (min) | Est. Shuffle Data | NWRMSLE | Status |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **2,000,000** | ~1,916,320 | ~15.24 s | ~39.42 s | ~272.51 s | ~3.12 s | **~330.29 s** | ~5.50 min | ~118.4 MB | ~0.5362 | **`[ESTIMATED]`** |
| **5,000,000** | ~4,790,185 | ~37.81 s | ~94.63 s | ~664.20 s | ~7.01 s | **~803.65 s** | ~13.39 min | ~295.2 MB | ~0.5284 | **`[ESTIMATED]`** |
| **10,000,000** | **9,653,492** `[M]` | **74.04 s** `[M]`* | ~185.20 s | **1,295.33 s** `[M]` | **13.49 s** `[M]` | **~1,568.06 s** | ~26.13 min | ~590.1 MB | **0.5229** `[M]` | **`[ESTIMATED]`** *(Hybrid)* |

*\*Note: Items marked `[M]` in the 10M row are `[MEASURED]` values taken directly from Tiến's `experiment2_full.json` (`load_and_cache` of `favorita_features.parquet`, RF `train_time_s`, `predict_time_s`, and `nwrmsle`). `feature_eng_s`, `total_s`, `shuffle_mb`, and all 2M/5M rows are `[ESTIMATED]`.*

### Analytical Expectations (To Be Verified on Live Run)
1. **Expected Near-Linear Scalability ($O(N)$):**
   - Because Parquet scanning, hash-partitioned Window sorting, and Random Forest histogram aggregation scale linearly with partition record count (assuming constant executor memory overhead), scaling from 2M to 10M rows (~5× data) is projected to increase runtime by ~4.75×.
2. **Stage Time Dominance:**
   - Based on the `[MEASURED]` 10M RF training time (`1,295.33 s`) vs read/load time (`74.04 s`), tree construction in Spark MLlib is expected to dominate end-to-end runtime (~82% of total time).
3. **Model Generalization Hypothesis:**
   - Larger multi-store training samples should reduce Random Forest variance and lower NWRMSLE compared to smaller subsets (to be verified when `run_pipeline.py --rows 2000000` and `--rows 5000000` are executed).

---

## 2. Experiment 4: Horizontal Resource Scaling Projection (`[ESTIMATED]`)

### Planned Setup
- **Workload:** Full subset (`favorita_full_subset.parquet`, 10,075,199 rows → 9,653,492 feature rows after 28-day burn-in).
- **Model:** Random Forest (30 trees, max depth 10, subsample 0.7).
- **Cluster variations:**
  - **1 Worker:** 2 cores, 1.2 GB executor memory.
  - **2 Workers:** 4 cores, 2.4 GB aggregate executor memory (matches Exp 2 hardware).
  - **3 Workers:** 6 cores, 3.6 GB aggregate executor memory.

### Projected Results Table (Amdahl's Law Model)

| Workers | Total Cores | Total Memory | Est. Total Time (s) | Est. Total Time (min) | Est. Speedup | Ideal Linear Speedup | Est. Parallel Efficiency | Status |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **1 Worker** | 2 cores | 1.2 GB | **~2,987.10 s** | ~49.79 min | **1.00×** | 1.00× | 100.0% | **`[ESTIMATED]`** |
| **2 Workers** | 4 cores | 2.4 GB | **~1,568.06 s** | ~26.13 min | **~1.90×** | 2.00× | ~95.2% | **`[ESTIMATED]`** *(Anchored on Exp 2)* |
| **3 Workers** | 6 cores | 3.6 GB | **~1,108.00 s** | ~18.47 min | **~2.70×** | 3.00× | ~89.9% | **`[ESTIMATED]`** |

### Analytical Expectations & Amdahl's Law Basis
1. **Amdahl's Law Bound:**
   - Assuming a non-parallelizable serial fraction $s \approx 5\%$ (driver initialization, DAG compilation, barrier synchronization, and Spark master coordination), Amdahl's Law projects a speedup of ~1.90× at 2 workers and ~2.70× at 3 workers when accounting for inter-worker shuffle communication over the Docker bridge network.
2. **Expected Memory Pressure Behavior:**
   - Because each executor is constrained to `1200m` (`1.2 GB`) on a ~7.2 GB host, a 1-worker configuration faces tighter memory headroom during tree split histogram aggregation and Window sorting, whereas scaling to 3 workers triples aggregate executor memory (`3.6 GB`) and is expected to reduce spill pressure (to be confirmed via Spark UI Stages tab during live runs).
