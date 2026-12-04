# Experiment 1 — Storage Footprint & Read I/O Benchmark (CSV vs. Parquet)

**Author:** Thành — Data & Infrastructure Engineer  
**Script:** `src/etl/experiment1_storage_benchmark.py` (`--skip-export --runs 3`)  
**Run Timestamp:** `2026-12-03T14:53:14`  
**Raw Outputs:** `experiment1_results.json`, `experiment1_summary.csv`

## Setup & Measurement Protocol
- **Dataset:** `favorita_full_subset.parquet` (**10,075,199 rows**, 17 columns, 10 part files, 2016-01-01 → 2017-08-15, 10 representative stores).
- **Cluster:** 1 Spark Master + **3 Spark Workers** (2 cores & 2 GB executor memory each → **6 total cores**, `spark.sql.shuffle.partitions=16`).
- **Repetitions & Page-Cache Note:** Each format/workload was executed **3 consecutive times**; tables report the **median** (with **min** and all individual runs stored in `experiment1_results.json`). Runs share the container Linux VM without dropping host OS page cache (Run 1 = cold/initial read; Runs 2–3 = warm page cache).

## Results (Measured — Median of 3 Runs)

| Metric | Raw CSV (`inferSchema`) | Raw CSV (`explicitSchema`) | Parquet (Snappy) | Speedup vs CSV (explicit) | Speedup vs CSV (infer) |
|---|---:|---:|---:|---:|---:|
| **Disk Footprint (MiB)** | 933.85 MiB | 933.85 MiB | **143.10 MiB** | **↓ 84.68% (0.153×)** | **↓ 84.68% (0.153×)** |
| **Read + Count Median (s)** *(min)* | 10.31 s *(7.06 s)* | 1.83 s *(1.49 s)* | **0.43 s** *(0.36 s)* | **4.26×** | **23.98×** |
| **GroupBy Agg Median (s)** *(min)* | 12.02 s *(9.53 s)* | 7.85 s *(6.21 s)* | **1.59 s** *(1.41 s)* | **4.94×** | **7.56×** |
| **Filtered Pushdown Median (s)** *(min)* | 21.60 s *(9.60 s)* | 6.66 s *(6.40 s)* | **1.04 s** *(0.76 s)* | **6.40×** | **20.77×** |
| **Total Read + GroupBy Median (s)** *(min)* | 19.84 s *(19.08 s)* | 9.34 s *(8.57 s)* | **2.02 s** *(1.77 s)* | **4.62×** | **9.82×** |

### Individual Run Breakdown (s)
- **CSV (`inferSchema`):** Read+GroupBy = `[19.84, 19.08, 78.78]` (median `19.84 s`).
- **CSV (`explicitSchema`):** Read+GroupBy = `[8.57, 9.86, 9.34]` (median `9.34 s`).
- **Parquet (Snappy):** Read+GroupBy = `[13.40, 2.02, 1.77]` (median `2.02 s`).
