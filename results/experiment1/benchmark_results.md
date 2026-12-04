# Experiment 1 — Storage Footprint & Read I/O Benchmark (CSV vs. Parquet)

**Author:** Thành — Data & Infrastructure Engineer  
**Script:** `src/etl/experiment1_storage_benchmark.py` (`--skip-export --runs 3`)  
**Run Timestamp:** `2026-12-03T14:53:14`  
**Raw Outputs:** `experiment1_results.json`, `experiment1_summary.csv`  
**Spark UI Screenshots:** `results/experiment1/screenshots/spark_master_8080.png`, `spark_driver_4040_jobs.png`, `spark_driver_4040_stages.png`

## Setup & Measurement Protocol
- **Dataset:** `favorita_full_subset.parquet` (**10,075,199 rows**, 17 columns, 10 part files, 2016-01-01 → 2017-08-15, 10 representative stores).
- **Cluster:** 1 Spark Master + **3 Spark Workers** (2 cores & 2 GB executor memory each → **6 total cores**, `spark.sql.shuffle.partitions=16`).
- **Comparison:** Uncompressed CSV (10 part files) vs. Snappy-compressed Parquet (10 part files).
- **Repetitions & Page-Cache Note:** Each format/workload was executed **3 consecutive times**. Summary tables report the **median** (with **min** and all 3 individual runs recorded in `experiment1_results.json`). Because runs were executed inside a containerized Linux VM without dropping the host OS page cache between iterations, Run 1 reflects cold/initial read while Runs 2–3 reflect warm page cache.
- **Workloads Tested:**
  1. **Read + Full Count:** Reading the dataset and computing `count()`. Tested CSV both with `inferSchema=True` and with explicit schema.
  2. **Analytical GroupBy:** `groupBy("store_nbr", "family").agg(sum("unit_sales"), avg("unit_sales"), count("*")).orderBy(desc("total_sales")).collect()` (tests **column pruning**: reading 3 of 17 columns).
  3. **Filtered Pushdown Query:** `filter((date >= "2017-01-01") & (store_type == "A"))` + `groupBy("store_nbr", "family")` (tests **predicate pushdown** + column pruning).

## Results (Measured — Median of 3 Runs)

| Metric | Raw CSV (`inferSchema`) | Raw CSV (`explicitSchema`) | Parquet (Snappy) | Speedup vs CSV (explicit) | Speedup vs CSV (infer) |
|---|---:|---:|---:|---:|---:|
| **Disk Footprint (MiB)** | 933.85 MiB | 933.85 MiB | **143.10 MiB** | **↓ 84.68% (0.153×)** | **↓ 84.68% (0.153×)** |
| **Read + Count Median (s)** *(min)* | 10.31 s *(7.06 s)* | 1.83 s *(1.49 s)* | **0.43 s** *(0.36 s)* | **4.26×** | **23.98×** |
| **GroupBy Agg Median (s)** *(min)* | 12.02 s *(9.53 s)* | 7.85 s *(6.21 s)* | **1.59 s** *(1.41 s)* | **4.94×** | **7.56×** |
| **Filtered Pushdown Median (s)** *(min)* | 21.60 s *(9.60 s)* | 6.66 s *(6.40 s)* | **1.04 s** *(0.76 s)* | **6.40×** | **20.77×** |
| **Total Read + GroupBy Median (s)** *(min)* | 19.84 s *(19.08 s)* | 9.34 s *(8.57 s)* | **2.02 s** *(1.77 s)* | **4.62×** | **9.82×** |

### Individual Run Breakdown (s)
- **CSV (`inferSchema`):** Read+GroupBy = `[19.84, 19.08, 78.78]` (Run 3 experienced a transient GC/I/O spike; median `19.84 s` filters out this outlier).
- **CSV (`explicitSchema`):** Read+GroupBy = `[8.57, 9.86, 9.34]` (median `9.34 s`).
- **Parquet (Snappy):** Read+GroupBy = `[13.40, 2.02, 1.77]` (Run 1 cold read `13.40 s`; Runs 2–3 warm cache `2.02 s`, `1.77 s`; median `2.02 s`).

## Key Technical Observations
1. **84.68% Storage Reduction (933.85 MiB → 143.10 MiB):**
   Parquet achieves a **6.53×** disk reduction over uncompressed CSV (`du -sh`: `941M` vs `144M`) via columnar storage, dictionary + RLE encoding on repetitive categorical columns (`family`, `city`, `store_type`, `holiday_type`), and Snappy compression.
2. **Columnar Pruning & Predicate Pushdown Verified on Spark UI:**
   Spark UI Stages (`spark_driver_4040_stages.png`) directly shows CSV scanning **941.1 MiB** of input per query versus only **5.8 MiB** read for the filtered Parquet query, yielding a **4.62×** median Read+GroupBy speedup over explicit-schema CSV (`9.34 s → 2.02 s`), **6.40×** on filtered pushdown queries (`6.66 s → 1.04 s`), and **9.82×** over `inferSchema=True` CSV (`19.84 s → 2.02 s`).
