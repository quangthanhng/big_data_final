# Experiment 1 — Storage Footprint & Read I/O Benchmark (CSV vs. Parquet)

**Author:** Thành — Data & Infrastructure Engineer  
**Script:** `src/etl/experiment1_storage_benchmark.py`  
**Raw Outputs:** `experiment1_results.json`, `experiment1_summary.csv`

## Setup
- **Dataset:** `favorita_full_subset.parquet` (**10,075,199 rows**, 17 columns, 10 partitions, 2016-01-01 → 2017-08-15, 10 representative stores).
- **Cluster:** 1 Spark Master + **3 Spark Workers** (2 cores & 2 GB executor memory each → **6 total cores**).
- **Comparison:** Uncompressed CSV (10 part files) vs. Snappy-compressed Parquet (10 part files).
- **Workloads Tested:**
  1. **Read + Full Count:** Reading the dataset and computing `count()`. Tested CSV both with `inferSchema=True` (typical exploratory load) and with explicit schema (fair schema-less-penalty baseline).
  2. **Analytical GroupBy:** `groupBy("store_nbr", "family").agg(sum("unit_sales"), avg("unit_sales"), count("*")).orderBy(desc("total_sales")).collect()` (tests **column pruning**: reading 3 of 17 columns).
  3. **Filtered Pushdown Query:** `filter((date >= "2017-01-01") & (store_type == "A"))` + `groupBy("store_nbr", "family")` (tests **predicate pushdown** + column pruning).

## Results

| Metric | Raw CSV (`inferSchema`) | Raw CSV (`explicitSchema`) | Parquet (Snappy) | Speedup vs CSV (explicit) | Speedup vs CSV (infer) |
|---|---:|---:|---:|---:|---:|
| **Disk Footprint (MiB)** | 933.85 MiB | 933.85 MiB | **143.10 MiB** | **↓ 84.68% (0.153×)** | **↓ 84.68% (0.153×)** |
| **Read + Count (s)** | 10.30 s | 1.30 s | **0.49 s** | **2.65×** | **21.02×** |
| **GroupBy Aggregation (s)** | 10.70 s | 4.51 s | **0.96 s** | **4.70×** | **11.15×** |
| **Filtered Pushdown Query (s)** | 14.31 s | 3.53 s | **0.88 s** | **4.01×** | **16.26×** |
| **Total Read + GroupBy (s)** | 21.00 s | 5.81 s | **1.45 s** | **4.01×** | **14.48×** |

## Key Technical Observations
1. **84.68% Storage Reduction (933.85 MiB → 143.10 MiB):**
   Parquet achieves a **6.53×** size reduction over uncompressed CSV by combining columnar layout, dictionary encoding on repetitive categorical columns (`family`, `city`, `store_type`, `holiday_type`), run-length encoding, and Snappy block compression.
2. **Columnar Pruning & Predicate Pushdown (4.01× to 14.48× Speedup):**
   - Even when CSV is given an explicit schema (eliminating the extra schema-inference pass), Parquet executes the Read + GroupBy benchmark **4.01× faster** (`5.81 s` → `1.45 s`) and the GroupBy aggregation alone **4.70× faster** (`4.51 s` → `0.96 s`), because Spark only decodes the 3 required columns out of 17.
   - Against standard `inferSchema=True` CSV loading, Parquet is **14.48× faster** (`21.00 s` → `1.45 s`) because Parquet stores schema metadata directly in the file footer.
