#!/usr/bin/env python3
"""
Experiment 1: Storage & Query Performance Benchmark (CSV vs. Parquet)
Author: Thành — Data & Infrastructure Engineer (Updated by Thiện)

Measures on live Spark cluster:
1. Actual disk footprint (total directory size & data-only size) for uncompressed CSV vs. Snappy Parquet.
2. Query A: Full scan + multi-column GroupBy aggregation (store_nbr, family).
3. Query B: Filtered range scan (date >= '2017-01-01') + GroupBy to test Parquet Predicate Pushdown & Column Pruning.

Each query runs 3 consecutive iterations (reporting raw runs, min, median, max, mean).
Saves results to:
  - src/ml_experiments/results/experiment1_storage_benchmark.csv
  - src/ml_experiments/results/experiment1_storage_benchmark.json
"""

import argparse
import json
import os
import statistics
import time
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def get_dir_sizes(path):
    """Returns (total_mb_incl_crc, data_only_mb) for a directory or file."""
    if not os.path.exists(path):
        return 0.0, 0.0
    total_bytes = 0
    data_bytes = 0
    if os.path.isfile(path):
        sz = os.path.getsize(path)
        return round(sz / (1024 * 1024), 2), round(sz / (1024 * 1024), 2)

    for dirpath, _, filenames in os.walk(path):
        for fname in filenames:
            fp = os.path.join(dirpath, fname)
            if os.path.islink(fp):
                continue
            sz = os.path.getsize(fp)
            total_bytes += sz
            if not fname.startswith(".") and fname != "_SUCCESS":
                data_bytes += sz
    return (
        round(total_bytes / (1024 * 1024), 2),
        round(data_bytes / (1024 * 1024), 2),
    )


def run_benchmark(spark, path, fmt, query_type="A", runs=3):
    """Runs a query `runs` times and returns raw timings, min, median, max, mean."""
    timings = []
    rows_returned = 0
    for iteration in range(runs):
        spark.catalog.clearCache()
        t0 = time.time()
        if fmt == "csv":
            df = spark.read.csv(path, header=True, inferSchema=True)
        else:
            df = spark.read.parquet(path)

        if query_type == "A":
            res = (
                df.groupBy("store_nbr", "family")
                .agg(
                    F.count("unit_sales").alias("cnt"),
                    F.sum("unit_sales").alias("total_sales"),
                    F.avg("unit_sales").alias("avg_sales"),
                )
                .collect()
            )
        else:
            res = (
                df.filter(F.col("date") >= "2017-01-01")
                .groupBy("store_nbr")
                .agg(F.sum("unit_sales").alias("sales_2017"))
                .collect()
            )

        elapsed = round(time.time() - t0, 2)
        rows_returned = len(res)
        timings.append(elapsed)
        print(
            f"   [Run {iteration + 1}/{runs}] {fmt.upper():7s} Query {query_type}: "
            f"{elapsed:6.2f}s (groups={rows_returned})",
            flush=True,
        )

    sorted_t = sorted(timings)
    return {
        "runs_s": timings,
        "min_s": sorted_t[0],
        "median_s": round(statistics.median(sorted_t), 2),
        "max_s": sorted_t[-1],
        "mean_s": round(statistics.mean(sorted_t), 2),
        "rows_returned": rows_returned,
    }


def main():
    parser = argparse.ArgumentParser(description="Experiment 1: CSV vs. Parquet benchmark")
    parser.add_argument("--runs", type=int, default=3, help="Repetitions per query (default: 3)")
    parser.add_argument("--skip-export", action="store_true", help="Reuse existing CSV copy if present")
    parser.add_argument("--no-save", action="store_true", help="Skip overwriting saved result files (for live demo)")
    args = parser.parse_args()

    print("=" * 72, flush=True)
    print(f"EXPERIMENT 1: STORAGE & I/O BENCHMARK (CSV vs. PARQUET, N={args.runs} runs)", flush=True)
    print("=" * 72, flush=True)

    spark = (
        SparkSession.builder.appName("Experiment1_Storage_Benchmark")
        .master("spark://spark-master:7077")
        .config("spark.driver.host", "jupyter-pyspark")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.driver.memory", "1g")
        .config("spark.executor.memory", "1200m")
        .config("spark.executor.cores", "2")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.hadoop.fs.permissions.umask-mode", "000")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    time.sleep(3)

    parquet_path = "/home/jovyan/data/processed/favorita_full_subset.parquet"
    csv_path = "/home/jovyan/data/processed/favorita_full_subset.csv"
    if not os.path.exists(csv_path) and os.path.exists("/home/jovyan/data/processed/favorita_full_subset_csv"):
        csv_path = "/home/jovyan/data/processed/favorita_full_subset_csv"

    # Step 1: Materialize uncompressed CSV copy from Parquet if missing
    if not args.skip_export and not os.path.exists(csv_path):
        print(f"Writing uncompressed CSV copy from {parquet_path}...", flush=True)
        t_write = time.time()
        df_src = spark.read.parquet(parquet_path)
        row_count = df_src.count()
        df_src.repartition(10).write.mode("overwrite").option("header", "true").csv(csv_path)
        print(f"✅ CSV copy written ({row_count:,} rows) in {time.time() - t_write:.2f}s", flush=True)
    else:
        row_count = spark.read.parquet(parquet_path).count()

    # Step 2: Measure actual disk footprint
    csv_total_mb, csv_data_mb = get_dir_sizes(csv_path)
    pq_total_mb, pq_data_mb = get_dir_sizes(parquet_path)
    reduction_pct = round((1.0 - pq_data_mb / csv_data_mb) * 100.0, 2)

    print("\n--- 1. ACTUAL DISK FOOTPRINT ---", flush=True)
    print(f"CSV Size (data / total):     {csv_data_mb:.2f} MB / {csv_total_mb:.2f} MB", flush=True)
    print(f"Parquet Size (data / total): {pq_data_mb:.2f} MB / {pq_total_mb:.2f} MB", flush=True)
    print(f"Storage Reduction:           ↓ {reduction_pct:.2f}% ({csv_data_mb / pq_data_mb:.2f}x smaller)", flush=True)

    # Step 3: Query A (Full Scan + GroupBy)
    print(f"\n--- 2. QUERY A: FULL SCAN & GROUPBY ({args.runs} Runs each) ---", flush=True)
    csv_qA = run_benchmark(spark, csv_path, "csv", "A", runs=args.runs)
    pq_qA = run_benchmark(spark, parquet_path, "parquet", "A", runs=args.runs)

    # Step 4: Query B (Date Filter + GroupBy)
    print(f"\n--- 3. QUERY B: FILTERED SCAN (date >= 2017-01-01, {args.runs} Runs each) ---", flush=True)
    csv_qB = run_benchmark(spark, csv_path, "csv", "B", runs=args.runs)
    pq_qB = run_benchmark(spark, parquet_path, "parquet", "B", runs=args.runs)

    speedup_qA_med = round(csv_qA["median_s"] / pq_qA["median_s"], 2)
    speedup_qB_med = round(csv_qB["median_s"] / pq_qB["median_s"], 2)
    speedup_qA_min = round(csv_qA["min_s"] / pq_qA["min_s"], 2)
    speedup_qB_min = round(csv_qB["min_s"] / pq_qB["min_s"], 2)

    # Cluster info
    sc = spark.sparkContext
    exec_count = max(1, sc._jsc.sc().getExecutorMemoryStatus().size() - 1)

    print("\n" + "=" * 72, flush=True)
    print("FINAL EXPERIMENT 1 SUMMARY [MEASURED]", flush=True)
    print("=" * 72, flush=True)
    print(f"Rows Verified: {row_count:,} | Executors: {exec_count} (1200m, 2 cores each)", flush=True)
    print(f"Disk Size:     CSV = {csv_data_mb} MB | Parquet = {pq_data_mb} MB (↓ {reduction_pct}%)", flush=True)
    print(
        f"Query A (Full Scan):     CSV min={csv_qA['min_s']}s / med={csv_qA['median_s']}s | "
        f"Parquet min={pq_qA['min_s']}s / med={pq_qA['median_s']}s | Speedup={speedup_qA_med}x (med)",
        flush=True,
    )
    print(
        f"Query B (Filtered Scan): CSV min={csv_qB['min_s']}s / med={csv_qB['median_s']}s | "
        f"Parquet min={pq_qB['min_s']}s / med={pq_qB['median_s']}s | Speedup={speedup_qB_med}x (med)",
        flush=True,
    )

    out_dir = "/home/jovyan/src/ml_experiments/results"
    os.makedirs(out_dir, exist_ok=True)
    out_csv = os.path.join(out_dir, "experiment1_storage_benchmark.csv")
    out_json = os.path.join(out_dir, "experiment1_storage_benchmark.json")

    if not args.no_save:
        with open(out_csv, "w", encoding="utf-8") as f:
            f.write(
                "status,format,data_size_mb,total_dir_mb,"
                "query_a_min_s,query_a_median_s,query_a_mean_s,"
                "query_b_min_s,query_b_median_s,query_b_mean_s\n"
            )
            f.write(
                f"MEASURED,csv,{csv_data_mb},{csv_total_mb},"
                f"{csv_qA['min_s']},{csv_qA['median_s']},{csv_qA['mean_s']},"
                f"{csv_qB['min_s']},{csv_qB['median_s']},{csv_qB['mean_s']}\n"
            )
            f.write(
                f"MEASURED,parquet,{pq_data_mb},{pq_total_mb},"
                f"{pq_qA['min_s']},{pq_qA['median_s']},{pq_qA['mean_s']},"
                f"{pq_qB['min_s']},{pq_qB['median_s']},{pq_qB['mean_s']}\n"
            )

        payload = {
            "experiment": "1 - storage & query performance benchmark (csv vs parquet)",
            "status": "MEASURED",
            "run_at": datetime.now().isoformat(timespec="seconds"),
            "repetitions": args.runs,
            "page_cache_note": (
                "Executed inside containerized Linux VM without dropping host OS page cache; "
                "Run 1 reflects initial read while Runs 2-3 reflect warm page cache."
            ),
            "rows": row_count,
            "cluster": {
                "master": sc.master,
                "spark_version": spark.version,
                "executors": exec_count,
                "executor_cores": 2,
                "executor_memory": "1200m",
                "driver_memory": "1g",
                "shuffle_partitions": 16,
            },
            "storage": {
                "csv_data_mb": csv_data_mb,
                "csv_total_dir_mb": csv_total_mb,
                "parquet_data_mb": pq_data_mb,
                "parquet_total_dir_mb": pq_total_mb,
                "reduction_pct": reduction_pct,
                "compression_ratio": round(pq_data_mb / csv_data_mb, 4),
            },
            "query_a_full_scan": {
                "csv": csv_qA,
                "parquet": pq_qA,
                "speedup_median": speedup_qA_med,
                "speedup_min": speedup_qA_min,
            },
            "query_b_filtered_scan": {
                "csv": csv_qB,
                "parquet": pq_qB,
                "speedup_median": speedup_qB_med,
                "speedup_min": speedup_qB_min,
            },
        }
        with open(out_json, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2)

        print(f"✅ Saved CSV:  {out_csv}", flush=True)
        print(f"✅ Saved JSON: {out_json}", flush=True)
    else:
        print("ℹ️ --no-save enabled: skipped overwriting saved result files.", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
