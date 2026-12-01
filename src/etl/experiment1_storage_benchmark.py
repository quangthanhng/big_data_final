"""
Experiment 1 — Storage & Read I/O Benchmark: Raw CSV vs. Parquet (Snappy)
Author: Thành — Data & Infrastructure Engineer

Compares disk footprint, full-scan read time, analytical GroupBy aggregation,
and filtered predicate-pushdown query latency between uncompressed CSV and
Snappy-compressed Parquet on the 10M-row Corporación Favorita subset.

Run inside jupyter-pyspark:
    spark-submit /home/jovyan/src/etl/experiment1_storage_benchmark.py
"""

import argparse
import csv
import json
import os
import time
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DATA_DIR = os.environ.get("DATA_DIR", "/home/jovyan/data")
SRC_DIR = os.environ.get("SRC_DIR", "/home/jovyan/src")

PARQUET_PATH = f"{DATA_DIR}/processed/favorita_full_subset.parquet"
CSV_PATH = f"{DATA_DIR}/processed/favorita_full_subset_csv"
RESULTS_DIR = f"{SRC_DIR}/etl/results"


def get_spark():
    master = os.environ.get("SPARK_MASTER", "spark://spark-master:7077")
    builder = (
        SparkSession.builder.appName("Experiment1_Storage_Benchmark")
        .master(master)
        .config("spark.executor.memory", os.environ.get("EXECUTOR_MEMORY", "2g"))
        .config("spark.executor.cores", os.environ.get("EXECUTOR_CORES", "2"))
        .config("spark.driver.memory", os.environ.get("DRIVER_MEMORY", "2g"))
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.hadoop.fs.permissions.umask-mode", "000")
    )
    if master.startswith("spark://"):
        builder = (
            builder.config("spark.driver.host", "jupyter-pyspark")
            .config("spark.driver.bindAddress", "0.0.0.0")
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def dir_data_size_bytes(path, ext):
    """Sum actual data file sizes (ignoring .crc / _SUCCESS metadata files)."""
    total = 0
    count = 0
    for root, _, files in os.walk(path):
        for fn in files:
            if fn.endswith(ext) and not fn.startswith("."):
                total += os.path.getsize(os.path.join(root, fn))
                count += 1
    return total, count


def time_block(fn):
    t0 = time.time()
    out = fn()
    return round(time.time() - t0, 2), out


def benchmark_format(spark, fmt, path, schema=None, infer_schema=False):
    """Run Read + Count, GroupBy Aggregation, and Filtered Pushdown Query."""
    def _load():
        if fmt == "parquet":
            return spark.read.parquet(path)
        if infer_schema:
            return spark.read.csv(path, header=True, inferSchema=True)
        return spark.read.csv(path, header=True, schema=schema)

    # 1. Read + full count (measures full scan + schema parsing)
    read_s, n_rows = time_block(lambda: _load().count())

    # 2. Analytical GroupBy query (measures column pruning benefit)
    def _groupby_query():
        df = _load()
        rows = (
            df.groupBy("store_nbr", "family")
            .agg(
                F.sum("unit_sales").alias("total_sales"),
                F.avg("unit_sales").alias("avg_sales"),
                F.count("*").alias("record_count"),
            )
            .orderBy(F.desc("total_sales"))
            .collect()
        )
        return len(rows)

    query_s, n_groups = time_block(_groupby_query)

    # 3. Filtered query (measures predicate pushdown + column pruning)
    def _filtered_query():
        df = _load()
        rows = (
            df.filter((F.col("date") >= "2017-01-01") & (F.col("store_type") == "A"))
            .groupBy("store_nbr", "family")
            .agg(
                F.sum("unit_sales").alias("total_sales"),
                F.count("*").alias("record_count"),
            )
            .collect()
        )
        return len(rows)

    filtered_s, n_filtered_groups = time_block(_filtered_query)

    return {
        "rows": n_rows,
        "groups": n_groups,
        "filtered_groups": n_filtered_groups,
        "read_count_s": read_s,
        "groupby_query_s": query_s,
        "filtered_query_s": filtered_s,
        "total_read_plus_groupby_s": round(read_s + query_s, 2),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--skip-export", action="store_true",
                        help="Reuse existing CSV directory instead of re-exporting")
    args = parser.parse_args()

    spark = get_spark()
    time.sleep(3)

    sc = spark.sparkContext
    n_executors = max(sc._jsc.sc().getExecutorMemoryStatus().size() - 1, 0)
    print("=" * 70)
    print("EXPERIMENT 1: STORAGE & READ I/O BENCHMARK (CSV vs. PARQUET)")
    print("=" * 70)
    print(f"Master: {sc.master} | Executors: {n_executors} | Parallelism: {sc.defaultParallelism}")

    parquet_df = spark.read.parquet(PARQUET_PATH)
    schema = parquet_df.schema

    # 1. Export uncompressed CSV (10 partitions to match Parquet layout)
    if not args.skip_export or not os.path.exists(CSV_PATH):
        print(f"\n⏳ Exporting uncompressed CSV to {CSV_PATH} ...")
        export_s, _ = time_block(
            lambda: parquet_df.write.mode("overwrite")
            .option("header", True)
            .option("compression", "none")
            .csv(CSV_PATH)
        )
        print(f"✅ CSV export finished in {export_s:.2f}s")
    else:
        export_s = None
        print(f"\n♻️  Reusing existing CSV at {CSV_PATH}")

    # 2. Measure actual disk footprint
    pq_bytes, pq_files = dir_data_size_bytes(PARQUET_PATH, ".parquet")
    csv_bytes, csv_files = dir_data_size_bytes(CSV_PATH, ".csv")

    pq_mb = round(pq_bytes / (1024 * 1024), 2)
    csv_mb = round(csv_bytes / (1024 * 1024), 2)
    size_reduction_pct = round((1.0 - pq_bytes / csv_bytes) * 100.0, 2)
    compression_ratio = round(pq_bytes / csv_bytes, 3)

    print(f"\n📦 Disk Footprint:")
    print(f"   Raw CSV ({csv_files} files):      {csv_mb:,.2f} MiB ({csv_bytes:,} bytes)")
    print(f"   Parquet ({pq_files} files):      {pq_mb:,.2f} MiB ({pq_bytes:,} bytes)")
    print(f"   Space Reduction:          {size_reduction_pct:.2f}% ({compression_ratio:.3f}x of CSV)")

    # 3. Run read & query benchmarks
    print("\n📄 Benchmarking CSV (with inferSchema=True) ...")
    csv_infer = benchmark_format(spark, "csv", CSV_PATH, infer_schema=True)

    print("📄 Benchmarking CSV (with explicit schema) ...")
    csv_explicit = benchmark_format(spark, "csv", CSV_PATH, schema=schema, infer_schema=False)

    print("📦 Benchmarking Parquet (Snappy) ...")
    parquet_res = benchmark_format(spark, "parquet", PARQUET_PATH)

    # Compute speedups (comparing Parquet vs CSV inferSchema and CSV explicit)
    speedup_read_vs_infer = round(csv_infer["read_count_s"] / parquet_res["read_count_s"], 2)
    speedup_query_vs_infer = round(csv_infer["groupby_query_s"] / parquet_res["groupby_query_s"], 2)
    speedup_filtered_vs_infer = round(csv_infer["filtered_query_s"] / parquet_res["filtered_query_s"], 2)
    speedup_total_vs_infer = round(csv_infer["total_read_plus_groupby_s"] / parquet_res["total_read_plus_groupby_s"], 2)

    speedup_read_vs_explicit = round(csv_explicit["read_count_s"] / parquet_res["read_count_s"], 2)
    speedup_query_vs_explicit = round(csv_explicit["groupby_query_s"] / parquet_res["groupby_query_s"], 2)
    speedup_filtered_vs_explicit = round(csv_explicit["filtered_query_s"] / parquet_res["filtered_query_s"], 2)
    speedup_total_vs_explicit = round(csv_explicit["total_read_plus_groupby_s"] / parquet_res["total_read_plus_groupby_s"], 2)

    print("\n" + "=" * 70)
    print("BENCHMARK SUMMARY")
    print("=" * 70)
    print(f"{'Metric':<30} {'CSV (infer)':>12} {'CSV (schema)':>13} {'Parquet':>10}")
    print("-" * 70)
    print(f"{'Disk Size (MiB)':<30} {csv_mb:>12.2f} {csv_mb:>13.2f} {pq_mb:>10.2f}")
    print(f"{'Read + Count (s)':<30} {csv_infer['read_count_s']:>12.2f} {csv_explicit['read_count_s']:>13.2f} {parquet_res['read_count_s']:>10.2f}")
    print(f"{'GroupBy Aggregation (s)':<30} {csv_infer['groupby_query_s']:>12.2f} {csv_explicit['groupby_query_s']:>13.2f} {parquet_res['groupby_query_s']:>10.2f}")
    print(f"{'Filtered Pushdown Query (s)':<30} {csv_infer['filtered_query_s']:>12.2f} {csv_explicit['filtered_query_s']:>13.2f} {parquet_res['filtered_query_s']:>10.2f}")
    print(f"{'Read + GroupBy Total (s)':<30} {csv_infer['total_read_plus_groupby_s']:>12.2f} {csv_explicit['total_read_plus_groupby_s']:>13.2f} {parquet_res['total_read_plus_groupby_s']:>10.2f}")
    print("-" * 70)
    print(f"Speedup vs CSV(infer)   -> Read: {speedup_read_vs_infer}x | GroupBy: {speedup_query_vs_infer}x | Filtered: {speedup_filtered_vs_infer}x | Total: {speedup_total_vs_infer}x")
    print(f"Speedup vs CSV(explicit)-> Read: {speedup_read_vs_explicit}x | GroupBy: {speedup_query_vs_explicit}x | Filtered: {speedup_filtered_vs_explicit}x | Total: {speedup_total_vs_explicit}x")

    # 4. Save JSON & CSV outputs inside mounted src/etl/results/
    os.makedirs(RESULTS_DIR, exist_ok=True)
    payload = {
        "run_at": datetime.now().isoformat(timespec="seconds"),
        "cluster": {
            "master": sc.master,
            "executors": n_executors,
            "parallelism": sc.defaultParallelism,
            "executor_cores": sc.getConf().get("spark.executor.cores"),
            "executor_memory": sc.getConf().get("spark.executor.memory"),
        },
        "storage": {
            "rows": parquet_res["rows"],
            "csv_bytes": csv_bytes,
            "csv_mib": csv_mb,
            "csv_files": csv_files,
            "parquet_bytes": pq_bytes,
            "parquet_mib": pq_mb,
            "parquet_files": pq_files,
            "size_reduction_pct": size_reduction_pct,
            "compression_ratio": compression_ratio,
            "csv_export_s": export_s,
        },
        "benchmarks": {
            "csv_infer_schema": csv_infer,
            "csv_explicit_schema": csv_explicit,
            "parquet_snappy": parquet_res,
        },
        "speedups": {
            "vs_csv_infer": {
                "read_count": speedup_read_vs_infer,
                "groupby_query": speedup_query_vs_infer,
                "filtered_query": speedup_filtered_vs_infer,
                "total_read_plus_groupby": speedup_total_vs_infer,
            },
            "vs_csv_explicit": {
                "read_count": speedup_read_vs_explicit,
                "groupby_query": speedup_query_vs_explicit,
                "filtered_query": speedup_filtered_vs_explicit,
                "total_read_plus_groupby": speedup_total_vs_explicit,
            },
        },
    }

    json_path = os.path.join(RESULTS_DIR, "experiment1_results.json")
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)
    print(f"\n💾 Saved JSON: {json_path}")

    csv_out_path = os.path.join(RESULTS_DIR, "experiment1_summary.csv")
    with open(csv_out_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["format", "disk_mib", "read_count_s", "groupby_query_s", "filtered_query_s", "total_read_plus_groupby_s"],
        )
        writer.writeheader()
        writer.writerow({"format": "CSV (inferSchema)", "disk_mib": csv_mb, **{k: csv_infer[k] for k in ["read_count_s", "groupby_query_s", "filtered_query_s", "total_read_plus_groupby_s"]}})
        writer.writerow({"format": "CSV (explicitSchema)", "disk_mib": csv_mb, **{k: csv_explicit[k] for k in ["read_count_s", "groupby_query_s", "filtered_query_s", "total_read_plus_groupby_s"]}})
        writer.writerow({"format": "Parquet (Snappy)", "disk_mib": pq_mb, **{k: parquet_res[k] for k in ["read_count_s", "groupby_query_s", "filtered_query_s", "total_read_plus_groupby_s"]}})
    print(f"💾 Saved CSV:  {csv_out_path}")

    spark.stop()
    print("✅ Experiment 1 completed successfully!")


if __name__ == "__main__":
    main()
