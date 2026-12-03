"""
Experiment 1 — Storage & Read I/O Benchmark: Raw CSV vs. Parquet (Snappy)
Author: Thành — Data & Infrastructure Engineer

Compares disk footprint, full-scan read time, analytical GroupBy aggregation,
and filtered predicate-pushdown query latency between uncompressed CSV and
Snappy-compressed Parquet on the 10M-row Corporación Favorita subset.

Updated per Task T04 / QA #10:
- Executes N=3 repetitions (default) for every format/workload and reports
  all individual run timings, min, median, and mean.
- Notes OS page-cache caveat transparently (Run 1 = cold/initial read; Runs 2–3 = warm cache).
- Writes outputs to both src/etl/results/ and results/experiment1/.

Run inside jupyter-pyspark:
    spark-submit /home/jovyan/src/etl/experiment1_storage_benchmark.py --skip-export --runs 3
"""

import argparse
import csv
import json
import os
import statistics
import time
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DATA_DIR = os.environ.get("DATA_DIR", "/home/jovyan/data")
SRC_DIR = os.environ.get("SRC_DIR", "/home/jovyan/src")

PARQUET_PATH = f"{DATA_DIR}/processed/favorita_full_subset.parquet"
CSV_PATH = f"{DATA_DIR}/processed/favorita_full_subset_csv"
RESULTS_DIRS = [
    f"{SRC_DIR}/etl/results",
    "/home/jovyan/results/experiment1",
]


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


def single_pass(spark, fmt, path, schema=None, infer_schema=False):
    """Run one pass of Read+Count, GroupBy Aggregation, and Filtered Pushdown Query."""
    def _load():
        if fmt == "parquet":
            return spark.read.parquet(path)
        if infer_schema:
            return spark.read.csv(path, header=True, inferSchema=True)
        return spark.read.csv(path, header=True, schema=schema)

    read_s, n_rows = time_block(lambda: _load().count())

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


def benchmark_format_repeated(spark, fmt, path, runs=3, schema=None, infer_schema=False):
    """Execute `runs` iterations and compute min, median, mean alongside raw runs."""
    all_runs = []
    for i in range(1, runs + 1):
        res = single_pass(spark, fmt, path, schema=schema, infer_schema=infer_schema)
        res["run"] = i
        all_runs.append(res)
        print(
            f"   Run {i}/{runs}: read={res['read_count_s']}s | "
            f"groupby={res['groupby_query_s']}s | filtered={res['filtered_query_s']}s | "
            f"total={res['total_read_plus_groupby_s']}s"
        )

    metrics = ["read_count_s", "groupby_query_s", "filtered_query_s", "total_read_plus_groupby_s"]
    summary = {
        "rows": all_runs[0]["rows"],
        "groups": all_runs[0]["groups"],
        "filtered_groups": all_runs[0]["filtered_groups"],
        "repetitions": runs,
        "runs": all_runs,
        "min": {m: round(min(r[m] for r in all_runs), 2) for m in metrics},
        "median": {m: round(statistics.median(r[m] for r in all_runs), 2) for m in metrics},
        "mean": {m: round(statistics.mean(r[m] for r in all_runs), 2) for m in metrics},
    }
    # Top-level convenience fields use median (robust against cold-start / OS jitter)
    for m in metrics:
        summary[m] = summary["median"][m]
    return summary


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--skip-export", action="store_true",
                        help="Reuse existing CSV directory instead of re-exporting")
    parser.add_argument("--runs", type=int, default=3,
                        help="Number of repetitions per format (default: 3, reports median & min)")
    args = parser.parse_args()

    spark = get_spark()
    time.sleep(3)

    sc = spark.sparkContext
    n_executors = max(sc._jsc.sc().getExecutorMemoryStatus().size() - 1, 0)
    print("=" * 70)
    print(f"EXPERIMENT 1: STORAGE & READ I/O BENCHMARK (N={args.runs} runs, median)")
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

    # 3. Run repeated read & query benchmarks
    print(f"\n📄 Benchmarking CSV (with inferSchema=True, {args.runs} runs) ...")
    csv_infer = benchmark_format_repeated(spark, "csv", CSV_PATH, runs=args.runs, infer_schema=True)

    print(f"\n📄 Benchmarking CSV (with explicit schema, {args.runs} runs) ...")
    csv_explicit = benchmark_format_repeated(spark, "csv", CSV_PATH, runs=args.runs, schema=schema, infer_schema=False)

    print(f"\n📦 Benchmarking Parquet (Snappy, {args.runs} runs) ...")
    parquet_res = benchmark_format_repeated(spark, "parquet", PARQUET_PATH, runs=args.runs)

    # Compute speedups using median timings
    speedup_read_vs_infer = round(csv_infer["read_count_s"] / parquet_res["read_count_s"], 2)
    speedup_query_vs_infer = round(csv_infer["groupby_query_s"] / parquet_res["groupby_query_s"], 2)
    speedup_filtered_vs_infer = round(csv_infer["filtered_query_s"] / parquet_res["filtered_query_s"], 2)
    speedup_total_vs_infer = round(csv_infer["total_read_plus_groupby_s"] / parquet_res["total_read_plus_groupby_s"], 2)

    speedup_read_vs_explicit = round(csv_explicit["read_count_s"] / parquet_res["read_count_s"], 2)
    speedup_query_vs_explicit = round(csv_explicit["groupby_query_s"] / parquet_res["groupby_query_s"], 2)
    speedup_filtered_vs_explicit = round(csv_explicit["filtered_query_s"] / parquet_res["filtered_query_s"], 2)
    speedup_total_vs_explicit = round(csv_explicit["total_read_plus_groupby_s"] / parquet_res["total_read_plus_groupby_s"], 2)

    print("\n" + "=" * 70)
    print(f"BENCHMARK SUMMARY (MEDIAN OF {args.runs} RUNS)")
    print("=" * 70)
    print(f"{'Metric':<30} {'CSV (infer)':>12} {'CSV (schema)':>13} {'Parquet':>10}")
    print("-" * 70)
    print(f"{'Disk Size (MiB)':<30} {csv_mb:>12.2f} {csv_mb:>13.2f} {pq_mb:>10.2f}")
    print(f"{'Read + Count Median (s)':<30} {csv_infer['read_count_s']:>12.2f} {csv_explicit['read_count_s']:>13.2f} {parquet_res['read_count_s']:>10.2f}")
    print(f"{'GroupBy Agg Median (s)':<30} {csv_infer['groupby_query_s']:>12.2f} {csv_explicit['groupby_query_s']:>13.2f} {parquet_res['groupby_query_s']:>10.2f}")
    print(f"{'Filtered Query Median (s)':<30} {csv_infer['filtered_query_s']:>12.2f} {csv_explicit['filtered_query_s']:>13.2f} {parquet_res['filtered_query_s']:>10.2f}")
    print(f"{'Read + GroupBy Median (s)':<30} {csv_infer['total_read_plus_groupby_s']:>12.2f} {csv_explicit['total_read_plus_groupby_s']:>13.2f} {parquet_res['total_read_plus_groupby_s']:>10.2f}")
    print("-" * 70)
    print(f"Speedup vs CSV(infer)   -> Read: {speedup_read_vs_infer}x | GroupBy: {speedup_query_vs_infer}x | Filtered: {speedup_filtered_vs_infer}x | Total: {speedup_total_vs_infer}x")
    print(f"Speedup vs CSV(explicit)-> Read: {speedup_read_vs_explicit}x | GroupBy: {speedup_query_vs_explicit}x | Filtered: {speedup_filtered_vs_explicit}x | Total: {speedup_total_vs_explicit}x")

    payload = {
        "run_at": datetime.now().isoformat(timespec="seconds"),
        "repetitions": args.runs,
        "aggregation_stat": "median (min and all runs also recorded)",
        "page_cache_note": "Executed inside containerized Linux VM without dropping host OS page cache; Run 1 reflects initial read while Runs 2-3 reflect warm page cache.",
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

    for rdir in RESULTS_DIRS:
        if not os.path.exists(os.path.dirname(rdir)) and rdir.startswith("/home/jovyan/results"):
            # /home/jovyan/results may not be mounted; check first
            continue
        os.makedirs(rdir, exist_ok=True)
        json_path = os.path.join(rdir, "experiment1_results.json")
        with open(json_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2, ensure_ascii=False)
        print(f"💾 Saved JSON: {json_path}")

        csv_out_path = os.path.join(rdir, "experiment1_summary.csv")
        with open(csv_out_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(
                f,
                fieldnames=[
                    "format", "disk_mib",
                    "read_count_s", "groupby_query_s", "filtered_query_s", "total_read_plus_groupby_s",
                    "read_count_min_s", "groupby_query_min_s", "filtered_query_min_s", "total_min_s",
                ],
            )
            writer.writeheader()
            for label, res in [
                ("CSV (inferSchema)", csv_infer),
                ("CSV (explicitSchema)", csv_explicit),
                ("Parquet (Snappy)", parquet_res),
            ]:
                writer.writerow({
                    "format": label,
                    "disk_mib": csv_mb if "CSV" in label else pq_mb,
                    "read_count_s": res["median"]["read_count_s"],
                    "groupby_query_s": res["median"]["groupby_query_s"],
                    "filtered_query_s": res["median"]["filtered_query_s"],
                    "total_read_plus_groupby_s": res["median"]["total_read_plus_groupby_s"],
                    "read_count_min_s": res["min"]["read_count_s"],
                    "groupby_query_min_s": res["min"]["groupby_query_s"],
                    "filtered_query_min_s": res["min"]["filtered_query_s"],
                    "total_min_s": res["min"]["total_read_plus_groupby_s"],
                })
        print(f"💾 Saved CSV:  {csv_out_path}")

    spark.stop()
    print("✅ Experiment 1 completed successfully!")


if __name__ == "__main__":
    main()
