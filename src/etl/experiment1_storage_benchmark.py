#!/usr/bin/env python3
"""
Experiment 1: Storage & Query Performance Benchmark (CSV vs. Parquet)
Author: Thành — Data & Infrastructure Engineer (Reviewed by Thiện)

Benchmarks:
1. Disk footprint comparison between uncompressed CSV and Snappy-compressed Parquet.
2. Read I/O & Query Execution latency:
   - Query A: Full scan + GroupBy aggregation (overall statistics).
   - Query B: Filtered range scan (Date filter + Store aggregations) to measure Predicate Pushdown.
Each query is executed 3 times to report Min, Median, and Mean execution times.
"""

import os
import time
import subprocess
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def get_dir_size_mb(path):
    """Calculates disk size in MB."""
    if not os.path.exists(path):
        return 0.0
    total_bytes = 0
    if os.path.isfile(path):
        total_bytes = os.path.getsize(path)
    else:
        for dirpath, _, filenames in os.walk(path):
            for f in filenames:
                fp = os.path.join(dirpath, f)
                if not os.path.islink(fp):
                    total_bytes += os.path.getsize(fp)
    return round(total_bytes / (1024 * 1024), 2)

def run_benchmark(spark, path, fmt, query_type="A"):
    """Runs a query 3 times and returns timings."""
    timings = []
    for iteration in range(3):
        t0 = time.time()
        if fmt == "csv":
            df = spark.read.csv(path, header=True, inferSchema=True)
        else:
            df = spark.read.parquet(path)
            
        if query_type == "A":
            # Query A: Full Scan & Multi-column GroupBy
            res = df.groupBy("store_nbr", "family").agg(
                F.count("unit_sales").alias("cnt"),
                F.sum("unit_sales").alias("total_sales"),
                F.avg("unit_sales").alias("avg_sales")
            ).collect()
        elif query_type == "B":
            # Query B: Filtered Scan (Predicate Pushdown test)
            res = df.filter(F.col("date") >= "2017-01-01").groupBy("store_nbr").agg(
                F.sum("unit_sales").alias("sales_2017")
            ).collect()
            
        elapsed = round(time.time() - t0, 2)
        timings.append(elapsed)
        print(f"   [Iter {iteration+1}] {fmt.upper()} Query {query_type}: {elapsed}s (Rows returned: {len(res)})")
        
    timings.sort()
    return {
        "min_s": timings[0],
        "median_s": timings[1],
        "max_s": timings[2]
    }

def main():
    print("=" * 70)
    print("EXPERIMENT 1: STORAGE & I/O BENCHMARK (CSV vs. PARQUET)")
    print("=" * 70)

    spark = SparkSession.builder \
        .appName("Experiment1_Storage_Benchmark") \
        .master("spark://spark-master:7077") \
        .config("spark.driver.host", "jupyter-pyspark") \
        .config("spark.driver.bindAddress", "0.0.0.0") \
        .config("spark.executor.memory", "1200m") \
        .config("spark.executor.cores", "2") \
        .config("spark.sql.shuffle.partitions", "16") \
        .getOrCreate()

    parquet_path = "/home/jovyan/data/processed/favorita_full_subset.parquet"
    csv_path = "/home/jovyan/data/processed/favorita_full_subset.csv"

    # Step 1: Ensure CSV exists for fair comparison
    if not os.path.exists(csv_path):
        print(f"Creating uncompressed CSV benchmark copy from {parquet_path}...")
        df_src = spark.read.parquet(parquet_path)
        df_src.repartition(10).write.mode("overwrite").option("header", "true").csv(csv_path)
        print(f"✅ CSV copy created at: {csv_path}")

    # Step 2: Measure Disk Space
    csv_size_mb = get_dir_size_mb(csv_path)
    parquet_size_mb = get_dir_size_mb(parquet_path)
    compression_ratio = round((1 - parquet_size_mb / csv_size_mb) * 100, 2)

    print("\n--- 1. DISK FOOTPRINT ---")
    print(f"CSV Size:     {csv_size_mb} MB")
    print(f"Parquet Size: {parquet_size_mb} MB")
    print(f"Storage Reduction: ↓ {compression_ratio}%")

    # Step 3: Measure Query Latencies
    print("\n--- 2. QUERY A: FULL SCAN & GROUPBY (3 Runs) ---")
    print("Running CSV...")
    csv_qA = run_benchmark(spark, csv_path, "csv", "A")
    print("Running Parquet...")
    pq_qA = run_benchmark(spark, parquet_path, "parquet", "A")

    print("\n--- 3. QUERY B: FILTERED SCAN WITH PREDICATE PUSHDOWN (3 Runs) ---")
    print("Running CSV...")
    csv_qB = run_benchmark(spark, csv_path, "csv", "B")
    print("Running Parquet...")
    pq_qB = run_benchmark(spark, parquet_path, "parquet", "B")

    speedup_qA = round(csv_qA["median_s"] / pq_qA["median_s"], 2)
    speedup_qB = round(csv_qB["median_s"] / pq_qB["median_s"], 2)

    print("\n" + "=" * 70)
    print("FINAL BENCHMARK SUMMARY (Median of 3 runs)")
    print("=" * 70)
    print(f"Storage Footprint: CSV = {csv_size_mb} MB | Parquet = {parquet_size_mb} MB (↓ {compression_ratio}%)")
    print(f"Query A (Full Scan): CSV = {csv_qA['median_s']}s | Parquet = {pq_qA['median_s']}s (⚡ {speedup_qA}x Speedup)")
    print(f"Query B (Filtered Scan): CSV = {csv_qB['median_s']}s | Parquet = {pq_qB['median_s']}s (⚡ {speedup_qB}x Speedup)")
    
    # Save CSV result
    out_dir = "/home/jovyan/src/ml_experiments/results"
    os.makedirs(out_dir, exist_ok=True)
    out_file = os.path.join(out_dir, "experiment1_storage_benchmark.csv")
    with open(out_file, "w") as f:
        f.write("format,disk_size_mb,query_a_min_s,query_a_median_s,query_b_min_s,query_b_median_s\n")
        f.write(f"csv,{csv_size_mb},{csv_qA['min_s']},{csv_qA['median_s']},{csv_qB['min_s']},{csv_qB['median_s']}\n")
        f.write(f"parquet,{parquet_size_mb},{pq_qA['min_s']},{pq_qA['median_s']},{pq_qB['min_s']},{pq_qB['median_s']}\n")
    print(f"✅ Saved results to {out_file}")

    spark.stop()

if __name__ == "__main__":
    main()
