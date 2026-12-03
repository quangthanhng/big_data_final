"""
Experiment 0 — Big Data Justification: Pandas vs. Spark Memory & Scaling (Task T05 & S13)
Author: Thành — Data & Infrastructure Engineer

Measures actual single-node Pandas peak RSS, DataFrame deep memory, and load+GroupBy
runtime on increasing fractions of the 10M-row subset (in isolated subprocesses to prevent
memory accumulation), compares against distributed Spark, and extrapolates (Estimated) to
the full 125,497,040-row Corporación Favorita dataset and feature-engineered tables.

Run inside jupyter-pyspark:
    spark-submit /home/jovyan/src/etl/experiment0_bigdata_justification.py
"""

import csv
import glob
import json
import os
import statistics
import subprocess
import sys
import time
from datetime import datetime

DATA_DIR = os.environ.get("DATA_DIR", "/home/jovyan/data")
SRC_DIR = os.environ.get("SRC_DIR", "/home/jovyan/src")
CSV_DIR = f"{DATA_DIR}/processed/favorita_full_subset_csv"
PARQUET_PATH = f"{DATA_DIR}/processed/favorita_full_subset.parquet"
RAW_TRAIN_CSV = f"{DATA_DIR}/raw/train.csv"
RESULTS_DIR = f"{SRC_DIR}/etl/results"

FULL_RAW_TRAIN_ROWS = 125_497_040


def run_pandas_worker(mode, limit_rows=None, target_files=None):
    """Run a single Pandas benchmark in an isolated subprocess and return JSON metrics."""
    code = f"""
import glob, json, os, resource, time
import pandas as pd
import psutil

proc = psutil.Process(os.getpid())
rss_before = proc.memory_info().rss
t0 = time.time()

if {repr(mode)} == "raw_train_sample":
    df = pd.read_csv({repr(RAW_TRAIN_CSV)}, nrows={repr(limit_rows)})
    t_load = time.time() - t0
    t1 = time.time()
    _ = df.groupby("store_nbr")["unit_sales"].agg(["sum", "mean", "count"])
    t_agg = time.time() - t1
elif {repr(mode)} == "subset_csv":
    files = sorted(glob.glob(os.path.join({repr(CSV_DIR)}, "*.csv")))
    use_files = files[:{int(target_files or 0)}]
    df = pd.concat((pd.read_csv(f) for f in use_files), ignore_index=True)
    if {repr(limit_rows)} is not None and len(df) > {int(limit_rows or 0)}:
        df = df.iloc[:{int(limit_rows or 0)}].copy()
    t_load = time.time() - t0
    t1 = time.time()
    _ = df.groupby(["store_nbr", "family"], observed=True)["unit_sales"].agg(["sum", "mean", "count"])
    t_agg = time.time() - t1

rss_after = proc.memory_info().rss
peak_rss_bytes = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
peak_rss_delta_bytes = max(0, peak_rss_bytes - rss_before)
df_mem_bytes = df.memory_usage(deep=True).sum()

print(json.dumps({{
    "rows": int(len(df)),
    "cols": int(len(df.columns)),
    "load_s": round(t_load, 3),
    "groupby_s": round(t_agg, 3),
    "total_s": round(t_load + t_agg, 3),
    "df_memory_mib": round(df_mem_bytes / (1024.0 * 1024.0), 2),
    "rss_before_mib": round(rss_before / (1024.0 * 1024.0), 2),
    "rss_after_mib": round(rss_after / (1024.0 * 1024.0), 2),
    "peak_rss_mib": round(peak_rss_bytes / (1024.0 * 1024.0), 2),
    "peak_rss_delta_mib": round(peak_rss_delta_bytes / (1024.0 * 1024.0), 2),
    "bytes_per_row_df": round(df_mem_bytes / len(df), 2),
    "bytes_per_row_peak_rss": round(peak_rss_delta_bytes / len(df), 2),
}}))
"""
    res = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode != 0:
        return {"status": "FAILED", "error": res.stderr.strip()[-500:]}
    return {"status": "MEASURED", **json.loads(res.stdout.strip().splitlines()[-1])}


def run_spark_baseline():
    """Measure Spark reading and grouping the full 10M-row subset CSV and Parquet."""
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    master = os.environ.get("SPARK_MASTER", "spark://spark-master:7077")
    builder = (
        SparkSession.builder.appName("Experiment0_BigData_Justification")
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
    time.sleep(2)

    schema = spark.read.parquet(PARQUET_PATH).schema

    def _bench(fn):
        t0 = time.time()
        n = fn()
        return round(time.time() - t0, 3), n

    csv_t, csv_n = _bench(
        lambda: spark.read.csv(CSV_DIR, header=True, schema=schema)
        .groupBy("store_nbr", "family")
        .agg(F.sum("unit_sales"), F.avg("unit_sales"), F.count("*"))
        .count()
    )
    pq_t, pq_n = _bench(
        lambda: spark.read.parquet(PARQUET_PATH)
        .groupBy("store_nbr", "family")
        .agg(F.sum("unit_sales"), F.avg("unit_sales"), F.count("*"))
        .count()
    )

    spark.stop()
    return {
        "spark_csv_explicit_groupby_s": csv_t,
        "spark_parquet_groupby_s": pq_t,
        "groups": pq_n,
    }


def main():
    csv_files = sorted(glob.glob(os.path.join(CSV_DIR, "*.csv")))
    print(f"Found {len(csv_files)} CSV part files in {CSV_DIR}")

    # 1. Pandas scaling across fractions of the 10M-row 17-column subset
    #    10 part files (~1M rows each): 1% (~100k), 10% (~1M), 30% (~3M), 50% (~5M), 100% (~10.07M)
    cases = [
        ("subset_1pct (~100k)", "subset_csv", 100_752, 1),
        ("subset_10pct (~1M)", "subset_csv", None, 1),
        ("subset_30pct (~3M)", "subset_csv", None, 3),
        ("subset_50pct (~5M)", "subset_csv", None, 5),
        ("subset_100pct (~10.07M)", "subset_csv", None, len(csv_files)),
    ]

    pandas_subset_runs = []
    for label, mode, limit_rows, n_files in cases:
        print(f"Running Pandas benchmark: {label} ...")
        out = run_pandas_worker(mode, limit_rows=limit_rows, target_files=n_files)
        out["label"] = label
        pandas_subset_runs.append(out)
        print(" ->", out)

    # 2. Pandas raw train.csv (6 columns) benchmark on 2M rows for clean raw extrapolation
    print("Running Pandas benchmark on raw train.csv (2,000,000 rows, 6 cols) ...")
    raw_2m = run_pandas_worker("raw_train_sample", limit_rows=2_000_000)
    raw_2m["label"] = "raw_train_2M_6cols"
    print(" ->", raw_2m)

    # 3. Spark baseline on 100% subset
    print("Running Spark cluster baseline on 100% subset ...")
    spark_res = run_spark_baseline()
    print(" ->", spark_res)

    # 4. Extrapolations (Estimated) to full 125,497,040 rows
    # Use the largest measured subset run (100% or last measured) for 17-col joined data
    measured_17col = [r for r in pandas_subset_runs if r["status"] == "MEASURED"]
    ref_17col = measured_17col[-1]

    # Raw 6-col train.csv bytes per row from 2M run
    raw_df_bpr = raw_2m["bytes_per_row_df"]
    raw_peak_bpr = raw_2m["bytes_per_row_peak_rss"]

    est_raw_df_gib = round(FULL_RAW_TRAIN_ROWS * raw_df_bpr / (1024 ** 3), 2)
    est_raw_peak_gib = round(FULL_RAW_TRAIN_ROWS * raw_peak_bpr / (1024 ** 3), 2)

    # Joined 17-col table at 125.5M rows
    joined_df_bpr = ref_17col["bytes_per_row_df"]
    joined_peak_bpr = ref_17col["bytes_per_row_peak_rss"]
    est_joined_df_gib = round(FULL_RAW_TRAIN_ROWS * joined_df_bpr / (1024 ** 3), 2)
    est_joined_peak_gib = round(FULL_RAW_TRAIN_ROWS * joined_peak_bpr / (1024 ** 3), 2)

    # Feature-engineered table: adds 13 float64/int64 numeric columns (~104 bytes/row)
    # + OneHot/categorical working copies & window/groupby shuffle buffers (~1.5x during FE/fit)
    fe_extra_bpr = 13 * 8
    est_fe_df_gib = round(FULL_RAW_TRAIN_ROWS * (joined_df_bpr + fe_extra_bpr) / (1024 ** 3), 2)
    est_fe_working_gib = round(est_fe_df_gib * 1.5, 2)

    # Also extrapolate Pandas runtime linearly on 17-col joined subset
    est_pandas_125m_load_agg_s = round(ref_17col["total_s"] * (FULL_RAW_TRAIN_ROWS / ref_17col["rows"]), 1)

    payload = {
        "run_at": datetime.now().isoformat(timespec="seconds"),
        "full_raw_train_rows": FULL_RAW_TRAIN_ROWS,
        "pandas_subset_17col_measured": pandas_subset_runs,
        "pandas_raw_6col_2M_measured": raw_2m,
        "spark_10M_subset_measured": spark_res,
        "extrapolations_125_5M_estimated": {
            "raw_train_6cols": {
                "status": "Estimated",
                "formula_df_ram": f"{FULL_RAW_TRAIN_ROWS:,} rows * {raw_df_bpr} B/row / 1024^3",
                "estimated_df_ram_gib": est_raw_df_gib,
                "formula_peak_rss": f"{FULL_RAW_TRAIN_ROWS:,} rows * {raw_peak_bpr} B/row (incl. read_csv parser buffer) / 1024^3",
                "estimated_peak_rss_gib": est_raw_peak_gib,
            },
            "joined_17cols": {
                "status": "Estimated",
                "formula_df_ram": f"{FULL_RAW_TRAIN_ROWS:,} rows * {joined_df_bpr} B/row (measured at {ref_17col['rows']:,} rows) / 1024^3",
                "estimated_df_ram_gib": est_joined_df_gib,
                "estimated_peak_rss_gib": est_joined_peak_gib,
                "estimated_linear_runtime_s": est_pandas_125m_load_agg_s,
            },
            "feature_engineered_30cols": {
                "status": "Estimated",
                "assumptions": "Adds 13 int64/float64 lag, rolling, calendar, label, weight columns (+104 B/row over joined 17-col DF) and 1.5x peak working multiplier for groupby/sort/model matrix materialization.",
                "estimated_df_ram_gib": est_fe_df_gib,
                "estimated_peak_working_ram_gib": est_fe_working_gib,
            },
        },
    }

    os.makedirs(RESULTS_DIR, exist_ok=True)
    json_path = os.path.join(RESULTS_DIR, "experiment0_bigdata_justification.json")
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)

    csv_path = os.path.join(RESULTS_DIR, "experiment0_bigdata_justification.csv")
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        fieldnames = [
            "label", "status", "rows", "cols", "load_s", "groupby_s",
            "total_s", "df_memory_mib", "peak_rss_mib", "bytes_per_row_df", "bytes_per_row_peak_rss"
        ]
        w = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        w.writeheader()
        for r in pandas_subset_runs + [raw_2m]:
            w.writerow(r)

    print("\nSaved:", json_path)
    print("Saved:", csv_path)


if __name__ == "__main__":
    main()
