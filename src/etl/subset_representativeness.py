"""
Subset Representativeness & Scale Verification (Task T10 & S12)
Author: Thành — Data & Infrastructure Engineer

Compares the 10-store stratified subset against all 54 stores across:
- Store types (A–E), clusters, cities
- Transaction volume, mean/std/median unit_sales, perishable ratio, promotion rate
- Product family mix (top families)
- Exact dataset row counts (train.csv, favorita_full_subset.parquet, post-burn-in rows)

Run inside jupyter-pyspark:
    spark-submit /home/jovyan/src/etl/subset_representativeness.py
"""

import csv
import json
import os
import time
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    StructField,
    StructType,
)

DATA_DIR = os.environ.get("DATA_DIR", "/home/jovyan/data")
SRC_DIR = os.environ.get("SRC_DIR", "/home/jovyan/src")
RESULTS_DIR = f"{SRC_DIR}/etl/results"

SELECTED_STORES = [44, 52, 11, 31, 30, 14, 3, 25, 28, 43]

TRAIN_SCHEMA = StructType([
    StructField("id", IntegerType(), True),
    StructField("date", DateType(), True),
    StructField("store_nbr", IntegerType(), True),
    StructField("item_nbr", IntegerType(), True),
    StructField("unit_sales", DoubleType(), True),
    StructField("onpromotion", BooleanType(), True),
])


def get_spark():
    master = os.environ.get("SPARK_MASTER", "spark://spark-master:7077")
    builder = (
        SparkSession.builder.appName("Subset_Representativeness_Analysis")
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


def main():
    t0 = time.time()
    spark = get_spark()
    time.sleep(2)

    train_raw = spark.read.csv(f"{DATA_DIR}/raw/train.csv", header=True, schema=TRAIN_SCHEMA)
    stores = spark.read.csv(f"{DATA_DIR}/raw/stores.csv", header=True, inferSchema=True)
    items = spark.read.csv(f"{DATA_DIR}/raw/items.csv", header=True, inferSchema=True)
    subset_pq = spark.read.parquet(f"{DATA_DIR}/processed/favorita_full_subset.parquet")

    # 1. Exact row counts (S12)
    raw_train_rows = train_raw.count()
    subset_rows = subset_pq.count()
    post_burnin_rows = subset_pq.filter(F.datediff(F.col("date"), F.lit("2016-01-01")) >= 28).count()
    train_split_rows = subset_pq.filter(
        (F.datediff(F.col("date"), F.lit("2016-01-01")) >= 28) & (F.col("date") <= F.lit("2017-07-31"))
    ).count()
    test_split_rows = subset_pq.filter(
        (F.col("date") >= F.lit("2017-08-01")) & (F.col("date") <= F.lit("2017-08-15"))
    ).count()

    # 2. Structural store metadata comparison (54 vs 10)
    total_stores = stores.count()
    total_clusters = stores.select("cluster").distinct().count()
    total_cities = stores.select("city").distinct().count()

    sub_stores = stores.filter(F.col("store_nbr").isin(SELECTED_STORES))
    sub_store_count = sub_stores.count()
    sub_clusters = sub_stores.select("cluster").distinct().count()
    sub_cities = sub_stores.select("city").distinct().count()

    type_all = {r["type"]: r["count"] for r in stores.groupBy("type").count().collect()}
    type_sub = {r["type"]: r["count"] for r in sub_stores.groupBy("type").count().collect()}
    type_dist = []
    for t in sorted(type_all.keys()):
        c_all = type_all[t]
        c_sub = type_sub.get(t, 0)
        type_dist.append({
            "store_type": t,
            "all_54_count": c_all,
            "all_54_pct": round(c_all / total_stores * 100, 2),
            "subset_10_count": c_sub,
            "subset_10_pct": round(c_sub / sub_store_count * 100, 2),
        })

    # 3. 2016-2017 transactional & item-mix comparison (54 stores vs 10 stores)
    train_2016_2017 = (
        train_raw.filter((F.col("date") >= "2016-01-01") & (F.col("date") <= "2017-08-15"))
        .withColumn("unit_sales_clean", F.when(F.col("unit_sales") < 0, 0.0).otherwise(F.col("unit_sales")))
        .withColumn("is_subset_store", F.col("store_nbr").isin(SELECTED_STORES))
        .join(F.broadcast(items.select("item_nbr", "family", "perishable")), on="item_nbr", how="inner")
    )

    def summarize(df_in):
        agg = df_in.agg(
            F.count("*").alias("rows"),
            F.countDistinct("item_nbr").alias("distinct_items"),
            F.countDistinct("family").alias("distinct_families"),
            F.avg("unit_sales_clean").alias("mean_unit_sales"),
            F.stddev("unit_sales_clean").alias("std_unit_sales"),
            F.percentile_approx("unit_sales_clean", 0.5).alias("median_unit_sales"),
            F.avg(F.col("perishable").cast("double")).alias("perishable_ratio"),
            F.avg(F.col("onpromotion").cast("double")).alias("promo_ratio"),
            F.sum("unit_sales_clean").alias("total_unit_sales"),
        ).first()
        return {
            "rows": int(agg["rows"]),
            "distinct_items": int(agg["distinct_items"]),
            "distinct_families": int(agg["distinct_families"]),
            "mean_unit_sales": round(float(agg["mean_unit_sales"]), 4),
            "std_unit_sales": round(float(agg["std_unit_sales"]), 4),
            "median_unit_sales": round(float(agg["median_unit_sales"]), 4),
            "perishable_pct": round(float(agg["perishable_ratio"]) * 100, 2),
            "onpromotion_pct": round(float(agg["promo_ratio"]) * 100, 2),
            "total_unit_sales": round(float(agg["total_unit_sales"]), 2),
        }

    all_54_stats = summarize(train_2016_2017)
    sub_10_stats = summarize(train_2016_2017.filter(F.col("is_subset_store")))

    # Top 8 families distribution comparison
    fam_all = {
        r["family"]: r["cnt"]
        for r in train_2016_2017.groupBy("family").agg(F.count("*").alias("cnt")).collect()
    }
    fam_sub = {
        r["family"]: r["cnt"]
        for r in train_2016_2017.filter(F.col("is_subset_store")).groupBy("family").agg(F.count("*").alias("cnt")).collect()
    }
    top_families = sorted(fam_all.keys(), key=lambda k: fam_all[k], reverse=True)[:8]
    family_comparison = []
    for fam in top_families:
        family_comparison.append({
            "family": fam,
            "all_54_pct": round(fam_all[fam] / all_54_stats["rows"] * 100, 2),
            "subset_10_pct": round(fam_sub.get(fam, 0) / sub_10_stats["rows"] * 100, 2),
        })

    # Per-store summary for the 10 selected stores
    per_store_rows = (
        subset_pq.groupBy("store_nbr", "city", "store_type", "cluster")
        .agg(
            F.count("*").alias("rows"),
            F.round(F.avg("unit_sales"), 3).alias("mean_unit_sales"),
            F.round(F.avg(F.col("perishable").cast("double")) * 100, 2).alias("perishable_pct"),
        )
        .orderBy("store_type", "store_nbr")
        .collect()
    )
    per_store = [r.asDict() for r in per_store_rows]

    payload = {
        "run_at": datetime.now().isoformat(timespec="seconds"),
        "elapsed_s": round(time.time() - t0, 2),
        "dataset_counts": {
            "raw_train_csv_rows": raw_train_rows,
            "subset_parquet_rows": subset_rows,
            "post_burnin_feature_rows": post_burnin_rows,
            "train_split_rows": train_split_rows,
            "test_split_rows": test_split_rows,
        },
        "store_coverage": {
            "all_stores": total_stores,
            "subset_stores": sub_store_count,
            "all_clusters": total_clusters,
            "subset_clusters": sub_clusters,
            "all_cities": total_cities,
            "subset_cities": sub_cities,
            "type_distribution": type_dist,
        },
        "period_2016_2017_comparison": {
            "all_54_stores": all_54_stats,
            "subset_10_stores": sub_10_stats,
            "subset_share_of_rows_pct": round(sub_10_stats["rows"] / all_54_stats["rows"] * 100, 2),
            "subset_share_of_sales_pct": round(sub_10_stats["total_unit_sales"] / all_54_stats["total_unit_sales"] * 100, 2),
        },
        "top_families_comparison": family_comparison,
        "selected_stores_detail": per_store,
    }

    os.makedirs(RESULTS_DIR, exist_ok=True)
    json_path = os.path.join(RESULTS_DIR, "subset_representativeness.json")
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)

    csv_path = os.path.join(RESULTS_DIR, "subset_representativeness_summary.csv")
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["metric", "all_54_stores_2016_2017", "subset_10_stores_2016_2017"])
        w.writerow(["stores_count", total_stores, sub_store_count])
        w.writerow(["store_types_covered", len(type_all), len([x for x in type_dist if x["subset_10_count"] > 0])])
        w.writerow(["clusters_covered", total_clusters, sub_clusters])
        w.writerow(["cities_covered", total_cities, sub_cities])
        w.writerow(["rows_2016_2017", all_54_stats["rows"], sub_10_stats["rows"]])
        w.writerow(["distinct_items", all_54_stats["distinct_items"], sub_10_stats["distinct_items"]])
        w.writerow(["mean_unit_sales", all_54_stats["mean_unit_sales"], sub_10_stats["mean_unit_sales"]])
        w.writerow(["median_unit_sales", all_54_stats["median_unit_sales"], sub_10_stats["median_unit_sales"]])
        w.writerow(["perishable_pct", all_54_stats["perishable_pct"], sub_10_stats["perishable_pct"]])
        w.writerow(["onpromotion_pct", all_54_stats["onpromotion_pct"], sub_10_stats["onpromotion_pct"]])

    print(json.dumps(payload, indent=2, ensure_ascii=False))
    spark.stop()


if __name__ == "__main__":
    main()
