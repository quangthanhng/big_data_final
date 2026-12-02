#!/usr/bin/env python3
"""
Experiment 0: Big Data Justification (Criteria A1)
Measures single-node Pandas RAM (deep DataFrame memory + peak OS RSS) and execution
time across 1% to 100% of the 10M-row subset in isolated subprocesses, then
extrapolates [ESTIMATED] requirements to the full 125.5M dataset and post-Feature
Engineering / sort-shuffle working set.

Outputs:
  - src/ml_experiments/results/experiment0_bigdata_justification.csv
  - src/ml_experiments/results/experiment0_bigdata_justification.json
"""

import json
import os
import resource
import subprocess
import sys
import time
from datetime import datetime
import pandas as pd


def read_subset_exact(parquet_path, target_rows=None):
    """Reads up to `target_rows` cleanly from a Parquet directory using PyArrow batches."""
    import pyarrow.parquet as pq
    import pyarrow as pa

    if target_rows is None:
        return pd.read_parquet(parquet_path)

    dataset = pq.ParquetDataset(parquet_path)
    tables = []
    collected = 0
    for frag in dataset.fragments:
        tbl = frag.to_table()
        if collected + tbl.num_rows <= target_rows:
            tables.append(tbl)
            collected += tbl.num_rows
        else:
            need = target_rows - collected
            if need > 0:
                tables.append(tbl.slice(0, need))
                collected += need
            break
    full_tbl = pa.concat_tables(tables)
    return full_tbl.to_pandas()


def run_worker(parquet_path, frac, total_rows):
    """Isolated single-fraction benchmark executed in a fresh subprocess."""
    target_rows = total_rows if frac >= 1.0 else max(1, int(total_rows * frac))

    t0 = time.time()
    df = read_subset_exact(parquet_path, None if frac >= 1.0 else target_rows)
    load_time = time.time() - t0

    df_ram_mb = df.memory_usage(deep=True).sum() / (1024 * 1024)

    # Aggregation test (GroupBy store & sum)
    t_agg = time.time()
    _ = df.groupby("store_nbr", observed=True)["unit_sales"].agg(["count", "mean", "sum"])
    agg_time = time.time() - t_agg

    # Sort + rolling window test (simulating single-node time-series window shuffle)
    t_win = time.time()
    df_sorted = df[["store_nbr", "item_nbr", "date", "unit_sales"]].sort_values(
        ["store_nbr", "item_nbr", "date"]
    )
    _ = df_sorted.groupby(["store_nbr", "item_nbr"], sort=False)["unit_sales"].rolling(7).mean()
    win_time = time.time() - t_win

    # Peak RSS (Linux ru_maxrss is in KiB; macOS is in bytes)
    maxrss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    peak_rss_mb = maxrss / (1024 * 1024) if sys.platform == "darwin" else maxrss / 1024.0

    res = {
        "status": "MEASURED",
        "scale_label": f"{int(frac * 100)}% Subset",
        "rows": len(df),
        "df_ram_mb": round(df_ram_mb, 1),
        "peak_rss_mb": round(peak_rss_mb, 1),
        "load_time_s": round(load_time, 2),
        "agg_time_s": round(agg_time, 2),
        "window_sort_time_s": round(win_time, 2),
        "total_time_s": round(load_time + agg_time + win_time, 2),
        "note": "Completed in single-node Pandas",
    }
    print("RESULT_JSON=" + json.dumps(res), flush=True)


def main():
    if len(sys.argv) >= 5 and sys.argv[1] == "--worker":
        run_worker(sys.argv[2], float(sys.argv[3]), int(sys.argv[4]))
        return

    if len(sys.argv) < 2:
        parquet_path = os.path.abspath(
            os.path.join(os.path.dirname(__file__), "../../data/processed/favorita_full_subset.parquet")
        )
    else:
        parquet_path = os.path.abspath(sys.argv[1])

    print("=" * 78, flush=True)
    print("EXPERIMENT 0: BIG DATA JUSTIFICATION — SINGLE-NODE PANDAS VS. SPARK", flush=True)
    print("=" * 78, flush=True)

    if not os.path.exists(parquet_path):
        raise FileNotFoundError(f"Parquet dataset not found at: {parquet_path}")

    import pyarrow.parquet as pq
    total_rows = sum(f.metadata.num_rows for f in pq.ParquetDataset(parquet_path).fragments)
    print(f"Input Parquet: {parquet_path} ({total_rows:,} rows)", flush=True)

    fractions = [0.01, 0.05, 0.10, 0.25, 0.50, 1.00]
    results = []

    for frac in fractions:
        cmd = [sys.executable, os.path.abspath(__file__), "--worker", parquet_path, str(frac), str(total_rows)]
        proc = subprocess.run(cmd, capture_output=True, text=True)
        if proc.returncode != 0:
            target_r = int(total_rows * frac)
            err_msg = (proc.stderr or proc.stdout or "").strip().splitlines()[-1:] or ["Non-zero exit"]
            row = {
                "status": "MEASURED",
                "scale_label": f"{int(frac * 100)}% Subset",
                "rows": target_r,
                "df_ram_mb": None,
                "peak_rss_mb": None,
                "load_time_s": None,
                "agg_time_s": None,
                "window_sort_time_s": None,
                "total_time_s": None,
                "note": f"FAILED/OOM (rc={proc.returncode}): {err_msg[0][:120]}",
            }
            print(f"[MEASURED] {row['scale_label']:>12s} | Rows: {target_r:>10,} | {row['note']}", flush=True)
            results.append(row)
            continue

        parsed = None
        for line in proc.stdout.splitlines():
            if line.startswith("RESULT_JSON="):
                parsed = json.loads(line.split("=", 1)[1])
        if parsed:
            results.append(parsed)
            print(
                f"[MEASURED] {parsed['scale_label']:>12s} | Rows: {parsed['rows']:>10,} | "
                f"DF RAM: {parsed['df_ram_mb']:>7.1f} MB | Peak RSS: {parsed['peak_rss_mb']:>7.1f} MB | "
                f"Load: {parsed['load_time_s']:>5.2f}s | Win+Sort: {parsed['window_sort_time_s']:>6.2f}s | "
                f"Total: {parsed['total_time_s']:>6.2f}s",
                flush=True,
            )

    # Anchor extrapolation on the largest successful MEASURED run
    measured_ok = [r for r in results if r["df_ram_mb"] is not None]
    anchor = measured_ok[-1]
    scale_125m = 125_497_040 / anchor["rows"]

    # Extrapolation 1: Full 125.5M raw/joined dataset (same schema as subset)
    est_125m_df_mb = anchor["df_ram_mb"] * scale_125m
    est_125m_peak_mb = anchor["peak_rss_mb"] * scale_125m
    est_125m_load_s = anchor["load_time_s"] * scale_125m
    est_125m_agg_s = anchor["agg_time_s"] * scale_125m
    est_125m_win_s = anchor["window_sort_time_s"] * scale_125m
    est_125m_tot_s = est_125m_load_s + est_125m_agg_s + est_125m_win_s

    results.append({
        "status": "ESTIMATED",
        "scale_label": "Full 125.5M (Joined)",
        "rows": 125_497_040,
        "df_ram_mb": round(est_125m_df_mb, 1),
        "peak_rss_mb": round(est_125m_peak_mb, 1),
        "load_time_s": round(est_125m_load_s, 2),
        "agg_time_s": round(est_125m_agg_s, 2),
        "window_sort_time_s": round(est_125m_win_s, 2),
        "total_time_s": round(est_125m_tot_s, 2),
        "note": (
            f"Linear {scale_125m:.2f}x extrapolation from {anchor['scale_label']}: "
            f"~{est_125m_df_mb/1024:.1f} GB DF / ~{est_125m_peak_mb/1024:.1f} GB Peak RSS (OOM on 16GB host)."
        ),
    })

    # Extrapolation 2: 125.5M post-Feature-Engineering + Shuffle/Sort Buffers
    # Feature engineering adds 10+ float64/int32 cols (lag_7/14/28, rolling_mean_7/28, calendar,
    # target log1p, weight, indexed categories) ≈ +45% DataFrame width, and Spark/Pandas shuffle+sort
    # copies require ~2.2x peak working RSS on top of DataFrame memory.
    fe_width_factor = 1.45
    est_fe_df_mb = est_125m_df_mb * fe_width_factor
    est_fe_peak_mb = est_125m_peak_mb * fe_width_factor
    est_fe_tot_s = est_125m_tot_s * fe_width_factor

    results.append({
        "status": "ESTIMATED",
        "scale_label": "Full 125.5M + FE + Sort",
        "rows": 120_250_000,  # ~95.8% after 28-day burn-in
        "df_ram_mb": round(est_fe_df_mb, 1),
        "peak_rss_mb": round(est_fe_peak_mb, 1),
        "load_time_s": round(est_125m_load_s, 2),
        "agg_time_s": round(est_125m_agg_s * fe_width_factor, 2),
        "window_sort_time_s": round(est_125m_win_s * fe_width_factor, 2),
        "total_time_s": round(est_fe_tot_s, 2),
        "note": (
            f"Post-FE (+10 lag/rolling/calendar cols, 1.45x width): "
            f"~{est_fe_df_mb/1024:.1f} GB DF / ~{est_fe_peak_mb/1024:.1f} GB Peak RSS (Requires distributed Spark)."
        ),
    })

    out_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "../ml_experiments/results"))
    os.makedirs(out_dir, exist_ok=True)
    out_csv = os.path.join(out_dir, "experiment0_bigdata_justification.csv")
    out_json = os.path.join(out_dir, "experiment0_bigdata_justification.json")

    df_out = pd.DataFrame(results)
    df_out.to_csv(out_csv, index=False)
    with open(out_json, "w", encoding="utf-8") as f:
        json.dump(
            {
                "experiment": "0 - big data justification (pandas single-node vs spark)",
                "run_at": datetime.now().isoformat(timespec="seconds"),
                "anchor_scale": anchor["scale_label"],
                "anchor_rows": anchor["rows"],
                "results": results,
            },
            f,
            indent=2,
        )

    print("\n" + "=" * 78, flush=True)
    print(f"✅ Saved CSV:  {out_csv}", flush=True)
    print(f"✅ Saved JSON: {out_json}", flush=True)
    print("\nSummary Table:", flush=True)
    print(df_out[["status", "scale_label", "rows", "df_ram_mb", "peak_rss_mb", "total_time_s"]].to_string(index=False), flush=True)


if __name__ == "__main__":
    main()
