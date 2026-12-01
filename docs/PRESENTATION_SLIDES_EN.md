# Presentation Pitch Deck: Distributed Retail Demand Forecasting at Scale

**Target Time:** 15 Minutes (Strict academic presentation)  
**Transparency Standard:** Every slide explicitly separates **`[MEASURED]`** cluster outputs (EDA, ETL, Exp 2) from **`[ESTIMATED]`** analytical projections (Exp 0, 1, 3, 4, Cost).  
**Speaker Split:**
- **Thành (Slides 1–4, ~4.5 min):** Problem, 5V Analysis (`[MEASURED]`), Subset Strategy, Docker & Storage (`[ESTIMATED]`)
- **Tiến (Slides 5–8, ~4.5 min):** Calendar Window Feature Pipeline & Spark MLlib Models (`[MEASURED]` Exp 2)
- **Thiện (Slides 9–13, ~5.5 min):** Scalability Projections (`[ESTIMATED]` Exp 3 & 4), Cloud Cost, Limitations & Conclusion

---

## Slide 1: Title & Team Introduction (0.5 min) — *Speaker: Thành*

### Slide Content:
- **Title:** Distributed Retail Demand Forecasting at Scale
- **Subtitle:** End-to-End Big Data Architecture with Apache Spark 3.5.0 & Docker on the Corporación Favorita Dataset
- **Authors & Roles:**
  - **Nguyễn Quang Thành:** Data & Infrastructure Engineer
  - **Bùi Trần Tiến:** ML & Feature Engineer
  - **Phạm Ngọc Thiện:** System Performance, Report & Pitch Lead

> **Speaker Notes (Thành):**  
> *"Good morning professors and fellow students. Today our team presents our Big Data final project: Distributed Retail Demand Forecasting with Apache Spark on Docker. Throughout this talk, we clearly distinguish our measured Spark cluster results from our analytical scaling estimates."*

---

## Slide 2: Problem Statement & Big Data Justification (1.0 min) — *Speaker: Thành*

### Slide Content:
- **Business Problem:** Grocery retail requires balancing stockouts (lost sales) vs. over-forecasting (perishable food waste).
- **Experiment 0 — Why Pandas Fails (`[ESTIMATED]`):**
  - 10M subset fits raw in ~1.1 GB, but joins/windows expand peak RAM to ~3.5 GB.
  - Full **125.5M rows** require **~13.4 GB raw** and **>43 GB peak RAM** → OOM crash on typical 16 GB single-node machines.
- **Solution:** Distributed Apache Spark 3.5.0 on Docker (`1.2 GB` executors on a 7.2 GB host).

> **Speaker Notes (Thành):**  
> *"Single-node Pandas can hold our 10M subset in isolation, but our analytical scaling model estimates that loading and running window joins on the full 125.5M-row dataset requires over 43 GB peak RAM—causing an OOM crash on standard laptops. Spark solves this via partitioned execution and spill-to-disk."*

---

## Slide 3: Dataset Characterization: 5V Analysis (`[MEASURED]`) (1.5 min) — *Speaker: Thành*

### Slide Content (`[MEASURED]` from `01_eda.ipynb`):
- **Volume:** **125,497,040** rows in `train.csv` (~4.7 GB) + 5 auxiliary tables (`stores`, `items`, `transactions`, `oil`, `holidays_events`).
- **Variety:** 33 product families, 4,100 items, 54 stores across 22 cities, 5 store types (`A`–`E`), 17 clusters, daily oil prices & holidays.
- **Velocity:** Daily POS granularity from **2013-01-01 to 2017-08-15**.
- **Veracity:**
  - **7,795** negative `unit_sales` records (returns).
  - **21,657,651** (`17.26%`) `NULL` values in `onpromotion` before April 2014.
  - **43** missing weekend/holiday oil price days; sparse item-day matrix.
- **Value:** Prioritizes perishable goods (`1.25×` NWRMSLE weight) to cut waste and stockouts.

> **Speaker Notes (Thành):**  
> *"All 5V metrics on this slide were measured directly by Spark on the full 125.5-million-row raw dataset. Notice the data veracity issues: 21.6 million missing promotion flags before 2014 and 7,795 negative returns."*

---

## Slide 4: Stratified Subset, Docker Setup & Exp 1 Storage (`[ESTIMATED]`) (1.5 min) — *Speaker: Thành*

### Slide Content:
- **2D Stratified Subset (`[MEASURED]` in `02_subset_and_join.py`):**
  - *Time Filter:* `2016-01-01` to `2017-08-15` (clean `onpromotion`).
  - *Spatial Filter:* 10 representative stores spanning Types `A`–`E` and key cities/clusters.
  - *Output:* **10,075,199 rows** (`favorita_full_subset.parquet`).
- **Docker Cluster (`docker-compose.yml`):** 1 Master + up to 3 Workers (soft limit 2 CPUs / 3 GB; `1200m` JVM executor on 7.2 GB host) + JupyterLab.
- **Experiment 1 — CSV vs. Parquet (`[ESTIMATED]`, pending `experiment1_storage_benchmark.py`):**
  - Est. Footprint: ~1,420 MB CSV → ~385 MB Parquet (**~72.9% smaller**).
  - Est. Read I/O: ~298.5 s CSV → **74.0 s** Parquet (*anchored on Exp 2 `[MEASURED]` load*).

*(Visuals: `docs/images/chart1_storage_io.svg`, `docs/images/screenshots/spark_ui_executors.jpg`, `docs/images/screenshots/spark_master_3workers.jpg`)*

> **Speaker Notes (Thành):**  
> *"To keep time-series continuous while avoiding 21.6M missing promotions, we filtered 2016–2017 across 10 stratified stores, yielding 10.07M rows. Note that Experiment 1's CSV vs. Parquet comparison is marked Estimated pending our live benchmark script, with the 74-second Parquet load anchored on Tiến's measured Experiment 2 run."*

---

## Slide 5: Distributed Data Cleaning & Sparse Window Challenge (1.0 min) — *Speaker: Tiến*

### Slide Content:
- **6-Table Cleaning & Join (`[MEASURED]` pipeline):**
  - Clamp `unit_sales < 0` to `0`; forward-fill weekend `oil_price`; filter `transferred == False` holidays.
  - Exclude `transactions` from ML features to prevent same-day data leakage.
- **Handling Sparse POS Data:**
  - `train.csv` omits zero-sales days, so `F.lag(x, 7)` looks back 7 *rows*, not 7 *days*.
  - Solution: Map `date` to `day_idx` and use `Window.partitionBy(store_nbr, item_nbr).orderBy(day_idx).rangeBetween(...)`.

> **Speaker Notes (Tiến):**  
> *"Thank you, Thành. Because retail POS data omits zero-sale days, standard row-lag functions pull records from weeks earlier. We mapped dates to continuous integer day indices and used Spark calendar range windows."*

---

## Slide 6: Single-Shuffle Feature Engineering Pipeline (`[MEASURED]`) (1.0 min) — *Speaker: Tiến*

### Slide Content (`features.py` → **9,653,492 rows** after 28-day burn-in):
- **Single-Shuffle Optimization:**
  - All 5 window features (`lag_7`, `lag_14`, `lag_28`, `rolling_mean_7`, `rolling_mean_28`) share the exact same partition and order keys.
  - Spark executes **one `Exchange hashpartitioning`** + one sort in JVM (zero Python UDFs).
- **Calendar & Target Design:**
  - `is_payday` (15th and month-end Ecuadorian payroll dates), `is_weekend`, `day_of_week`.
  - Log target $\log(1 + \text{unit\_sales})$ with `weightCol = 1.25` for perishables (NWRMSLE).
- **Leakage-Free Split:** Train **9,354,342** (`≤ 2017-07-31`) | Test **299,150** (`2017-08-01`–`15`).

> **Speaker Notes (Tiến):**  
> *"By aligning the partition and sort spec across all five lag and rolling features, Spark computes them in a single network shuffle. We avoided Python UDFs completely due to driver/worker Python version differences."*

---

## Slide 7: Experiment 2 — Model Accuracy vs. Training Cost (`[MEASURED]`) (1.5 min) — *Speaker: Tiến*

### Slide Content (`[MEASURED]` from `experiment2_full.json`, 2 Workers / 4 Cores / 1.2 GB Exec):
- **Baseline (`rolling_mean_7`):** NWRMSLE = 0.6301 | RMSE = **17.82** | 0 s
- **Ridge Linear Regression:** NWRMSLE = 0.5481 | RMSE = 19.23 | **2.9 min** (`176.4 s`)
- **Random Forest (30 trees, depth 10):** NWRMSLE = **0.5229** | MAE = **4.211** | **21.6 min** (`1,295.3 s`) ★ *Sweet Spot*
- **GBT (30 iter, depth 6):** NWRMSLE = **0.5206** | RMSE = 19.03 | **186.8 min (~3.1 h)** (`11,211.4 s`)

*(Visual: `docs/images/chart2_model_tradeoff.svg`)*

> **Speaker Notes (Tiến):**  
> *"All metrics on this slide are directly measured from our Spark cluster. Random Forest cut NWRMSLE by 17% over baseline in 21.6 minutes. GBT gained only 0.45% more accuracy at 8.7× the runtime—over 3 hours—because GBT builds trees sequentially (~180 distributed passes with growing lineage and disk spill on 1.2 GB executors), whereas Random Forest builds all 30 trees in parallel."*

---

## Slide 8: Measured Feature Importances & Metric Insights (`[MEASURED]`) (1.0 min) — *Speaker: Tiến*

### Slide Content (`[MEASURED]` from Random Forest in `experiment2_full.json`):
- **Top Features:**
  1. `rolling_mean_7`: **45.37%**
  2. `rolling_mean_28`: **24.25%**
  3. `lag_7`: **14.27%**
  4. `lag_14`: **8.88%**
  5. `lag_28`: **4.56%**
  - *Combined Window Features:* **97.3%** of split importance!
- **Why Unit RMSE Increased Slightly:** Models minimize squared error in log space ($\log(1+y)$), acting like a geometric mean that favors relative error (NWRMSLE) over rare high-volume spikes.

> **Speaker Notes (Tiến):**  
> *"Our measured feature importances show that the five calendar-window features account for 97.3% of split decisions, confirming that our single-shuffle window stage drove the model's accuracy. Now Thiện will present our scalability projections and cost analysis."*

---

## Slide 9: Experiment 3 — Data Scalability Projection (`[ESTIMATED]`) (1.5 min) — *Speaker: Thiện*

### Slide Content (`[ESTIMATED]` pending `run_pipeline.py` live runs; 10M RF train anchored on Exp 2):
- **Setup:** Fixed 2 Workers (4 cores, `1.2 GB`/executor), Random Forest (`30 trees, depth 10`).
- **Projected Runtime Breakdown:**
  - **2M Rows (~1.92M feats):** **~330 s (~5.5 min)** | Est. Shuffle ~118 MB
  - **5M Rows (~4.79M feats):** **~804 s (~13.4 min)** | Est. Shuffle ~295 MB
  - **10M Rows (9.65M feats `[M]`):** **~1,568 s (~26.1 min)** *(Load `74.0 s` `[M]` + Train `1,295.3 s` `[M]` + Eval `13.5 s` `[M]` + Est. FE `185.2 s`)*
- **Analytical Insight:** Near-linear $O(N)$ scaling (~5× data → ~4.75× time), with RF training consuming ~82.5% of total pipeline time.

*(Visual: `docs/images/chart3_data_scalability.svg`)*

> **Speaker Notes (Thiện):**  
> *"Thank you, Tiến. For Experiment 3, live `run_pipeline.py` runs across 2M and 5M samples are still pending execution, so these numbers are transparently labeled Estimated, anchored on Tiến's measured 10M Random Forest run. Because Parquet scans and tree histogram aggregations scale linearly per partition, we project near-linear O(N) runtime growth."*

---

## Slide 10: Experiment 4 — Horizontal Resource Scaling (`[ESTIMATED]`) (1.5 min) — *Speaker: Thiện*

### Slide Content (`[ESTIMATED]` Amdahl's Law Projection; 2W anchored on Exp 2):
- **Model:** 10M subset RF pipeline across 1 (2C), 2 (4C), and 3 (6C) workers (`1.2 GB`/executor).
- **Amdahl's Law Projection ($s \approx 5\%$ serial + bridge shuffle contention):**
  - **1 Worker (2 cores, 1.2 GB):** **~49.8 min** (`1.00×` baseline)
  - **2 Workers (4 cores, 2.4 GB):** **~26.1 min** (**~1.90×** speedup, ~95% efficiency)
  - **3 Workers (6 cores, 3.6 GB):** **~18.5 min** (**~2.70×** speedup, ~90% efficiency)
- **Next Step:** Execute `scripts/run_experiments_3_and_4.sh` when Docker + data are mounted to capture live `pipeline_runs.csv` and Spark UI screenshots.

*(Visual: `docs/images/chart4_resource_scaling.svg`)*

> **Speaker Notes (Thiện):**  
> *"Similarly, Experiment 4 presents our Amdahl's Law horizontal scaling projection anchored on the 2-worker setup. Assuming ~5% non-parallel driver/DAG overhead and bridge network shuffle contention, scaling to 3 workers is projected to cut runtime to ~18.5 minutes (~2.70x speedup)."*

---

## Slide 11: Resource & Cloud Cost Analysis (`[ESTIMATED]`, Criteria B2) (1.0 min) — *Speaker: Thiện*

### Slide Content:
- **Local vs. Cloud Extrapolation (Full 125.5M Dataset):**
  - Local 2-worker setup (`1.2 GB` exec) took **21.6 min** for 9.35M RF training (`[MEASURED]`).
  - Projected Cloud Cluster for 125.5M rows (`[ESTIMATED]`): **1 Master + 8 Workers (`n2-standard-8`, 72 vCPUs, 288 GB RAM)** → **~38.5 min/day**.
- **Google Cloud Dataproc Cost (`[ESTIMATED]`, US-Central1, Nov 2026):**
  - `$0.4694/node-hr` (Compute + `$0.01/vCPU-hr` Dataproc) × 9 nodes = `$4.225/hr`.
  - **~$2.71 / daily batch run** → **~$81.30 USD / month**.
- **Hypothetical Business Impact (`[ESTIMATED]`):** Applying the `[MEASURED]` **17.0%** NWRMSLE drop to a hypothetical $300M perishable turnover (2.5% waste, $\eta=0.35$) yields **~$446k/year** projected waste reduction.

> **Speaker Notes (Thiện):**  
> *"In our cloud cost model, running the entire 125.5-million-row Random Forest pipeline daily on 9 GCP Dataproc `n2-standard-8` nodes is estimated at just $2.71 per run—or ~$81.30 per month—delivering massive ROI against even conservative perishable waste reduction."*

---

## Slide 12: Technical Limitations & Future Work (0.75 min) — *Speaker: Thiện*

### Slide Content:
- **Known Limitations:**
  - *One-step-ahead test lags:* Test days after Aug 7 use actual sales from Aug 1–7 (true 15-day forecast needs lags $\ge 16$ or recursion).
  - *Sales-only rows:* Zero-sale item-days are not materialized; `is_holiday` joined by date only.
  - *Pending Live Runs:* Exp 0, 1, 3, 4 require live cluster execution (`scripts/run_experiments_3_and_4.sh`).
- **Roadmap:** GBT lineage checkpointing (`setCheckpointDir`), Apache Kafka + Spark Structured Streaming, and horizon-safe lags ($\ge 16$).

> **Speaker Notes (Thiện):**  
> *"We explicitly acknowledge our limitations: one-step-ahead lags in the second week of test, missing zero-sale rows, and the pending live runs for Experiments 1, 3, and 4."*

---

## Slide 13: Conclusion (0.75 min) — *Speaker: Thiện*

### Slide Content:
- **Verified (`[MEASURED]`):**
  - Full 125.5M EDA + 10.07M stratified subset ETL + 9.65M single-shuffle calendar window features.
  - Random Forest is the Spark MLlib winner (**0.5229 NWRMSLE**, **21.6 min**) vs. GBT (**0.5206**, **3.1 h**).
- **Projected (`[ESTIMATED]`):**
  - Single-node Pandas OOM (>43 GB at 125.5M), Parquet ~4× I/O gain, $O(N)$ scaling, ~2.7× 3-worker speedup, and ~$81/month GCP cost.
- **Repository:** `https://github.com/quangthanhng/big_data_final`

> **Speaker Notes (Thiện):**  
> *"To conclude, we delivered a working Spark pipeline verified on 10M+ records and transparently separated measured metrics from analytical estimates. Thank you—we welcome your questions."*

---

## Slide 14: Q&A Preparation (Anticipated Examiner Questions)

1. **Q: Why are Experiments 1, 3, and 4 marked `[ESTIMATED]` instead of `[MEASURED]`?**  
   *Answer (Thiện):* In accordance with academic honesty, only numbers captured directly from live Spark cluster runs (`01_eda.ipynb`, `02_subset_and_join.ipynb`, and Tiến's `experiment2_full.json`) are marked `[MEASURED]`. Because our local host lacked the mounted raw Parquet data and live multi-worker runs for Exp 1, 3, and 4 could not be completed before freeze, we wrote the executable benchmark scripts (`experiment1_storage_benchmark.py`, `run_experiments_3_and_4.sh`), cleared synthetic logs, and strictly labeled all analytical projections `[ESTIMATED]`.
2. **Q: Why did GBT take 3.1 hours while Random Forest took 21.6 minutes in Experiment 2?**  
   *Answer (Tiến):* Directly measured in `experiment2_full.json`: RF builds all 30 trees in parallel per depth level. GBT is sequential—30 iterations × depth 6 requires ~180 sequential distributed passes, accumulating RDD lineage and spilling cache to disk on `1.2 GB` executors without checkpointing.
3. **Q: If Pandas can load 10M rows, why do you need Spark?**  
   *Answer (Thành):* Spark was required to scan and filter the **125.5M-row** raw `train.csv` (which exceeds 43 GB peak RAM in Pandas) and to execute Window shuffles and MLlib tree training inside strict `1.2 GB` memory-capped executors.
