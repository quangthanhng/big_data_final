# Presentation Pitch Deck: Distributed Retail Demand Forecasting at Scale

**Target Time:** 15 Minutes (Strict academic presentation)  
**Transparency Standard:** Every slide explicitly separates **`[MEASURED]`** cluster outputs (EDA, ETL, Exp 0 subset, Exp 1, Exp 2, Exp 3, Exp 4) from **`[ESTIMATED]`** projections (125.5M Pandas OOM, Cloud Cost, Financial Model).  
**Speaker Split:**
- **Thành (Slides 1–4, ~4.5 min):** Problem, 5V Analysis (`[MEASURED]`), Subset Strategy, Docker & Storage (`[MEASURED]` Exp 1)
- **Tiến (Slides 5–8, ~4.5 min):** Calendar Window Feature Pipeline & Spark MLlib Models (`[MEASURED]` Exp 2)
- **Thiện (Slides 9–13, ~5.5 min):** Data Scalability (`[MEASURED]` Exp 3), Resource Scaling (`[MEASURED]` Exp 4), Cloud Cost & Conclusion

---

## Slide 1: Title & Team Introduction (0.5 min) — *Speaker: Thành*

### Slide Content:
- **Title:** Distributed Retail Demand Forecasting at Scale
- **Subtitle:** End-to-End Big Data Architecture with Apache Spark 3.5.0 & Docker on the Corporación Favorita Dataset
- **Authors & Roles:**
  - **Nguyễn Quang Thành:** Data & Infrastructure Engineer
  - **Bùi Trần Tiến:** ML & Feature Engineer
  - **Phạm Ngọc Thiện:** System Performance & Scaling Lead
  - **Hồ Hoàng Sơn:** Documentation, Verification & Presentation Lead

> **Speaker Notes (Thành):**  
> *"Good morning professors and fellow students. Today our team presents our Big Data final project: Distributed Retail Demand Forecasting with Apache Spark on Docker. Throughout this talk, we clearly distinguish our measured Spark cluster results from our analytical scaling estimates."*

---

## Slide 2: Problem Statement & Big Data Justification (1.0 min) — *Speaker: Thành*

### Slide Content:
- **Business Problem:** Grocery retail requires balancing stockouts (lost sales) vs. over-forecasting (perishable food waste).
- **Experiment 0 — Single-Node Pandas Scaling (`[MEASURED]` 1%–100% + `[ESTIMATED]` 125.5M):**
  - On the **10.07M subset (`[MEASURED]`)**, Pandas *still runs*: **2.93 GB Peak RSS** (`3.55 GB` DF RAM) in **13.72 s** (load + 1 rolling sort).
  - Extrapolating to **125.5M rows (`[ESTIMATED]`)**: **~35.6 GB Peak RSS** raw (`~43.2 GB` DF) → **~51.6 GB Peak RSS** (`~62.7 GB` DF) post-FE + sort/shuffle → **OOM crash** on 16–32 GB machines.
- **Solution:** Distributed Apache Spark 3.5.0 on Docker (`1.2 GB` executors on a 7.2 GB host).

> **Speaker Notes (Thành):**  
> *"We tested Pandas directly on our 10-million-row subset: honestly, it still runs in 13.7 seconds using 2.9 GB Peak RSS. However, extrapolating to the full 125.5 million rows plus feature engineering and sort/shuffle buffers projects over 51 GB Peak RSS—crashing standard 16–32 GB workstations. That is why distributed Spark is essential."*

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

## Slide 4: Stratified Subset, Docker Setup & Exp 1 Storage (`[MEASURED]`) (1.5 min) — *Speaker: Thành*

### Slide Content:
- **2D Stratified Subset (`[MEASURED]` in `02_subset_and_join.py` & `subset_representativeness.py`):**
  - *Time Filter:* `2016-01-01` to `2017-08-15` (clean `onpromotion`).
  - *Spatial Filter:* 10 representative stores spanning Types `A`–`E` and key cities/clusters (`99.7%` SKUs, `100%` families).
  - *Output:* **10,075,199 rows** (`favorita_full_subset.parquet`).
- **Docker Cluster (`docker-compose.yml`):** 1 Master + 3 Workers (`3G` configured / `1200m` actual JVM executor on host) + JupyterLab.
- **Experiment 1 — CSV vs. Parquet (`[MEASURED]` in `experiment1_storage_benchmark.json`, 3 runs):**
  - **Disk Footprint:** `933.85 MB` CSV → `143.10 MB` Parquet (**↓ 84.68% / 6.53× smaller**).
  - **Query A (Full Scan):** `16.22 s` → **`1.09 s` median (14.88× faster)**.
  - **Query B (Date Filter):** `13.14 s` → **`0.46 s` median (28.57× faster)**.

*(Visuals: `docs/images/chart1_storage_io.svg`, `docs/images/screenshots/spark_ui_executors.jpg`, `docs/images/screenshots/spark_master_3workers.jpg`)*

> **Speaker Notes (Thành):**  
> *"To keep time-series continuous while avoiding 21.6M missing promotions, we filtered 2016–2017 across 10 stratified stores, yielding 10.07M rows. In Experiment 1, measured across 3 runs on our 3-worker Spark cluster, Snappy Parquet reduced disk footprint by 84.7% and sped up queries by 14.9× on full scans and 28.6× on filtered scans via predicate pushdown."*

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
  - Spark executes **one `Exchange hashpartitioning`** + one sort in JVM (`143.0 MiB` shuffle across `10.07M` records; zero Python UDFs).

*(Visual: `docs/images/spark_ui_exp3_sql_dag.png`)*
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
> *"All metrics on this slide are directly measured from our Spark cluster. Random Forest cut NWRMSLE by 17% over baseline in 21.6 minutes. GBT gained only 0.45% more accuracy at 8.7× the runtime—over 3 hours—because GBT builds trees sequentially (~180 distributed passes with growing uncheckpointed RDD lineage on 1.2 GB executors), whereas Random Forest builds all 30 trees in parallel."*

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
> *"Our measured feature importances show that the five calendar-window features account for 97.3% of split decisions, confirming that our single-shuffle window stage drove the model's accuracy. Now Thiện will present our measured scalability benchmarks and cost analysis."*

---

## Slide 9: Experiment 3 — Data Scalability Benchmark (`[MEASURED]`) (1.5 min) — *Speaker: Thiện*

### Slide Content (`[MEASURED]` in `pipeline_runs.csv` — 2 Workers, 4 Cores, `1200m` Exec, RF):
- **Measured End-to-End Runtime Breakdown:**
  - **2M Target (`1.90M` feats):** **`98.90 s` (1.65 min)** *(Read `4.1s` | FE `17.6s` | Train `73.8s` | Eval `3.2s`)* | NWRMSLE: `0.5216`
  - **5M Target (`4.78M` feats):** **`221.49 s` (3.69 min)** *(Read `3.3s` | FE `23.9s` | Train `191.4s` | Eval `2.7s`)* | NWRMSLE: `0.5252`
  - **10M Target (`9.59M` feats):** **`433.41 s` (7.22 min)** *(Read `3.3s` | FE `32.3s` | Train `391.5s` | Eval `6.2s`)* | NWRMSLE: **`0.5234`** (RMSE ↓ `21.09` → `19.72`)
- **Measured Insights:** **5.06×** feature rows → **4.38×** total runtime (sub-linear overhead amortization). RF training dominates (**74.6%–90.3%**), while Window FE scales just **1.83×**.

*(Visual: `docs/images/chart3_data_scalability.svg`)*

> **Speaker Notes (Thiện):**  
> *"Thank you, Tiến. In Experiment 3, we executed the end-to-end pipeline live across 2M, 5M, and 10M subsets on 2 workers. Scaling rows by 5.06× increased total runtime by only 4.38×—from 98.9 seconds to 433.4 seconds—while Single-Shuffle Window FE grew by just 1.83× and RMSE improved steadily from 21.09 down to 19.72."*

---

## Slide 10: Experiment 4 — Horizontal Resource Scaling (`[MEASURED]`) (1.5 min) — *Speaker: Thiện*

### Slide Content (`[MEASURED]` in `pipeline_runs.csv` — 9.65M Feats on 4-CPU / 5.78 GiB Docker VM):
- **Measured Results:**
  - **1 Worker (`2` cores, `1.2 GB`):** **`519.51 s` (8.66 min)** | **`1.00×` baseline**
  - **2 Workers (`4` cores, `2.4 GB`):** **`432.02 s` (7.20 min)** | **`1.20×` speedup** ★ *Optimal (4/4 Host CPUs)*
  - **3 Workers (`6` vCPUs, `3.6 GB`):** **`527.42 s` (8.79 min)** | **`0.985×`** *(Slower than 2W!)*
- **Key Systems Finding:**
  - Matching 2 workers (`4` cores) to the **4 physical VM CPUs** cuts FE by 23.3% and RF training by 16.1%.
  - Scaling to 3 workers (`6` vCPUs on `4` physical CPUs) triggers **CPU oversubscription**, context-switching, and 3-way bridge shuffle overhead—proving real scaling beyond host cores requires separate physical nodes.

*(Visuals: `docs/images/chart4_resource_scaling.svg`, `docs/images/spark_ui_exp4_1w_stages.png`, `docs/images/spark_ui_exp4_2w_stages.png`, `docs/images/spark_ui_exp4_3w_stages.png`, `docs/images/spark_ui_exp4_3w_executors.png`)*

> **Speaker Notes (Thiện):**  
> *"Experiment 4 revealed a textbook distributed systems insight on a single Docker host. Moving from 1 to 2 workers matched the VM's 4 physical CPUs and achieved our fastest runtime of 432 seconds (1.20× speedup). However, adding a 3rd worker oversubscribed 6 virtual cores onto 4 physical CPUs and added 3-way bridge shuffle overhead, slowing execution to 527 seconds."*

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
  - *Hardware & Single-Host Ceiling:* `1.2 GB` executors vs. `3G` compose config; 4-CPU VM limits 3-worker horizontal scaling (`6 > 4` vCPUs).
- **Roadmap:** Multi-node Cloud Dataproc benchmark, GBT checkpointing (`setCheckpointDir`), Apache Kafka + Spark Structured Streaming, and horizon-safe lags ($\ge 16$).

> **Speaker Notes (Thiện):**  
> *"We explicitly acknowledge our limitations: one-step-ahead lags in week 2 of test, missing zero-sale rows, and single-host CPU limits when co-locating 3 workers on 4 physical CPUs."*

---

## Slide 13: Conclusion (0.75 min) — *Speaker: Thiện*

### Slide Content:
- **Verified (`[MEASURED]`):**
  - Exp 0 Pandas subset (`2.93 GB` RSS at 10M) + full 125.5M EDA + 10.07M ETL + **84.7% smaller / 14.9×–28.6× faster** Parquet (Exp 1).
  - Random Forest winner (**0.5229 NWRMSLE**, **21.6 min**) vs. GBT (**3.1 h**) (Exp 2); **$O(N)$ sub-linear scaling** (`98.9s` → `433.4s`, Exp 3); **2-worker optimum** on 4-CPU host (`432.0s`, `1.20×`, Exp 4).
- **Projected (`[ESTIMATED]`):**
  - 125.5M + FE Pandas OOM (**~51.6 GB Peak RSS**) and ~$81/month GCP Dataproc cost.
- **Repository:** `https://github.com/quangthanhng/big_data_final`

> **Speaker Notes (Thiện):**  
> *"To conclude, all five experiments were measured end-to-end on Spark and transparently separated from our 125.5M and cloud cost estimates. Thank you—we welcome your questions."*

---

## Slide 14: Q&A Preparation (Anticipated Examiner Questions)

1. **Q: Why was 3 workers slower than 2 workers in Experiment 4 (`527.4 s` vs. `432.0 s`)?**  
   *Answer (Thiện):* Directly verified by `docker info`: our Docker Desktop VM has only `4` physical CPUs (`5.784 GiB` RAM). Two workers (`4` cores) saturate physical CPUs 1-to-1 and achieve our fastest time (`432.0 s`, `1.20×` speedup). Three workers (`6` virtual cores) oversubscribe the 4 physical CPUs, causing thread context-switching and 3-way bridge-network shuffle overhead. True linear horizontal scaling requires separate physical cluster nodes.
2. **Q: Why did GBT take 3.1 hours while Random Forest took 21.6 minutes in Experiment 2?**  
   *Answer (Tiến):* Directly measured in `experiment2_full.json`: RF builds all 30 trees in parallel per depth level. GBT is sequential—30 iterations × depth 6 requires ~180 sequential distributed passes, accumulating uncheckpointed RDD lineage across ~180 passes on `1.2 GB` executors.
3. **Q: Pandas ran 10M rows in 13.7 s — why do you still need Spark?**  
   *Answer (Thành):* We verified honestly in Exp 0 that Pandas finishes the already-filtered 10M subset in 13.7 s (`2.93 GB` RSS), but Spark was mandatory to scan and filter the **125.5M-row** raw dataset (`~35.6 GB` Peak RSS before FE, **`~51.6 GB` Peak RSS** post-FE + sort/shuffle in Pandas) and to train tree models inside `1.2 GB` memory-capped executors.
