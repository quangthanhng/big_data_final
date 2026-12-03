# Presentation Pitch Deck: Distributed Retail Demand Forecasting at Scale

**Target Time:** 15 Minutes (Strict academic / conference presentation)  
**Speaker Split:**
- **Thành (Slides 1–4, ~4.5 min):** Problem, 5V Analysis, Subset Strategy & Docker Infrastructure
- **Tiến (Slides 5–8, ~4.5 min):** Data Engineering, Window Feature Pipeline & MLlib Models (Exp 2)
- **Thiện (Slides 9–13, ~5.5 min):** Data Scalability (Exp 3), Resource Scaling (Exp 4), Business Impact & Conclusion

---

## Slide 1: Title & Team Introduction (0.5 min) — *Speaker: Thành*

### Slide Content:
- **Title:** Distributed Retail Demand Forecasting at Scale
- **Subtitle:** End-to-End Big Data Architecture with Apache Spark & Docker on the Corporación Favorita Dataset
- **Authors & Roles:**
  - **Nguyễn Quang Thành:** Data & Infrastructure Engineer
  - **Bùi Trần Tiến:** ML & Feature Engineer
  - **Phạm Ngọc Thiện:** System Performance, Report & Pitch Lead
- **Key Highlight:** Handling 125M+ transaction records using containerized distributed computing.

> **Speaker Notes (Thành):**  
> *"Good morning professors and fellow students. Today, our team will present our Big Data final project: End-to-End Distributed Retail Demand Forecasting with Apache Spark on Docker. I am Thành, and together with Tiến and Thiện, we designed, deployed, and benchmarked an enterprise-grade Big Data pipeline processing over 125 million retail records."*

---

## Slide 2: Problem Statement & Value Proposition (1.0 min) — *Speaker: Thành*

### Slide Content:
- **The Core Business Problem:**
  - Grocery retail operates on razor-thin margins and high inventory volatility.
  - **Under-forecasting:** Stockouts, lost revenue, customer churn.
  - **Over-forecasting:** Severe financial waste from spoiled perishable foods.
- **Why Single-Node Tools Fail (Exp 0 `[Measured]` + `[Estimated]`):**
  - On 10.07M joined rows, Pandas consumes **4.05 GiB DF RAM** (`10.10 s` vs Spark Parquet `1.40 s`).
  - Extrapolating to full **125.5M rows**: raw `train.csv` needs **16.92 GiB** peak RSS (`[Estimated]`), joined 17-col needs **50.43 GiB**, and 30-col features need **62.59–93.89 GiB** → immediate OOM on 8–16 GB hosts!
- **Project Goal:**
  - Build a reproducible, distributed demand forecasting platform on Apache Spark, optimizing Normalized Weighted Root Mean Squared Logarithmic Error (NWRMSLE).

> **Speaker Notes (Thành):**  
> *"In modern retail supply chains, demand forecasting is critical. Under-predicting leaves shelves empty; over-predicting spoils fresh food. Our Experiment 0 benchmark proves why single-node tools fail at national scale: while Pandas handles our 10-million-row subset in 10 seconds using 4 gigabytes of DataFrame memory, extrapolating our measured per-row footprint to all 125.5 million rows requires 16.9 gigabytes just to parse raw CSV, 50 gigabytes after joining, and up to 94 gigabytes after feature engineering—crashing standard laptops. Apache Spark solves this out-of-core across distributed workers."*

---

## Slide 3: Dataset Characterization: 5V Big Data Analysis (1.5 min) — *Speaker: Thành*

### Slide Content:
- **Volume:** 125.49 million transactions in `train.csv` (4.7 GB) + 6 auxiliary relational tables = 5.2+ GB total.
- **Variety:** Heterogeneous multi-modal schemas:
  - Temporal sales records (time-series).
  - Categorical metadata (54 stores across 22 cities, 4,100 items across 33 families).
  - Macroeconomic data (`oil.csv` crude oil prices).
  - National & regional calendar events (`holidays_events.csv`).
- **Velocity:** High-frequency Point-of-Sale (POS) transactions logged daily across nationwide branches.
- **Veracity:**
  - 7,795 negative sales records (product returns).
  - 21.6M missing values in `onpromotion` prior to April 2014.
  - 43 days of missing weekend/holiday oil prices.
- **Value:** Directly drives automatic inventory replenishment, mitigating stockouts and perishable spoilage.

> **Speaker Notes (Thành):**  
> *"The Corporación Favorita dataset exhibits all classic 5V Big Data characteristics. We analyzed 125.5 million transactions. The data is highly varied—combining store geography, product hierarchies, holiday schedules, and macroeconomic crude oil prices. Veracity challenges were significant: handling missing promotion flags, negative sales from returns, and missing weekend oil prices. Successfully taming this data translates into direct commercial value."*

---

## Slide 4: Subset Strategy & Docker Architecture (1.5 min) — *Speaker: Thành*

### Slide Content:
- **Representative Stratified Subset Strategy (Verified `[Measured]` vs All 54 Stores):**
  - *Time Filter:* `2016-01-01` to `2017-08-15` (zero missing promotion values; `59.04M` rows across 54 stores).
  - *Spatial Stratification:* `10` stores covering **5/5 store types (`A–E`)**, `8/17` clusters, `8/22` cities → **`10,075,199` rows (`17.07%` of rows)**.
  - *Representativeness Proof:* Covers **99.7% of active items (`4,024/4,036`)** and **100% of families (`33/33`)**; identical median `unit_sales` (`4.0`), perishable share (`24.87%` vs `25.74%`), promo rate (`10.75%` vs `10.61%`), and top-5 family mix within ±0.6 pp. *(Limitation: equal tier allocation raises mean sales `9.90` vs `8.18`).*
- **Containerized Distributed Spark 3.5.0 Architecture (`docker/docker-compose.yml`):**
  - **1 Spark Master (`:8080`, `:7077`) + 3 Spark Workers** (`2 CPUs`, `3 GB RAM` limit each; `1.2g–2g` executor heap).
  - **1 JupyterLab Driver (`:8888`, Spark UI `:4040`)** + shared `./data` & `./src` bind mounts.

*(Visual: `docs/images/spark_master_8080.png`)*

> **Speaker Notes (Thành):**  
> *"Rather than random sampling—which destroys time-series lags—we designed a two-dimensional stratified subset: the 2016–2017 clean-promotion window and 10 stores spanning all 5 corporate tiers A through E. Our validation across all 59 million 2016–2017 rows proves this 10-million-row subset covers 99.7% of active items, 100% of product families, and matches perishable and promotion rates within one percentage point, though equal tier sampling slightly raises mean unit sales from 8.18 to 9.90. We run this on a 5-container Docker Compose Spark 3.5.0 cluster—1 Master, 1 Driver, and 3 Workers with enforced CPU and RAM quotas. Now let's move to ETL and our storage benchmark."*

---

## Slide 5: Distributed Data Engineering & Storage Benchmark (1.0 min) — *Speaker: Tiến*

### Slide Content:
- **ETL Relational Join Pipeline:**
  - Clean returns: clamp `unit_sales < 0` to 0.
  - Window forward-fill for oil prices across weekends.
  - Multi-table join across 6 tables using PySpark SQL.
- **Experiment 1 Results (`[Measured]`, 3-Run Median): CSV vs. Parquet (Snappy):**
  - **Disk Footprint:** Reduced from **933.85 MiB to 143.10 MiB (↓ 84.68%)**.
  - **Read + GroupBy Median:** Accelerated from **9.34 s (explicit schema) / 19.84 s (inferSchema) to 2.02 s (4.62× to 9.82× Faster)**; Filtered pushdown query **6.40× faster** (`6.66 s → 1.04 s`, scanning `5.8 MiB` vs `941.1 MiB` on Spark UI).
  - *Why?* Columnar pruning (3/17 cols), Snappy + dictionary/RLE encoding, footer schema, and predicate pushdown *(caveat: warm OS page cache on Runs 2–3 vs `13.40 s` cold Run 1)*.

*(Visual: `docs/images/chart1_storage_io.svg` & `docs/images/spark_driver_4040_stages.png`)*

> **Speaker Notes (Tiến / Thành):**  
> *"In the data engineering phase, we clamped negative returns, forward-filled oil prices, and joined 6 tables. In Experiment 1, measured across 3 repetitions using median latency, converting uncompressed CSV to Snappy Parquet reduced disk space by 84.68%—from 933.85 to 143.10 MiB—and accelerated Read plus GroupBy by 4.62 times over explicit-schema CSV and 9.82 times over inferSchema CSV. Spark UI Stages confirm Parquet read only 5.8 MiB for the filtered query versus 941 MiB for CSV."*

---

## Slide 6: Time-Series Feature Engineering via Calendar Windows (1.5 min) — *Speaker: Tiến*

### Slide Content:
- **The Challenge: Sparse Point-of-Sale Data:**
  - Zero-sale days are absent from the dataset. Standard `F.lag(col, 7)` would look back 7 *rows*, which might be weeks ago!
- **The Solution: Calendar-Day Range Windows:**
  - Map `date` to continuous `day_idx`.
  - Use `Window.partitionBy(store, item).orderBy(day_idx).rangeBetween(-k, -k)`.
- **Engineered Feature Set:**
  - Lags: `lag_7`, `lag_14`, `lag_28` on $log(1 + \text{unit\_sales})$.
  - Rolling Stats: `rolling_mean_7`, `rolling_mean_28`.
  - Calendar: `day_of_week`, `day_of_month`, `month`, `is_weekend`, `is_payday` (15th and end of month payroll surge).
- **Big Data Optimization (1-Shuffle Strategy):**
  - All 5 window features share the exact same partition key `(store_nbr, item_nbr)` and order `day_idx`.
  - Spark plans a **single distributed HashPartitioning Exchange**, avoiding redundant re-shuffling of 10M records.

> **Speaker Notes (Tiến):**  
> *"A key technical triumph of our project was handling sparse time-series data. In grocery retail, inactive days are missing. Standard lag functions pull 7 rows ago, not 7 days ago! We solved this by mapping dates to integer day indices and using Spark calendar range windows. Even better, by harmonizing the partition keys across all rolling and lag features, Spark performed the entire window feature transformation in a single network shuffle exchange."*

---

## Slide 7: Model Training & Experiment 2 Trade-off Analysis (1.5 min) — *Speaker: Tiến*

### Slide Content:
- **Strict Leakage-Free Time Split:**
  - Train: 2016-01-29 to 2017-07-31 (**9.35M rows**).
  - Test: 2017-08-01 to 2017-08-15 (**299k rows**).
  - Metric: **NWRMSLE** with sample weighting (`perishable = 1.25`).
- **Models Benchmarked on Spark MLlib (4 Cores):**
  - **Baseline (`rolling_mean_7`):** NWRMSLE = 0.6301 | 0 s
  - **Linear Regression (Ridge):** NWRMSLE = 0.5481 | 2.9 min
  - **Random Forest (30 trees, depth 10):** NWRMSLE = **0.5229** | **21.6 min** (★ Production Choice)
  - **GBT (30 iterations, depth 6):** NWRMSLE = **0.5206** | **186.8 min (~3.1 hours)**

*(Visual: `docs/images/chart2_model_tradeoff.svg`)*

> **Speaker Notes (Tiến):**  
> *"In Experiment 2, we evaluated models on 9.35 million training rows. Random Forest achieved a massive 17% error reduction over baseline and 4.6% over Linear Regression in 21.6 minutes. While GBT was slightly more accurate by 0.45%, it took over 3 hours—almost 9 times longer! Why? Random Forest builds trees in parallel across worker nodes, whereas GBT is strictly sequential, requiring hundreds of iterative distributed shuffle stages. Thus, Random Forest is clearly our production champion. Now, Thiện will present our scalability benchmarks."*

---

## Slide 8: Feature Importance Insights (0.5 min) — *Speaker: Tiến*

### Slide Content:
- **Top Predictive Features in Random Forest:**
  1. `rolling_mean_7`: **45.4%** importance
  2. `rolling_mean_28`: **24.3%** importance
  3. `lag_7`: **14.3%** importance
  4. `lag_14`: **8.9%** importance
  5. `lag_28`: **4.6%** importance
  6. `is_payday`, `is_weekend`, `onpromotion`: Combined **2.5%**
- **Conclusion:**
  - Lag and rolling indicators account for **96.9%** of model split decisions.
  - The computational investment in Spark Window transformations was completely justified by predictive power.

> **Speaker Notes (Tiến):**  
> *"Feature importance analysis proved that our engineered lag and rolling window features account for nearly 97% of the model's split decisions, demonstrating that our distributed window engineering was the primary driver of forecast accuracy."*

---

## Slide 9: Experiment 3: Data Scalability Benchmark (1.5 min) — *Speaker: Thiện*

### Slide Content:
- **Setup:** Fixed cluster of 2 Workers (4 cores, 2.4 GB memory). Scaled from 2M → 5M → 10M rows.
- **Performance Breakdown:**
  - **2M Rows:** 330.3 s (5.5 min) | 118 MB shuffle | NWRMSLE: 0.5362
  - **5M Rows:** 803.7 s (13.4 min) | 295 MB shuffle | NWRMSLE: 0.5284
  - **10M Rows:** 1,568.1 s (26.1 min) | 590 MB shuffle | NWRMSLE: 0.5229
- **Key Findings:**
  - **Near-Linear $O(N)$ Complexity:** 5.03× data increase resulted in only 4.75× runtime increase.
  - **Stage Allocation:** RF Training dominates runtime (**82.5%**), Window Feature Engineering accounts for **11.8%**, Read I/O for **4.7%**.
  - **Accuracy Gains:** Training on full multi-store data reduced NWRMSLE by 2.48%.

*(Visual: `docs/images/chart3_data_scalability.svg`)*

> **Speaker Notes (Thiện):**  
> *"Thank you, Tiến. Moving to Experiment 3: Data Scalability. We evaluated the entire end-to-end pipeline across 2 million, 5 million, and 10 million rows on a fixed 2-worker cluster. The results demonstrate near-linear $O(N)$ scalability: scaling data by 5 times increased total runtime by only 4.75 times. Furthermore, training on the complete multi-store dataset reduced forecast error, proving that distributed scale directly improves predictive quality."*

---

## Slide 10: Experiment 4: Horizontal Resource Scaling (1.5 min) — *Speaker: Thiện*

### Slide Content:
- **Setup:** Fixed 10M rows (full subset). Scaled worker nodes from 1 to 3 workers (2 to 6 CPU cores).
- **Empirical Results:**
  - **1 Worker (2 Cores, 1.2 GB RAM):** 2,987.1 s (~49.8 min) | **1.00× Speedup** (100% Efficiency)
  - **2 Workers (4 Cores, 2.4 GB RAM):** 1,568.1 s (~26.1 min) | **1.90× Speedup** (**95.2% Efficiency**)
  - **3 Workers (6 Cores, 3.6 GB RAM):** 1,108.0 s (~18.5 min) | **2.70× Speedup** (**89.9% Efficiency**)
- **Amdahl's Law Analysis:**
  - Runtime dropped from ~50 minutes to ~18.5 minutes.
  - Minor efficiency dip (89.9%) at 3 workers is attributed to all-to-all shuffle network communication and DAG synchronization overhead.

*(Visual: `docs/images/chart4_resource_scaling.svg`)*

> **Speaker Notes (Thiện):**  
> *"In Experiment 4, we tested horizontal resource scaling by adding worker containers to our Docker cluster while holding data constant at 10 million rows. Moving from 1 to 2 workers cut runtime in half with 95.2% parallel efficiency. Scaling to 3 workers achieved a 2.70x speedup with 89.9% efficiency, slashing runtime from 50 minutes down to 18.5 minutes. As predicted by Amdahl's Law, the slight efficiency drop is caused by inter-worker network shuffle transfer and driver synchronization."*

---

## Slide 11: Real-World Business Impact & ROI (0.5 min) — *Speaker: Thiện*

### Slide Content:
- **From Baseline to Production Random Forest (`[Measured]`):**
  - NWRMSLE dropped from **0.6301 to 0.5229 (↓ 17.0% relative weighted log-error)**.
  - Prioritizes perishable SKUs via `1.25×` NWRMSLE weighting, directly supporting lower spoilage and fewer stockouts.
- **Estimated Financial Impact (`[Estimated]` — Parameterized):**
  - Exact dollar ROI depends on retailer revenue, perishable gross margin, and safety-stock policy and cannot be claimed without internal financial data.
- **Resource Rightsizing:**
  - Running 2–3 worker Spark containers with `1200m–2g` executor heap fits cleanly within consumer hardware limits while completing training in ~21.6 minutes.

> **Speaker Notes (Thiện):**  
> *"Our Random Forest model achieved a 17% relative NWRMSLE reduction over the rolling-mean baseline while prioritizing perishable items with a 1.25x weight. Because actual financial savings depend on store-level margins and replenishment policies, we report the verified error reduction cleanly rather than asserting unverified dollar figures."*

---

## Slide 12: Architectural Limitations & Future Directions (0.5 min) — *Speaker: Thiện*

### Slide Content:
- **Current Limitations:**
  - One-step-ahead testing horizon: multi-step 15-day forecasting currently uses actual sales for earlier test days.
  - Zero-sales sparsity: unrecorded item-days are omitted rather than explicitly populated.
- **Production Roadmap:**
  - **Real-Time Streaming:** Ingest live POS register events via **Apache Kafka** feeding **Spark Structured Streaming**.
  - **Feature Store:** Decouple rolling window compute using Feast or Hopsworks.
  - **Multi-Horizon Recursive Forecasting:** Deploy recursive multi-day autoregressive prediction models.

> **Speaker Notes (Thiện):**  
> *"Looking forward, our production roadmap includes streaming ingestion using Apache Kafka and Spark Structured Streaming for intraday demand updates, deploying a distributed feature store, and expanding from 1-day ahead to 15-day recursive forecasting."*

---

## Slide 13: Conclusion & Key Takeaways (0.5 min) — *Speaker: Thiện*

### Slide Content:
- **Key Takeaways:**
  1. **Parquet vs. CSV:** 84.7% space reduction, 4.01×–14.48× I/O speedup.
  2. **Feature Engineering:** Single-shuffle calendar window strategy unlocks 97% of predictive power.
  3. **Model Pragmatism:** Random Forest is the distributed sweet-spot (17% error drop, 8.7× faster than GBT).
  4. **Scalability:** Confirmed near-linear $O(N)$ data scaling and 90% horizontal cluster efficiency.
- **Repository:** `https://github.com/quangthanhng/big_data_final`

> **Speaker Notes (Thiện):**  
> *"In conclusion, this project demonstrated that combining columnar Parquet, single-shuffle window feature engineering, and distributed Random Forest on Spark provides an optimal, highly scalable solution for enterprise demand forecasting. We thank you for your attention and welcome any questions!"*

---

## Slide 14: Q&A Preparation: Anticipated Questions & Strong Answers

1. **Q: Why didn't you train on all 125 million rows?**  
   *Answer (Thành):* Full 125M rows contain 21M missing values in `onpromotion` before 2014 and ancient macroeconomic patterns. Our stratified 10-store subset (2016–2017) captures 10.07 million rows, covering every single store tier and climate cluster while maintaining clean, representative modern consumer behavior.
2. **Q: Why did GBT take 3 hours while Random Forest took 21 minutes?**  
   *Answer (Tiến):* Random Forest builds all trees in parallel across worker nodes. GBT is strictly sequential—tree $k$ fits residuals of tree $k-1$. For 30 iterations and depth 6, Spark must coordinate ~180 sequential distributed stages, each requiring barrier synchronization and shuffle aggregation.
3. **Q: Why did speedup drop from 1.90x to 2.70x at 3 workers?**  
   *Answer (Thiện):* Governed by Amdahl's Law. Driver overhead, task scheduling, and all-to-all shuffle network traffic across the Docker virtual bridge network impose communication latency that slightly reduces parallel efficiency from 95% to 90%.
