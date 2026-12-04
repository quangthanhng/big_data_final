# 🎤 Hướng dẫn Thuyết trình, Demo & Q&A Toàn diện cho Thành

> **Thành viên:** Nguyễn Quang Thành — Data & Infrastructure Engineer  
> **Cập nhật theo:** `update_tasks/BigData_Task_Tracker.xlsx` (Tasks T24, T25, T26 + Sheet QA)  
> **Tài liệu gốc:** [`docs/PRESENTATION_SLIDES_EN.md`](PRESENTATION_SLIDES_EN.md) & [`docs/FINAL_REPORT_EN.md`](FINAL_REPORT_EN.md)

---

## 1. Phần 1: Speaker Script Slides 1–4 (~4.5 phút — Task T24)

| Slide | Chủ đề | Thời lượng | Trọng tâm |
| :---: | :--- | :---: | :--- |
| **Slide 1** | Title & Team Introduction | **0.5 phút** | Tên đề tài, vai trò 4 thành viên (Thành, Tiến, Thiện, Sơn), quy mô `125,497,040` dòng |
| **Slide 2** | Problem Statement & Exp 0 Big Data Justification | **1.0 phút** | Stockout vs Spoilage; số đo Exp 0 chứng minh Pandas OOM ở 125.5M dòng (`16.9–93.9 GiB [Estimated]`) |
| **Slide 3** | 5V Big Data Characterization | **1.5 phút** | Số liệu đo thật từ `01_eda.ipynb`: 125.5M dòng, 5.2 GB, 33 families, 7,795 returns, 21.66M null promo |
| **Slide 4** | Stratified Subset Representativeness & Docker Architecture | **1.5 phút** | Bảng chứng minh 10 stores đại diện 54 stores (`99.7%` items, `100%` families, top-5 family ±0.6 pp) + cụm Docker 3 Workers |

### Kịch bản nói tiếng Anh (Slides 1–4):

- **Slide 1 (0.5 min):**  
  > *"Good morning professors and fellow students. Today our team presents End-to-End Distributed Retail Demand Forecasting with Apache Spark on Docker. I am Thành, and together with Tiến, Thiện, and Sơn, we built and benchmarked a distributed pipeline over the 125.5-million-row Corporación Favorita dataset."*

- **Slide 2 (1.0 min):**  
  > *"In grocery retail, under-forecasting causes empty shelves while over-forecasting wastes perishable food. Why do we need Big Data tools when our working subset is 10 million rows? In Experiment 0, we benchmarked Pandas directly: Pandas handles our 10.07M-row subset in 10.1 seconds using 4.05 GiB of DataFrame memory—though Spark Parquet is 7.2 times faster at 1.4 seconds. However, extrapolating our measured per-row footprints to all 125.5 million rows requires 16.9 GiB peak RSS just to parse raw CSV, 50.4 GiB after joining 6 tables, and up to 93.9 GiB during feature engineering—far exceeding a 16 GB workstation. Spark solves this out-of-core across distributed executors."*

- **Slide 3 (1.5 min):**  
  > *"From our Spark EDA on the full dataset, Corporación Favorita exhibits all 5Vs: Volume is 125,497,040 rows in train.csv across 6 tables totaling 5.2 GB; Variety combines 54 stores in 22 cities, 4,100 items in 33 families, daily crude oil prices, and national holidays; Velocity is daily POS logging from 2013 to August 2017; Veracity issues include 7,795 negative product returns, 21.66 million missing promotion flags before April 2014, and 43 missing weekend oil prices."*

- **Slide 4 (1.5 min):**  
  > *"Random sampling breaks time-series lag continuity, so we built a two-dimensional stratified subset: the 2016–2017 clean-promotion window plus 10 stores covering all 5 store types A through E and 8 cities. Comparing these 10.07 million rows against all 59 million rows of 2016–2017 proves representativeness: our subset covers 99.7% of active items, 100% of product families, identical median sales of 4.0, perishable share within 0.9 percentage points, and top-5 product family shares within 0.6 points—while honestly noting that equal allocation across tiers raises mean unit sales from 8.18 to 9.90. We run everything on a 5-container Docker Compose Spark 3.5.0 cluster—1 Master, 1 JupyterLab Driver, and 3 Workers capped at 2 CPUs and 3 GB RAM each, as shown in our Spark Master UI capture."*

---

## 2. Phần 2: Nội dung nói & nắm chắc Slides 5–8 (~4.5 phút — Task T25)

*(Dùng để phối hợp mượt với Tiến, hoặc trình bày thay/phản biện chéo toàn bộ phần ETL, Exp 1, Feature Engineering và Exp 2)*

- **Slide 5 — ETL & Experiment 1 (1.0 min):**
  - *Điểm kỹ thuật cần nhấn:* Clamp `unit_sales < 0 → 0`, forward-fill `oil_price` (ETL + backfill trong `features.py` để lấp cuối tuần), join 6 bảng.
  - *Số liệu thật Exp 1 (3-run median, `[Measured]`):* Dung lượng giảm **84.68%** (`933.85 MiB → 143.10 MiB`); Read + GroupBy nhanh hơn **4.62×** so với CSV explicit schema (`9.34 s → 2.02 s`) và **9.82×** so với CSV `inferSchema` (`19.84 s → 2.02 s`); Filtered pushdown nhanh hơn **6.40×** (`6.66 s → 1.04 s`, Spark UI Stages đọc chỉ **5.8 MiB** thay vì **941.1 MiB**).
  > *"In Experiment 1, measured across three repetitions using median latency, converting raw CSV to Snappy Parquet cuts disk usage by 84.68% and accelerates Read plus GroupBy by 4.62 times over explicit-schema CSV and 9.82 times over inferSchema CSV, driven by columnar pruning, dictionary/RLE encoding, and row-group predicate pushdown."*

- **Slide 6 — Calendar Window Feature Engineering (1.5 min):**
  - *Tại sao không dùng `F.lag(col, 7)`?* Dữ liệu POS **thưa (sparse)** — ngày không bán hàng không có dòng trong `train.csv`. `F.lag(7)` sẽ lấy 7 *giao dịch* trước (có thể cách vài tuần/tháng).
  - *Cách giải quyết:* Tạo chỉ số ngày liên tục `day_idx = datediff(date, '2016-01-01')` và dùng `Window.partitionBy('store_nbr','item_nbr').orderBy('day_idx').rangeBetween(-k, -k)`. Ngày trống tự động tính là `0`.
  - *Tối ưu 1-Shuffle:* Cả 5 cột `lag_7/14/28` và `rolling_mean_7/28` dùng chung `partitionBy` và `orderBy`, nên Spark Catalyst gom vào **1 lần `Exchange hashpartitioning`** duy nhất.
  > *"Because retail POS data omits zero-sale days, row-based lags pull the wrong calendar dates. Mapping dates to integer day indices and using calendar rangeBetween windows guarantees exact 7-, 14-, and 28-day lookbacks, while sharing the exact partition key compiles all five window features into a single distributed HashPartitioning shuffle."*

- **Slide 7 — Experiment 2: Model Trade-off (1.5 min):**
  - *Time-based split:* Train `<= 2017-07-31` (`9,354,342` rows) | Test `2017-08-01..15` (`299,150` rows), bỏ 28 ngày burn-in đầu, loại cột `transactions` chống leakage, dùng `weightCol=1.25` cho hàng perishable.
  - *Kết quả (`[Measured]`):* Baseline `0.6301` | Ridge LR `0.5481` (`2.9 min`) | **Random Forest `0.5229` (`21.6 min`)** | GBT `0.5206` (`186.8 min ≈ 3.1 h`).
  - *Giải thích vì sao GBT chậm gấp 8.7× RF:* Random Forest huấn luyện 30 cây **song song** theo từng tầng cây; GBT bắt buộc chạy **tuần tự** (cây $k$ học phần dư của cây $k-1$), tạo ~180 stage phân tán nối tiếp với barrier synchronization và network shuffle.
  > *"Random Forest achieves a 17% NWRMSLE improvement over the rolling-mean baseline in 21.6 minutes. GBT improves error by only 0.45% more but takes 186.8 minutes—8.7 times slower—because RF builds trees in parallel while GBT must construct 30 boosting iterations sequentially across roughly 180 distributed barrier and shuffle stages."*

- **Slide 8 — Feature Importance & Metric Nuance (0.5 min):**
  - Top 5 lag/rolling features chiếm **`97.3%`** (`rolling_mean_7`: 45.4%, `rolling_mean_28`: 24.3%, `lag_7`: 14.3%, `lag_14`: 8.9%, `lag_28`: 4.6%).
  - Lưu ý: Mô hình thắng đậm ở NWRMSLE (`0.5229` vs `0.6301`) nhưng cao hơn baseline ở RMSE gốc (`19.12` vs `17.82`) vì học trong không gian $\log(1+y)$ nên ít tối ưu sai số tuyệt đối cho các mặt hàng bán số lượng cực lớn.

---

## 3. Kế hoạch Demo Live & Phương án Dự phòng (Task T26)

### A. Kịch bản Demo Live (1–2 phút)
Chạy sẵn cụm trước khi vào phòng, mở 2 tab trình duyệt (`http://localhost:8080` và `http://localhost:4040`):
```bash
# 1. Kiểm tra 5 containers đang chạy (1 Master, 3 Workers, 1 Jupyter)
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"

# 2. Chạy nhanh truy vấn Parquet vs CSV hoặc kiểm tra subset ngay trên cụm
docker exec jupyter-pyspark spark-submit /home/jovyan/src/etl/experiment1_storage_benchmark.py --skip-export --runs 1
```
- **Mở `http://localhost:8080`:** Chỉ cho cô thấy **3 Workers ALIVE** (`2 cores`, `3.0 GiB` limit) và `Completed Applications`.
- **Mở `http://localhost:4040/stages/`:** Chỉ lượng Input nhỏ của Parquet so với CSV (`5.8 MiB` vs `941.1 MiB`).

### B. Minh chứng Dự phòng (nếu Docker/máy lỗi lúc bảo vệ)
Đã chụp và lưu sẵn ảnh Spark UI thật ngay trong repo:
- [`results/experiment1/screenshots/spark_master_8080.png`](../results/experiment1/screenshots/spark_master_8080.png) (3 ALIVE workers + Completed/Running apps)
- [`results/experiment1/screenshots/spark_driver_4040_jobs.png`](../results/experiment1/screenshots/spark_driver_4040_jobs.png) (Jobs UI)
- [`results/experiment1/screenshots/spark_driver_4040_stages.png`](../results/experiment1/screenshots/spark_driver_4040_stages.png) (Stages UI: `941.1 MiB` CSV vs `5.8 MiB` Parquet)

*Lưu ý quay video dự phòng 1–2 phút:* Dùng QuickTime Player (`Cmd+Shift+5`) quay lại thao tác `docker ps` → chạy 1 lần `spark-submit` → F5 trang `localhost:8080` và `localhost:4040` để phòng trường hợp mất mạng/treo máy lúc thuyết trình.

---

## 4. Bộ Câu hỏi Q&A Trọng tâm & Trả lời chéo (Sheet `QA`)

### Nhóm A: Câu hỏi Thành phụ trách chính (#2, #6, #10, #11)

1. **QA #2 (A2) — Vì sao chọn 10 cửa hàng và giai đoạn 2016–08/2017? Có làm lệch kết quả không?**
   - *Ý chính:* Trước 04/2014 có `21.66M` dòng `onpromotion = NULL`. Giai đoạn `2016-01-01 → 2017-08-15` có `59.04M` dòng sạch hoàn toàn. 10 cửa hàng phân tầng theo đủ `5/5` store types (`A–E`), `8` clusters, `8` thành phố, tạo ra `10,075,199` dòng (`17.07%` của 2016–2017).
   - *Chứng minh bằng số thật:* Bao phủ **`99.7%` items** (`4,024/4,036`), **`100%` families** (`33/33`), median `unit_sales` giống hệt (`4.0` vs `4.0`), tỷ lệ hàng tươi sống (`24.87%` vs `25.74%`), tỷ lệ khuyến mãi (`10.75%` vs `10.61%`), top-5 family chênh dưới `±0.6` điểm %.
   - *Hạn chế trung thực:* Do lấy đều 2 cửa hàng mỗi hạng (Type A/E chiếm 40% subset thay vì 24% toàn mạng lưới), doanh số trung bình cao hơn toàn bộ 54 cửa hàng (`9.90` vs `8.18`), và Store 52 mới mở từ 04/2017 (`290k` dòng).

2. **QA #6 (A3) — Chạy lại toàn bộ pipeline từ đầu cần những lệnh nào?**
   - *Ý chính (theo `README.md` & Appendix C):*
     1. `cd docker && docker compose up -d` (bật Master + 3 Workers + Jupyter).
     2. `docker exec jupyter-pyspark spark-submit /home/jovyan/src/etl/02_subset_and_join.py` (tạo `favorita_full_subset.parquet`).
     3. `docker exec jupyter-pyspark spark-submit /home/jovyan/src/etl/experiment1_storage_benchmark.py --runs 3` & `experiment0_bigdata_justification.py`.
     4. `docker exec -w /home/jovyan/src/ml_experiments jupyter-pyspark spark-submit features.py` → `train_models.py` (Exp 2).
     5. `./scripts/run_experiments_3_and_4.sh` (Exp 3 & 4) → `python3 scripts/generate_charts.py`.

3. **QA #10 (A4) — Parquet nhanh hơn CSV vì lý do gì? Số của nhóm đo thế nào?**
   - *Số đo thật (3 lần lặp, lấy median):* Dung lượng giảm **84.68%** (`933.85 MiB → 143.10 MiB`). Read+GroupBy median: `9.34 s` (CSV explicit) / `19.84 s` (CSV infer) xuống **`2.02 s`** (nhanh hơn **4.62×** và **9.82×**). Filtered pushdown nhanh hơn **6.40×** (`6.66 s → 1.04 s`).
   - *4 cơ chế:* (1) Lưu theo cột & Column Pruning (chỉ đọc 3/17 cột); (2) Dictionary/RLE + Snappy compression; (3) Schema lưu ở footer (không cần `inferSchema`); (4) Predicate Pushdown qua min/max statistics của row-group (Spark UI Stages cho thấy chỉ đọc **5.8 MiB** thay vì **941.1 MiB**).
   - *Cách đo & hạn chế:* Chạy 3 lần liên tiếp lấy **median** (chống outlier như Run 3 của `inferSchema` bị `78.78 s`); ghi nhận rõ hạn chế OS page cache trong Docker VM (Run 1 Parquet cold read `13.40 s`, Runs 2–3 warm cache `2.02 s`, `1.77 s`).

4. **QA #11 (B1) — Vì sao dùng Spark mà không dùng Pandas/Dask? Vì sao Docker Compose?**
   - *Spark vs Pandas/Dask:* Exp 0 chứng minh ở 125.5M dòng, Pandas cần `16.9 GiB` (raw) → `50.4 GiB` (joined) → `62.6–93.9 GiB` (features), gây OOM trên máy 8–16 GB; Dask thiếu Catalyst optimizer gom 1-shuffle window và thiếu Spark MLlib tree histogram engine. Spark xử lý out-of-core theo partition với heap chỉ `1.2–2 GB`.
   - *Docker Compose vs `local[*]` / Cloud:* `local[*]` chạy trong 1 JVM duy nhất, không mô phỏng được network shuffle và giới hạn RAM riêng từng executor. Docker Compose ép trần CPU/RAM (`2 CPUs, 3 GB` mỗi worker) và scale ngang `1→2→3` worker trung thực ngay trên máy cá nhân.

### Nhóm B: Câu hỏi Trả lời chéo của Thành (#1, #4, #8, #12, #14)

5. **QA #1 (A1, chéo) — Vì sao bài toán này cần Big Data khi subset chỉ ~10M dòng?**
   - *Trả lời:* Subset 10.07M dòng chỉ là tập đại diện để thử nghiệm lặp nhanh. Bài toán gốc có **125,497,040 dòng** (`5.2 GB` raw). Theo Exp 0: ở 10M dòng Pandas vẫn chạy được (`4.05 GiB` DF, `10.10 s`), nhưng ngoại suy (`[Estimated]`) lên 125.5M dòng thì riêng đọc `train.csv` cần `16.92 GiB` peak RSS, join 6 bảng cần `50.43 GiB` DF, và sau Feature Engineering cần `62.59–93.89 GiB`. Vì vậy bắt buộc dùng hạ tầng phân tán Spark.

6. **QA #4 (A2, chéo) — Vì sao dùng calendar window (`rangeBetween`) thay vì lag theo dòng?**
   - *Trả lời:* POS data rất thưa: ngày nào sản phẩm không có lượt mua thì **không có dòng** trong `train.csv`. Nếu dùng `F.lag(col, 7)`, Spark lấy 7 *dòng* trước (có thể cách 2–3 tuần). Dùng `day_idx = datediff(...)` + `rangeBetween(-k, -k)` đảm bảo lấy đúng $k$ *ngày lịch* trước và coi ngày vắng mặt bằng `0`.

7. **QA #8 (A4, chéo) — Vì sao các mô hình thắng baseline ở NWRMSLE nhưng kém ở RMSE?**
   - *Trả lời:* Mô hình huấn luyện trong không gian $\log(1 + \text{unit\_sales})$ với `weightCol` NWRMSLE (`0.5229` vs baseline `0.6301`, giảm 17%). Khi quy đổi ngược $\exp(\hat{y})-1$ để tính RMSE theo đơn vị sản phẩm (`19.12` vs `17.82`), sai số log ở nhóm hàng bán rất chạy (high-volume items) bị khuếch đại theo hàm mũ.

8. **QA #12 (B2, chéo) — Chạy trên 125M dòng hoặc trên cloud cần tài nguyên và chi phí bao nhiêu?**
   - *Trả lời:* Cần tách rõ **Measured** (đo trên 10M dòng: `1.2–2 GB`/executor, `21.6 phút` RF ở Exp 2 WSL2 hoặc `7.20 phút` ở Exp 4 `2w`) và **Estimated** (ngoại suy lên 125.5M dòng — gấp ~`12.5×` số dòng subset: cụm GCP Dataproc `1 Master + 8 Workers` `n2-standard-8` = `72 vCPUs, 288 GiB RAM` chạy ephemeral batch hàng ngày hết `~$0.82–$3.05/lần` hay **`$24.99–$91.93/tháng`**, tiết kiệm `97%–99%` so với bật 24×7 `$3,258.30/tháng`).

9. **QA #14 (E1, cả nhóm) — Em đã dùng AI ở đâu trong đồ án và kiểm chứng thế nào?**
   - *Trả lời:* Nhóm dùng AI hỗ trợ tạo khung code PySpark, script vẽ biểu đồ SVG, và rà văn phong báo cáo tiếng Anh. Toàn bộ số liệu trong phần hạ tầng/ETL/Exp 0/Exp 1/Exp 2 đều được nhóm **tự chạy lại trực tiếp trên cụm Docker Spark 3.5.0**, đối chiếu qua `count()`, JSON/CSV logs và chụp ảnh Spark UI (`localhost:8080`, `localhost:4040`), đồng thời gắn nhãn tách bạch rõ ràng phần `[Measured]` và `[Estimated]`.
