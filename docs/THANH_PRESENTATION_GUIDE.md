# 🎤 Hướng dẫn Thuyết trình & Q&A cho Thành (Slides 1–4, ~4.5 phút)

> **Thành viên:** Nguyễn Quang Thành — Data & Infrastructure Engineer  
> **Thời lượng được giao:** ~4.5 phút (trong tổng bài thuyết trình 15 phút)  
> **Phạm vi phụ trách:** Slides 1–4 (Title, Problem Statement, 5V Analysis, Stratified Subset & Docker Spark Architecture) + Q&A kỹ thuật về Data, ETL, Storage Benchmark & Docker.  
> **Tài liệu gốc:** [`docs/PRESENTATION_SLIDES_EN.md`](PRESENTATION_SLIDES_EN.md) & [`docs/FINAL_REPORT_EN.md`](FINAL_REPORT_EN.md)

---

## ⏱️ Phân bổ thời gian từng Slide

| Slide | Chủ đề | Thời lượng | Trọng tâm cần truyền đạt |
| :---: | :--- | :---: | :--- |
| **Slide 1** | Title & Team Introduction | **0.5 phút** | Giới thiệu tên đề tài, vai trò 3 thành viên và quy mô 125M+ bản ghi. |
| **Slide 2** | Problem Statement & Value Proposition | **1.0 phút** | Bài toán tồn kho bán lẻ (stockouts vs. food waste) & lý do Pandas thất bại (OOM). |
| **Slide 3** | 5V Big Data Analysis | **1.5 phút** | Đọc đúng số liệu thật từ `01_eda.ipynb` để chứng minh 5V thực thụ. |
| **Slide 4** | Stratified Subset & Docker Architecture | **1.5 phút** | Giải thích chiến lược chọn 10 cửa hàng + giai đoạn 2016–2017 & kiến trúc cụm Spark 3 Workers trên Docker. |

---

## 🗣️ Kịch bản Nói Chi tiết (Speaker Script + Ghi chú Tiếng Việt)

### Slide 1: Title & Team Introduction *(~0.5 phút)*

**Nội dung hiển thị trên slide:**
- **Title:** Distributed Retail Demand Forecasting at Scale
- **Subtitle:** End-to-End Big Data Architecture with Apache Spark & Docker on the Corporación Favorita Dataset
- **Team:** Nguyễn Quang Thành (Data & Infrastructure), Bùi Trần Tiến (ML & Features), Phạm Ngọc Thiện (Scalability & Systems), Hồ Hoàng Sơn (Documentation, Verification & Presentation)
- **Highlight:** 125M+ transactions | Apache Spark 3.5.0 | Docker Compose

**Lời thoại tiếng Anh (học thuộc / đọc tự nhiên):**
> *"Good morning professors and fellow students. Today, our team will present our Big Data final project: End-to-End Distributed Retail Demand Forecasting with Apache Spark on Docker. I am Thành, and together with Tiến and Thiện, we designed, deployed, and benchmarked an enterprise-grade Big Data pipeline processing over 125 million retail records."*

---

### Slide 2: Problem Statement & Value Proposition *(~1.0 phút)*

**Nội dung hiển thị trên slide:**
- **Core Business Problem:** Under-forecasting → Stockouts & lost revenue; Over-forecasting → Spoiled perishable foods.
- **Why Single-Node Tools Fail:** Pandas / Scikit-Learn crash with Out-Of-Memory (OOM) when loading 5+ GB CSVs and computing multi-week rolling windows across millions of time-series.
- **Goal:** Distributed Tabular Time-Series Regression on Spark optimizing **NWRMSLE** (weight `1.25` for perishable goods).

**Lời thoại tiếng Anh:**
> *"In modern retail supply chains, demand forecasting is critical. If a supermarket under-predicts demand, shelves go empty. If it over-predicts, fresh food spoils. However, solving this across an entire national retail network means crunching tens of millions of transactional records. Traditional single-node tools like Pandas choke on datasets of this scale. Our mission was to deploy a distributed Big Data solution on Apache Spark capable of cleaning, engineering time-series features, and training ML models efficiently at scale."*

---

### Slide 3: Dataset Characterization — 5V Big Data Analysis *(~1.5 phút)*

**Số liệu thực tế từ `src/etl/01_eda.ipynb` (nhớ khớp từng con số):**
- **Volume:** `125,497,040` rows in `train.csv` (~4.7 GB) + 6 tables (`stores`: 54, `items`: 4,100, `transactions`: 83,488, `oil`: 1,218, `holidays_events`: 350) = **5.2+ GB** total.
- **Variety:** 33 product families, 22 cities, 5 store types (`A–E`), 17 clusters, daily WTI crude oil prices, national/regional holidays.
- **Velocity:** Daily Point-of-Sale (POS) granularity from `2013-01-01` to `2017-08-15`.
- **Veracity:**
  - `7,795` negative sales records (product returns).
  - `21,657,651` missing values (`17.26%`) in `onpromotion` before April 2014.
  - `43` days of missing weekend/holiday oil prices.
- **Value:** Inventory optimization, perishable waste reduction, stockout prevention.

**Lời thoại tiếng Anh:**
> *"The Corporación Favorita dataset exhibits all classic 5V Big Data characteristics. From our Spark exploratory analysis, the main table contains 125.5 million transactions totaling over 5.2 gigabytes. The data is highly varied—combining 54 stores across 22 cities, 4,100 items in 33 families, holiday calendars, and macroeconomic crude oil prices. Veracity challenges were significant: we found 7,795 negative return records, over 21.6 million missing promotion flags prior to 2014, and 43 missing weekend oil prices. Cleaning and taming this data translates directly into commercial supply chain value."*

---

### Slide 4: Stratified Subset Strategy & Docker Architecture *(~1.5 phút)*

**Nội dung hiển thị trên slide (kèm hình chụp Spark Master UI `localhost:8080`):**
1. **Two-Dimensional Stratified Subset Selection:**
   - **Temporal Filter:** `2016-01-01` to `2017-08-15` (~1.5 years, zero missing `onpromotion` values, modern consumer behavior).
   - **Spatial Stratification (10 Representative Stores across all 5 types A–E):**
     - Type A: Stores `44` (Quito), `52` (Manta)
     - Type B: Stores `11` (Cayambe), `31` (Babahoyo)
     - Type C: Stores `30` (Guayaquil), `14` (Riobamba)
     - Type D: Stores `3` (Quito), `25` (Salinas)
     - Type E: Stores `28` (Guayaquil), `43` (Esmeraldas)
   - **Output (`src/etl/02_subset_and_join.py`):** **10,075,199 rows** (~10M), exported to Snappy Parquet (**143.10 MiB**).
2. **Containerized Spark 3.5.0 Architecture (`docker/docker-compose.yml`):**
   - **1 Spark Master** (`spark://spark-master:7077`, Web UI `:8080`)
   - **3 Spark Workers** (hardware-capped via `deploy.resources.limits`: `2 CPUs`, `3 GB RAM` each)
   - **1 JupyterLab Driver** (`:8888`, Spark Driver UI `:4040`)
   - **Shared Bind Mount** (`./data` & `./src`)

**Lời thoại tiếng Anh:**
> *"Running 125 million rows repeatedly on personal laptops is impractical for rapid experimentation. Instead of random sampling—which breaks time-series continuity—we designed a smart two-dimensional stratified subset: filtering to the most recent 1.5 years with clean promotion data, and selecting 10 representative stores covering all 5 store types A through E and both major cities and smaller towns. This produced a solid 10-million row subset.*  
> *To process it, we deployed a containerized Apache Spark 3.5.0 cluster using Docker Compose—1 Master, 1 JupyterLab driver, and 3 Worker nodes with hard CPU and memory limits to faithfully simulate distributed cluster constraints. Now, Tiến will walk you through our data pipeline, storage benchmark, and machine learning models."*

---

## 🛡️ Bộ Câu hỏi Q&A Trọng tâm cho Thành (Cần nắm chắc)

1. **Q: Tại sao không chạy toàn bộ 125 triệu dòng mà chỉ chọn Subset 10 triệu dòng? (Why not train on all 125M rows?)**
   - **Trả lời:** Dữ liệu trước 2014 bị khuyết hơn 21.6 triệu giá trị `onpromotion` và phản ánh hành vi tiêu dùng quá cũ. Subset 2 chiều (2016–2017 + 10 cửa hàng trải đều đủ 5 hạng `A–E` và các cụm đô thị/vùng biển) giữ nguyên toàn vẹn chuỗi thời gian để tính lag, vừa đủ lớn (**10.07 triệu dòng**) để tạo áp lực thực sự lên Spark Shuffle và chứng minh scaling trên Docker.
2. **Q: Tại sao Parquet nhanh hơn CSV trong Thí nghiệm 1? (Why did Parquet beat CSV by 4× to 14×?)**
   - **Trả lời:** Kết quả đo thực tế (`src/etl/experiment1_storage_benchmark.py`) cho thấy dung lượng giảm **84.68%** (`933.85 MiB → 143.10 MiB`) và tốc độ Read + GroupBy nhanh hơn **4.01×** so với CSV có schema sẵn (`5.81s → 1.45s`, và **14.48×** so với CSV `inferSchema=True` `21.00s → 1.45s`) nhờ 4 cơ chế:
     1. *Columnar storage & Column pruning:* Truy vấn GroupBy chỉ đọc đúng 3 cột cần thiết thay vì quét cả 17 cột như CSV.
     2. *Dictionary & RLE encoding + Snappy compression:* Nén cực mạnh các cột lặp giá trị như `family`, `city`, `store_type`.
     3. *Schema in footer:* Không phải quét toàn bộ file để đoán kiểu dữ liệu (`inferSchema`).
     4. *Predicate pushdown:* Đẩy điều kiện lọc xuống tầng đọc row-group.
3. **Q: Trong ETL (`02_subset_and_join.py`) đã forward-fill `oil_price`, tại sao `features.py` của Tiến vẫn phải fill lại lần nữa?**
   - **Trả lời:** Bảng `oil.csv` hoàn toàn **không có các dòng ngày Thứ 7 và Chủ Nhật** (sàn giao dịch dầu đóng cửa cuối tuần). Khi `02_subset_and_join.py` forward-fill trên `oil.csv` rồi `left join` theo `date` vào `train`, các ngày cuối tuần trong `train` vẫn không tìm thấy ngày khớp bên `oil.csv` nên nhận giá trị `NULL`. Do đó, bước tiếp theo ở `features.py` group theo tập ngày đầy đủ của `train`, forward-fill + back-fill rồi `broadcast join` lại để lấp kín 100% cuối tuần.
4. **Q: Làm sao đảm bảo không bị Data Leakage?**
   - **Trả lời:** Hai lớp bảo vệ: (1) Chia Train/Test nghiêm ngặt theo mốc thời gian (`train <= 2017-07-31`, `test = 2017-08-01..15`), tuyệt đối không dùng `randomSplit()`; (2) Loại bỏ cột `transactions` (số hóa đơn trong ngày) khỏi tập features của mô hình vì tại thời điểm dự báo chưa thể biết tổng số lượt khách của ngày đó.
5. **Q: Tại sao dùng Docker Compose giả lập cụm thay vì chạy trực tiếp Spark `local[*]`?**
   - **Trả lời:** Chạy `local[*]` chỉ dùng 1 JVM duy nhất, không mô phỏng được **network shuffle** và giới hạn bộ nhớ độc lập từng executor. Docker Compose cho phép đặt `deploy.resources.limits` (`2 CPUs, 3GB RAM` mỗi worker) và scale ngang từ `1 → 2 → 3` workers để đo Speedup và Amdahl's Law trung thực.

---

## ✅ Checklist Trước Giờ Bảo vệ cho Thành

- [ ] Mở PowerPoint / Google Slides / Canva tạo file trình chiếu cho **Slides 1–4** dựa trên `docs/PRESENTATION_SLIDES_EN.md`.
- [ ] Mở `http://localhost:8080` khi cụm đang chạy, chụp ảnh **Spark Master UI** (hiển thị 3 Workers ALIVE + job `Experiment1_Storage_Benchmark`) lưu vào `results/experiment1/screenshots/` và chèn vào **Slide 4**.
- [ ] Nhờ Tiến/Thiện ghép phần **Slides 5–13** (kèm 4 ảnh biểu đồ `docs/images/chart1..4_*.svg`) vào cùng 1 bộ slide thống nhất.
- [ ] Bấm giờ tập nói Slides 1–4 đúng **4.5 phút** (nếu lố 5 phút sẽ làm thiếu giờ của Tiến và Thiện).
