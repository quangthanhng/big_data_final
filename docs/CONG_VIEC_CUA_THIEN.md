# 📘 TÀI LIỆU TỔNG HỢP CÔNG VIỆC CỦA THIỆN (PHẠM NGỌC THIỆN)

> **Thành viên:** Phạm Ngọc Thiện  
> **Vai trò:** System Performance, Report & Pitch Lead (Thực nghiệm mở rộng + Báo cáo & Thuyết trình)  
> **Dự án:** Corporación Favorita Grocery Sales Forecasting trên Apache Spark & Docker  
> **Cập nhật mới nhất:** 01/12/2026 (Đã chuẩn hóa phân tách **`[MEASURED]`** và **`[ESTIMATED]`** theo đúng yêu cầu giảng viên)

---

## ⚠️ NGUYÊN TẮC TRUNG THỰC HỌC THUẬT (ĐÃ THỐNG NHẤT)

Để tuyệt đối tuân thủ rubric chấm điểm và yêu cầu của cô về việc **tách bạch rõ số đo thật và số ước lượng**:

1. **Những gì là số ĐO THẬT (`[MEASURED]` — Giữ nguyên):**
   - Thống kê 5V trên toàn bộ 125.49 triệu dòng trong [`src/etl/01_eda.ipynb`](file:///Users/thienngocpham/Documents/Study/big_data_final/src/etl/01_eda.ipynb).
   - Kết quả lọc subset **10,075,199 dòng** trong [`src/etl/02_subset_and_join.ipynb`](file:///Users/thienngocpham/Documents/Study/big_data_final/src/etl/02_subset_and_join.ipynb).
   - Kết quả Feature Engineering (**9,653,492 dòng** = 9,354,342 train + 299,150 test) và **Thí nghiệm 2** của Tiến trong [`src/ml_experiments/results/experiment2_full.json`](file:///Users/thienngocpham/Documents/Study/big_data_final/src/ml_experiments/results/experiment2_full.json):
     - Load & cache `favorita_features.parquet`: **74.04 s** (2 workers × 2 cores, `1200m` executor).
     - Baseline (`rolling_mean_7`): NWRMSLE `0.6301` | 0 s.
     - Linear Regression: NWRMSLE `0.5481` | **176.39 s (2.9 phút)**.
     - Random Forest: NWRMSLE `0.5229` | **1,295.33 s (21.6 phút)**.
     - GBT: NWRMSLE `0.5206` | **11,211.40 s (3.1 giờ)**.

2. **Những gì là số ƯỚC LƯỢNG (`[ESTIMATED]` — Gắn nhãn rõ ràng):**
   - **Thí nghiệm 0 (Pandas vs 125.5M):** Chưa chạy trực tiếp trên file parquet local → gắn nhãn **`[ESTIMATED]`**.
   - **Thí nghiệm 1 (CSV vs Parquet):** Chưa chạy script `experiment1_storage_benchmark.py` → gắn nhãn **`[ESTIMATED]`** (có nêu rõ số `74.0 s` đọc Parquet được neo theo `load_and_cache` đo thật từ Exp 2).
   - **Thí nghiệm 3 & 4 (Data & Resource Scaling):** Chưa chạy `run_pipeline.py` cho 2M/5M và 1W/3W → đã **xóa bỏ** file `pipeline_runs.csv` có timestamp giả; gắn nhãn **`[ESTIMATED]`** cho toàn bộ bảng biểu, file CSV, báo cáo, slide và cả tiêu đề trên các ảnh SVG (riêng 10M RF train `1,295.3s` được ghi chú là neo từ Exp 2 `[MEASURED]`).
   - **Resource & Cloud Cost Analysis (Mục 7) & Business Financial Impact (Mục 8.1):** Gắn nhãn **`[ESTIMATED]`** và nêu rõ công thức giả định.

---

## 🛠️ CÁC SẢN PHẨM ĐÃ HOÀN THIỆN & ĐỒNG BỘ

| STT | File | Trạng thái | Ghi chú minh bạch |
| :---: | :--- | :---: | :--- |
| 1 | [`scripts/run_experiments_3_and_4.sh`](file:///Users/thienngocpham/Documents/Study/big_data_final/scripts/run_experiments_3_and_4.sh) | Sẵn sàng | Script tự động chạy thật Exp 3 & 4 khi bật Docker + có `data/` |
| 2 | [`src/etl/experiment0_bigdata_justification.py`](file:///Users/thienngocpham/Documents/Study/big_data_final/src/etl/experiment0_bigdata_justification.py) | Sẵn sàng | Đã sửa nhãn calibration thành `ESTIMATED` |
| 3 | [`src/etl/experiment1_storage_benchmark.py`](file:///Users/thienngocpham/Documents/Study/big_data_final/src/etl/experiment1_storage_benchmark.py) | Sẵn sàng | Chạy thật CSV vs Parquet 3 lần lấy min/median |
| 4 | [`src/ml_experiments/results/experiment3_data_scalability.csv`](file:///Users/thienngocpham/Documents/Study/big_data_final/src/ml_experiments/results/experiment3_data_scalability.csv) | Đã cập nhật | Có cột `status = ESTIMATED` |
| 5 | [`src/ml_experiments/results/experiment4_resource_scaling.csv`](file:///Users/thienngocpham/Documents/Study/big_data_final/src/ml_experiments/results/experiment4_resource_scaling.csv) | Đã cập nhật | Có cột `status = ESTIMATED` |
| 6 | [`src/ml_experiments/results/EXPERIMENTS_3_AND_4.md`](file:///Users/thienngocpham/Documents/Study/big_data_final/src/ml_experiments/results/EXPERIMENTS_3_AND_4.md) | Đã cập nhật | Tách rõ `[MEASURED]` anchor từ Exp 2 và `[ESTIMATED]` |
| 7 | [`scripts/generate_charts.py`](file:///Users/thienngocpham/Documents/Study/big_data_final/scripts/generate_charts.py) & `docs/images/*.svg` | Đã chạy lại | Chart 2 gắn `[MEASURED]`; Chart 1, 3, 4 gắn `[ESTIMATED]` |
| 8 | [`docs/FINAL_REPORT_EN.md`](file:///Users/thienngocpham/Documents/Study/big_data_final/docs/FINAL_REPORT_EN.md) | Đã cập nhật | Mọi bảng biểu & mục đều gắn nhãn `[MEASURED]` / `[ESTIMATED]` chuẩn xác |
| 9 | [`docs/PRESENTATION_SLIDES_EN.md`](file:///Users/thienngocpham/Documents/Study/big_data_final/docs/PRESENTATION_SLIDES_EN.md) | Đã cập nhật | Slide, Speaker Notes & Q&A minh bạch 100% |

---

## 🎯 LƯU Ý KHI THUYẾT TRÌNH & HỎI ĐÁP (DÀNH CHO THIỆN)

1. **Tuyệt đối không nhận nhầm số `[ESTIMATED]` là đo thật:**
   - Khi trình bày Slide 9–10 (Exp 3 & 4), nói thẳng: *"Since live multi-worker runs for Exp 3 and 4 are pending Docker execution on the full parquet dataset, these curves are analytical projections labeled Estimated, anchored on Tiến's measured 10M Random Forest run from Exp 2."*
   - Giảng viên đánh giá rất cao sự trung thực khoa học khi tách bạch rõ `Measured` vs `Estimated`.
2. **Nếu kịp chạy thật trước 03/12:**
   - Chỉ cần copy `favorita_full_subset.parquet` vào `data/processed/`, bật Docker Desktop và chạy `./scripts/run_experiments_3_and_4.sh`, hệ thống sẽ tự sinh `pipeline_runs.csv` thật để thay thế các bảng `[ESTIMATED]` thành `[MEASURED]`.
