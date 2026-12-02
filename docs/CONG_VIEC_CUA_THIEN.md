# 📘 TÀI LIỆU TỔNG HỢP CÔNG VIỆC CỦA THIỆN (PHẠM NGỌC THIỆN)

> **Thành viên:** Phạm Ngọc Thiện  
> **Vai trò:** System Performance, Report & Pitch Lead (Thực nghiệm mở rộng + Báo cáo & Thuyết trình)  
> **Dự án:** Corporación Favorita Grocery Sales Forecasting trên Apache Spark & Docker  
> **Cập nhật mới nhất:** 02/12/2026 (**ĐÃ CHẠY THẬT 100% CẢ EXP 0, EXP 1, EXP 3 & EXP 4**)

---

## ✅ TOÀN BỘ KẾT QUẢ ĐO THẬT (`[MEASURED]`) VS. ƯỚC LƯỢNG (`[ESTIMATED]`)

1. **Những phần đã ĐO THẬT 100% (`[MEASURED]`):**
   - **EDA & Subset ETL (Thành):** `125,497,040` dòng gốc (`01_eda.ipynb`) → `10,075,199` dòng sạch (`favorita_full_subset.parquet`, `144 MB`).
   - **Thí nghiệm 0 (`experiment0_bigdata_justification.csv`):** Đo thật Pandas 1%–100% (`100%` = `3,552.6 MB` DF RAM / `2,925.1 MB` Peak RSS / `13.72 s`).
   - **Thí nghiệm 1 (`experiment1_storage_benchmark.csv/.json`):** CSV `933.85 MB` vs Parquet `143.10 MB` (**↓ 84.68%**); Query A `16.22 s` → `1.09 s` (**14.88×**); Query B `13.14 s` → `0.46 s` (**28.57×**).
   - **Thí nghiệm 2 (Tiến — `experiment2_full.json`):** 9.35M train / 299k test: Baseline `0.6301`, LR `0.5481` (`2.9m`), RF `0.5229` (`21.6m`), GBT `0.5206` (`3.1h`).
   - **Thí nghiệm 3 (`pipeline_runs.csv` — 2 Workers, 4 Cores, `1200m`):**
     - `exp3_2M` (`1.90M` feats): **`98.90 s`** (`NWRMSLE: 0.52162`, `RMSE: 21.09`).
     - `exp3_5M` (`4.78M` feats): **`221.49 s`** (`NWRMSLE: 0.52520`, `RMSE: 20.50`).
     - `exp3_10M` (`9.59M` feats): **`433.41 s`** (`NWRMSLE: 0.52337`, `RMSE: 19.72`).
   - **Thí nghiệm 4 (`pipeline_runs.csv` — Full `9.65M` Feats, Docker VM `4 CPUs / 5.78 GiB`):**
     - `exp4_1w` (`1` worker, `2` cores): **`519.51 s`** (`1.00×`).
     - `exp4_2w` (`2` workers, `4` cores): **`432.02 s`** (**`1.20×`**, tối ưu nhất khi khớp `4/4` CPU vật lý của VM).
     - `exp4_3w` (`3` workers, `6` vCPUs): **`527.42 s`** (**`0.985×`**, chậm hơn 2W do 6 vCPU vượt quá 4 CPU vật lý + 3-way bridge shuffle).

2. **Những phần giữ nhãn ƯỚC LƯỢNG (`[ESTIMATED]`):**
   - Ngoại suy Pandas lên **125.5M dòng** (`~35.6 GB` Peak RSS) và **125.5M + Feature Engineering + Sort** (`~51.6 GB` Peak RSS).
   - Chi phí **Cloud Dataproc** (`~$2.71/ngày`, `~$81.30/tháng` cho cụm 9 node `n2-standard-8`) và Mô hình tài chính giả định (`~$446k/năm`).

---

## 📂 BẢNG ĐỒ DELIVERABLES ĐÃ HOÀN TẤT

| File | Vai trò |
| :--- | :--- |
| [`src/ml_experiments/results/pipeline_runs.csv`](file:///Users/thienngocpham/Documents/Study/big_data_final/src/ml_experiments/results/pipeline_runs.csv) | Log chạy thật 6 runs (`exp3_2M/5M/10M`, `exp4_1w/2w/3w`) |
| `src/ml_experiments/results/pipeline_exp*.json` | 6 file JSON chi tiết từng lần chạy + feature importances |
| [`src/ml_experiments/results/EXPERIMENTS_3_AND_4.md`](file:///Users/thienngocpham/Documents/Study/big_data_final/src/ml_experiments/results/EXPERIMENTS_3_AND_4.md) | Phân tích chi tiết số đo thật Exp 3 & 4 |
| [`docs/images/chart1..4_*.svg`](file:///Users/thienngocpham/Documents/Study/big_data_final/docs/images) | 4 biểu đồ SVG đều là số `[MEASURED]` thật |
| [`docs/images/screenshots/`](file:///Users/thienngocpham/Documents/Study/big_data_final/docs/images/screenshots) | Ảnh Spark UI Executors & Spark Master 3 Workers |
| [`docs/FINAL_REPORT_EN.md`](file:///Users/thienngocpham/Documents/Study/big_data_final/docs/FINAL_REPORT_EN.md) | Báo cáo cuối kỳ tiếng Anh đầy đủ & chuẩn rubric |
| [`docs/PRESENTATION_SLIDES_EN.md`](file:///Users/thienngocpham/Documents/Study/big_data_final/docs/PRESENTATION_SLIDES_EN.md) | 14 Slide thuyết trình 15 phút + Speaker Notes + Q&A |
| [`archive_simulated/`](file:///Users/thienngocpham/Documents/Study/big_data_final/archive_simulated) | Backup riêng các file số mô phỏng cũ (không lẫn vào `results/`) |
