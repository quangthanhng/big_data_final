# Cross-Check & Verification Log (Tasks T21 & T22)

**Reviewer:** Sơn  
**Date:** 2026-12-03  
**Scope:** `docs/FINAL_REPORT_EN.md`, `docs/FINAL_REPORT_EN.pdf`, `docs/PRESENTATION_SLIDES_EN.md`, `docs/PRESENTATION_SLIDES_EN.pptx`, `docs/images/chart1-4.svg`, and `src/ml_experiments/results/`.

---

## 1. Issues Found & Fixed (Task T21)

1. **Broken Machine-Specific File Links (`FINAL_REPORT_EN.md`):** Replaced 15 hardcoded `file:///Users/thienngocpham/Documents/Study/big_data_final/...` links with portable relative paths (`../src/...`, `../docker/...`).
2. **AI Usage Declaration Placement & Completeness (Task T18):** Moved `AI Usage Declaration` to the back matter (after `Conclusion`, excluded from the 8–12 page main body count) and expanded it to explicitly distinguish AI-assisted scaffolding from team-executed and verified Spark runs.
3. **Missing Academic References (Task T18):** Added official references for **Apache Spark 3.5.0 Documentation**, **Apache Parquet Format**, **Amdahl (1967)**, **Karp & Flatt (1990)**, and full Kaggle dataset URL.
4. **Window Range Clarity (Task T17):** Clarified in Section 5.2 that lags use `rangeBetween(-k, -k)` while rolling means use `rangeBetween(-n, -1)` (matching `src/ml_experiments/features.py` lines 105–110).
5. **Missing Root `README.md` & Report Appendices (Task T19):** Created root `README.md` and added `Appendix A` (Configuration & Versions), `Appendix B` (Execution Logs & Spark UI), and `Appendix C` (Step-by-Step Reproducibility Guide) to `FINAL_REPORT_EN.md`.
6. **Main Body Page Budget (Task T20):** Exported `docs/FINAL_REPORT_EN.pdf` (15 pages total; main body Sections 1–9 spans ~12 pages, within the 8–12 page target and well below the 20-page ceiling).
7. **Presentation Deck Export (Task T23):** Built 14-slide `docs/PRESENTATION_SLIDES_EN.pptx` with speaker notes, regenerated charts (`chart1`–`chart4`), and Spark UI captures, then exported `docs/PRESENTATION_SLIDES_EN.pdf`.

---

## 2. Data Consistency Matrix (Task T22)

| ID | Metric | Raw CSV / JSON Source | Report | Charts (`SVG`) | Slides (`PPTX`) | Status |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: |
| **S01** | CSV vs. Parquet Size | `933.85 MB` → `143.10 MB` (`84.68%` ↓) | ✓ | ✓ (`chart1`) | ✓ (Slide 4) | **Verified** |
| **S02** | CSV vs. Parquet Query Latency | Query A: `16.22 s` → `1.09 s` (`14.88×`); Query B: `13.14 s` → `0.46 s` (`28.57×`) | ✓ | ✓ (`chart1`) | ✓ (Slide 4) | **Verified** |
| **S03** | Exp 2 Models | Base `0.6301`; LR `0.5481` (`176.4s`); RF `0.5229` (`1295.3s`); GBT `0.5206` (`11211.4s`) | ✓ | ✓ (`chart2`) | ✓ (Slide 7) | **Verified** |
| **S04** | Exp 2 Speed Ratios | GBT/RF = `8.66×` (`~8.7×`); RF/LR = `7.34×` (`~7.3×`) | ✓ | ✓ (`chart2`) | ✓ (Slide 7) | **Verified** |
| **S05** | Exp 3 Total Time (2M/5M/10M) | `98.90 s` / `221.49 s` / `433.41 s` | ✓ | ✓ (`chart3`) | ✓ (Slide 9) | **Verified** |
| **S06** | Exp 3/4 Window Shuffle | `143.0–143.1 MiB` (Spark UI SQL DAG & Stages) | ✓ | N/A | ✓ (Slide 6) | **Verified** |
| **S07** | Exp 3 NWRMSLE | `0.52162` / `0.52520` / `0.52337` | ✓ | ✓ (`chart3`) | ✓ (Slide 9) | **Verified** |
| **S08** | Exp 4 Worker Scaling (1/2/3W) | `519.51 s` (`1.00×`) / `432.02 s` (`1.20×`) / `527.42 s` (`0.985×`) | ✓ | ✓ (`chart4`) | ✓ (Slide 10) | **Verified** |
| **S09** | Karp–Flatt Serial Fraction | `s_eff = 0.6632` (`66.3%` single-host) | ✓ | N/A | ✓ (Slide 10) | **Verified** |
| **S10** | Spark UI Disk Spill | `Disk Used = 0.0 B` on Exp 4 (`1w`/`2w`/`3w`) | ✓ | N/A | ✓ (Slide 10) | **Verified** |
| **S11** | Business Impact (`[ESTIMATED]`) | `~$446,250/yr` (explicit parameters) | ✓ | N/A | ✓ (Slide 11) | **Verified** |
| **S12** | Dataset Row Counts | `125,497,040` raw; `10,075,199` subset; `9,653,492` FE | ✓ | ✓ | ✓ (Slides 3–6) | **Verified** |
| **S13** | 125.5M Pandas RAM (`[ESTIMATED]`) | `~35.6 GiB` Peak RSS (joined) / `~51.6 GiB` (post-FE + sort) | ✓ | N/A | ✓ (Slide 2) | **Verified** |
| **S14** | Cloud Dataproc Cost (`[ESTIMATED]`) | `$24.99–$91.93/mo` ephemeral vs. `$3,258.30/mo` 24×7 | ✓ | N/A | ✓ (Slide 11) | **Verified** |
