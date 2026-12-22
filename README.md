# 1.88 Million US Wildfires (1992–2015) — PySpark & Tableau (`ST7082CEM`)

**Student:** Dhan Bahadur Gurung (ID: `260043`)  
**Module:** `ST7082CEM` — Big Data Management and Data Visualisation (Coventry University / Softwarica College)  
**Dataset:** [1.88 Million US Wildfires (`FPA_FOD_20170508.sqlite`, `Fires` table)](https://www.kaggle.com/datasets/rtatman/188-million-us-wildfires) (Short, 2017, DOI: `10.2737/RDS-2013-0009.4`)

> Note: Raw dataset (`data/FPA_FOD_20170508.sqlite`, `758.92 MiB`), Parquet intermediates (`data/parquet/`), and JAR binaries (`jars/`) are excluded via `.gitignore`.

## Project Structure

- `src/spark_session.py` — Windows PySpark `4.3.0` session factory (`BareLocalFileSystem` + SQLite JDBC)
- `src/ingest_sqlite.py` — Phase 1 parallel JDBC ingestion (`OBJECTID` 8 partitions, Julian date conversion, `38/39` columns = `97.4%` retained)
- `src/clean_and_features.py` — Phase 2 distributed null audit, domain validation, and 11 engineered features (`1,880,465` rows, `51` columns)
- `src/eda_and_tableau_export.py` — Phase 3A Spark SQL aggregations and 5 CSV exports
- `src/train_models.py` — Phase 3B PySpark MLlib experiments (18 models: Classification, Regression, Clustering) and 3 CSV exports
- `src/run_pipeline.py` — End-to-end pipeline orchestrator
- `src/build_tableau_workbook.py` — Tableau `.hyper` extract & `.twb`/`.twbx` generator
- `output/tableau/US_Wildfires_Analytics.twbx` — Packaged Tableau Public `2026.3` workbook (12 worksheets, 3 dashboards)
- `output/tableau/TABLEAU_DASHBOARD_GUIDE.md` — Dashboard & export guide
- `output/figures/` — Exported Tableau dashboard PNGs

## Setup & Reproduction

1. Install **Eclipse Temurin JDK 17**, **uv**, and **Tableau Public 2026.3**.
2. Restore Python dependencies:
   ```powershell
   uv sync
   ```
3. Download `FPA_FOD_20170508.sqlite` from Kaggle into `data/` and place `sqlite-jdbc-3.55.0.0.jar` + `hadoop-bare-naked-local-fs-0.1.0.jar` inside `jars/`.
4. Run the PySpark pipeline:
   ```powershell
   uv run src\run_pipeline.py
   ```
5. Open `output/tableau/US_Wildfires_Analytics.twbx` in **Tableau Public 2026.3** (or regenerate it via `uv run src\build_tableau_workbook.py`).

## Summary Results (`N = 1,880,465`, `140,132,549.55` Total Acres Burned)

| Task | Best Model | Primary Metric | Secondary Metric |
|---|---|---|---|
| 13-Class Cause (`STAT_CAUSE_DESCR`) | `DecisionTreeClassifier` | `weighted_f1 = 0.3940` | `accuracy = 0.4477` |
| Binary Large Fire (`IS_LARGE_FIRE`, `>=300` ac) | `GBTClassifier` | `roc_auc = 0.8259` | `weighted_f1 = 0.9803` |
| Regression (`LOG_FIRE_SIZE`) | `GBTRegressor` | `rmse = 1.2201` | `r2 = 0.1695` |
| Clustering (`Wildfire_Regimes`) | `KMeans(k=6)` | `silhouette = 0.2980` | `wsse = 5,779,515.11` |
