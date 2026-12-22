# Tableau Public 2026.3 Workbook Guide — 1.88 Million US Wildfires (`ST7082CEM`)

This directory contains the packaged and unpackaged Tableau Public 2026.3 workbooks built from the Phase 3 Apache PySpark (`4.3.0`) analytical exports.

> **Important `ST7082CEM` Assignment Rule:**  
> Do **not** publish external Tableau Public web links into your submitted report. Export high-resolution images directly from Tableau Public into your final `.docx` / `.pdf` coursework report.

---

## 1. Workbook & Extract Artifacts

| File | Description |
|---|---|
| `US_Wildfires_Analytics.twbx` | **Primary deliverable (recommended to open).** Self-contained packaged workbook (`2,148,062` bytes) bundling `US_Wildfires_Analytics.twb` and all 8 `.hyper` extracts under `Data/*.hyper`. |
| `US_Wildfires_Analytics.twb` | Unpacked workbook XML (`122,029` bytes) referencing local extracts under `hyper/*.hyper`. |
| `hyper/*.hyper` | 8 Tableau Hyper extract databases generated via `tableauhyperapi` (required by Tableau Public 2026.3 so live CSV `3C242D89` extract prompts do not occur). |
| `tableau_*.csv` | The 8 Phase-3 CSV aggregates exported by `src/eda_and_tableau_export.py` and `src/train_models.py`. |

To regenerate all `.hyper` extracts and rebuild both workbooks after any pipeline change:

```powershell
uv run src\build_tableau_workbook.py
```

---

## 2. Data Sources (8 `.hyper` Extracts)

| Hyper Extract (`hyper/*.hyper`) | Source CSV | Summary Scope |
|---|---|---|
| `annual_trends.hyper` | `tableau_annual_trends.csv` | Yearly fire count, total/mean/median acres burned, large-fire counts, and mean containment days (`1992–2015`) |
| `state_summary.hyper` | `tableau_state_summary.csv` | State-level fire counts, acres burned, lightning vs. arson counts, and containment days (`52` states/territories) |
| `county_hotspots.hyper` | `tableau_county_hotspots.csv` | County-level totals and centroids (`2,798` counties) |
| `seasonal_cause_matrix.hyper` | `tableau_seasonal_cause_matrix.csv` | Multi-dimensional cube across Year, Season, Month, Cause, Size Class (`A–G`), and Land Owner (`79,095` rows) |
| `agency_summary.hyper` | `tableau_agency_summary.csv` | Totals by `SOURCE_SYSTEM_TYPE` (`FED`, `NONFED`, `INTERAGCY`) and `NWCG_REPORTING_AGENCY` (`25` rows) |
| `cluster_profiles.hyper` | `tableau_cluster_profiles.csv` | Summary profiles for PySpark `KMeans(k=6)` wildfire regimes (`6` clusters) |
| `geo_sample_clusters.hyper` | `tableau_geo_sample_clusters.csv` | Spatial sample with `KMeans(k=6)` cluster IDs, coordinates, causes, and sizes (`100,000` points) |
| `model_metrics.hyper` | `tableau_model_metrics.csv` | All `18` PySpark MLlib model benchmark runs across Classification, Regression, and Clustering |

---

## 3. Dashboards & Worksheets Overview

### Dashboard 1 — `1. Spatiotemporal Overview`
1. **`US Wildfire Map (States)`**: Symbol map (`LAT`/`LON` generated, US focus) encoded by `Total Acres Burned` (color) and `Fire Count` (size).
2. **`Top States by Burned Acres`**: Descending bar chart highlighting `AK` (`32,233,094` ac), `ID` (`13,684,335` ac), `CA` (`12,745,859` ac), `TX` (`9,786,218` ac), and `NV` (`9,015,855` ac).
3. **`Annual Acres Burned`**: Continuous line chart (`1992–2015`) with linear regression trendline showing long-term escalation in acres burned.
4. **`Annual Fire Count`**: Discrete yearly bar chart (`1992–2015`) highlighting the `2006` peak in wildfire frequency.

### Dashboard 2 — `2. Causes & Jurisdiction`
1. **`Causes by Burned Acres`**: Ranked bar chart led by `Lightning` (`87,033,501` ac), followed by `Miscellaneous` (`14,394,204` ac) and `Arson` (`9,487,274` ac).
2. **`Cause by Season Heatmap`**: Colored `Square` highlight table showing `Lightning` surging in `Summer` (`219,766` fires) while `Debris Burning` (`190,503`) and `Arson` (`119,421`) peak in `Spring`.
3. **`Ownership & Size Class Matrix`**: Colored `Square` highlight table showing Class `G` mega-fires concentrating burned acreage across `BLM` (`28,060,602` ac), `USFS` (`23,137,899` ac), and `FWS` (`10,876,222` ac).
4. **`Reporting Agency Breakdown`**: Stacked bars grouped by `SOURCE_SYSTEM_TYPE` led by `BLM` (`58,587,608` ac), `FS` (`31,720,145` ac), and `ST/C&L` (`27,953,523` ac).

### Dashboard 3 — `3. MLlib Regimes & Models`
1. **`K-Means Regimes Map (k=6)`**: Spatial scatter map of the `100,000`-fire sample across Contiguous US, Alaska, Hawaii, and Puerto Rico colored by cluster (`0–5`).
2. **`Cluster Profiles (k=6)`**: Ranked bar chart demonstrating severe skew — Cluster `0` (`151,751` fires) drives `136,000,895` burned acres (`97.1%` of total acreage).
3. **`MLlib Model Benchmarks`**: Grouped comparison across all `18` runs (`GBTClassifier` top `ROC-AUC = 0.8259`, `GBTRegressor` lowest `RMSE = 1.2201`, and `KMeans(k=6)` best `Silhouette = 0.2980`).

### Standalone Map Sheet
- **`County Burned Hotspots`**: Dedicated county-level hotspot map across `2,798` US counties (`Avg(Centroid Longitude)` vs. `Avg(Centroid Latitude)`), useful for exporting an extra regional zoom figure if desired in your report.

---

## 4. Exporting Report-Ready Images from Tableau Public 2026.3

> *Note:* Tableau Public Desktop disables `Dashboard -> Export Image...` (available in paid Tableau Desktop), so clean high-resolution dashboard captures should use **Presentation Mode (`F7`)** or **Worksheet -> Export -> Image...** for individual sheets.

1. Double-click **`output\tableau\US_Wildfires_Analytics.twbx`** (or launch `tabpublic.exe` with that path).
2. Maximize the Tableau Public window and press **`Ctrl + 1`** (or click **Show Me** in the top-right) to collapse the `Show Me` overlay so right-side bar labels display cleanly without overlap.
3. Optional interactive inspection before exporting:
   - Hover any point/bar for full tooltip metrics (exact counts, containment days, RMSE/ROC-AUC metrics, or state/cluster attributes).
   - Click the small funnel icon (**Use as Filter**) on `US Wildfire Map (States)` or `Cause by Season Heatmap` to cross-filter linked panels interactively.
4. For each dashboard tab (`1. Spatiotemporal Overview`, `2. Causes & Jurisdiction`, `3. MLlib Regimes & Models`):
   - Press **`F7`** to toggle full-screen **Presentation Mode** (hides sidebars and toolbars cleanly) and capture via **Snipping Tool (`Win + Shift + S`)** -> save to `output/figures/` (press **`Esc`** or **`F7`** to exit Presentation Mode).
5. Switch to the **`County Burned Hotspots`** sheet tab and select **Worksheet -> Export -> Image...** (or Presentation Mode **`F7`**) to export the standalone county-level figure for your EDA section.
