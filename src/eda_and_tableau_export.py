"""Phase 3A: Distributed PySpark SQL exploratory analysis and Tableau CSV exports."""

from __future__ import annotations

import shutil
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark_session import PROJECT_ROOT, create_spark_session

CLEAN_PARQUET_DIR = PROJECT_ROOT / "data" / "parquet" / "fires_clean"
TABLEAU_DIR = PROJECT_ROOT / "output" / "tableau"


def write_single_csv(df: DataFrame, output_file: Path) -> None:
    """Coalesce a small aggregated Spark DataFrame to one headered CSV file for Tableau."""
    tmp_dir = output_file.parent / f"_tmp_{output_file.stem}"
    if tmp_dir.exists():
        shutil.rmtree(tmp_dir)
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(tmp_dir.as_posix())
    part_files = list(tmp_dir.glob("part-*.csv"))
    if not part_files:
        raise RuntimeError(f"Expected CSV part file in {tmp_dir}, found none.")
    output_file.parent.mkdir(parents=True, exist_ok=True)
    if output_file.exists():
        output_file.unlink()
    shutil.move(str(part_files[0]), str(output_file))
    shutil.rmtree(tmp_dir)


def run_eda_and_exports(spark: SparkSession | None = None) -> None:
    """Compute Spark SQL spatiotemporal summaries and export Tableau-ready CSV tables."""
    t0 = time.perf_counter()
    owns_spark = spark is None
    if spark is None:
        spark = create_spark_session(app_name="WildfiresPhase3EDA")

    if not CLEAN_PARQUET_DIR.exists():
        raise FileNotFoundError(f"Cleaned Parquet not found at {CLEAN_PARQUET_DIR}. Run clean_and_features.py first.")

    df = spark.read.parquet(CLEAN_PARQUET_DIR.as_posix()).cache()
    total_fires = df.count()
    total_acres = df.agg(F.sum("FIRE_SIZE")).first()[0]
    print(f"Loaded cleaned Parquet: {total_fires:,} fires | {total_acres:,.0f} total acres burned")

    # 1. Annual wildfire trends (1992-2015)
    annual_df = (
        df.groupBy("FIRE_YEAR")
        .agg(
            F.count("*").alias("fire_count"),
            F.round(F.sum("FIRE_SIZE"), 2).alias("total_acres"),
            F.round(F.avg("FIRE_SIZE"), 2).alias("mean_acres"),
            F.round(F.expr("percentile_approx(FIRE_SIZE, 0.5)"), 2).alias("median_acres"),
            F.sum("IS_LARGE_FIRE").alias("large_fire_count"),
            F.round(F.avg("CONTAINMENT_DAYS"), 2).alias("mean_containment_days"),
        )
        .orderBy("FIRE_YEAR")
    )
    write_single_csv(annual_df, TABLEAU_DIR / "tableau_annual_trends.csv")

    # 2. State-level wildfire profile
    state_df = (
        df.groupBy("STATE")
        .agg(
            F.count("*").alias("fire_count"),
            F.round(F.sum("FIRE_SIZE"), 2).alias("total_acres"),
            F.round(F.avg("FIRE_SIZE"), 2).alias("mean_acres"),
            F.sum("IS_LARGE_FIRE").alias("large_fire_count"),
            F.sum(F.when(F.col("STAT_CAUSE_DESCR") == "Lightning", 1).otherwise(0)).alias("lightning_fires"),
            F.sum(F.when(F.col("STAT_CAUSE_DESCR") == "Arson", 1).otherwise(0)).alias("arson_fires"),
            F.round(F.avg("CONTAINMENT_DAYS"), 2).alias("mean_containment_days"),
        )
        .orderBy(F.desc("total_acres"))
    )
    write_single_csv(state_df, TABLEAU_DIR / "tableau_state_summary.csv")

    # 3. County/FIPS hotspot summary (for US county map & top-risk rankings)
    county_df = (
        df.filter(F.col("FIPS_CODE").isNotNull() & F.col("FIPS_NAME").isNotNull())
        .groupBy("STATE", "FIPS_CODE", "FIPS_NAME")
        .agg(
            F.count("*").alias("fire_count"),
            F.round(F.sum("FIRE_SIZE"), 2).alias("total_acres"),
            F.round(F.avg("FIRE_SIZE"), 2).alias("mean_acres"),
            F.sum("IS_LARGE_FIRE").alias("large_fire_count"),
            F.round(F.avg("LATITUDE"), 4).alias("centroid_lat"),
            F.round(F.avg("LONGITUDE"), 4).alias("centroid_lon"),
        )
        .orderBy(F.desc("total_acres"))
    )
    write_single_csv(county_df, TABLEAU_DIR / "tableau_county_hotspots.csv")

    # 4. Seasonal x Cause x Size Class x Ownership cube
    cube_df = (
        df.groupBy("FIRE_YEAR", "SEASON", "DISCOVERY_MONTH", "STAT_CAUSE_DESCR", "FIRE_SIZE_CLASS", "OWNER_DESCR")
        .agg(
            F.count("*").alias("fire_count"),
            F.round(F.sum("FIRE_SIZE"), 2).alias("total_acres"),
            F.round(F.avg("CONTAINMENT_DAYS"), 2).alias("mean_containment_days"),
        )
    )
    write_single_csv(cube_df, TABLEAU_DIR / "tableau_seasonal_cause_matrix.csv")

    # 5. Reporting agency breakdown
    agency_df = (
        df.groupBy("SOURCE_SYSTEM_TYPE", "NWCG_REPORTING_AGENCY")
        .agg(
            F.count("*").alias("fire_count"),
            F.round(F.sum("FIRE_SIZE"), 2).alias("total_acres"),
            F.sum("IS_LARGE_FIRE").alias("large_fire_count"),
        )
        .orderBy(F.desc("fire_count"))
    )
    write_single_csv(agency_df, TABLEAU_DIR / "tableau_agency_summary.csv")

    print("=== Top 5 States by Total Burned Acres ===")
    state_df.show(5, truncate=False)
    print("=== Top 5 Statistical Causes ===")
    (
        df.groupBy("STAT_CAUSE_DESCR")
        .agg(F.count("*").alias("fires"), F.round(F.sum("FIRE_SIZE"), 1).alias("acres"))
        .orderBy(F.desc("fires"))
        .show(15, truncate=False)
    )

    df.unpersist()
    print(f"Phase 3A EDA exports written to {TABLEAU_DIR} in {time.perf_counter() - t0:.1f}s.")
    if owns_spark:
        spark.stop()


if __name__ == "__main__":
    run_eda_and_exports()
