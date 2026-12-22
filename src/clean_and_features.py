"""Phase 2: Data quality audit, cleaning, and feature engineering in PySpark."""

from __future__ import annotations

import math
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from spark_session import PROJECT_ROOT, create_spark_session

RAW_PARQUET_DIR = PROJECT_ROOT / "data" / "parquet" / "fires"
CLEAN_PARQUET_DIR = PROJECT_ROOT / "data" / "parquet" / "fires_clean"
AUDIT_CSV_DIR = PROJECT_ROOT / "output" / "audit"


def _parse_hhmm_hour(col_name: str) -> F.Column:
    """Safely parse 4-digit HHMM strings into integer hour [0..23], returning null if invalid."""
    cleaned = F.trim(F.col(col_name).cast(T.StringType()))
    padded = F.lpad(cleaned, 4, "0")
    hour = F.substring(padded, 1, 2).cast(T.IntegerType())
    minute = F.substring(padded, 3, 2).cast(T.IntegerType())
    return (
        F.when(
            cleaned.rlike(r"^\d{1,4}$") & hour.between(0, 23) & minute.between(0, 59),
            hour,
        )
        .otherwise(F.lit(None).cast(T.IntegerType()))
    )


def compute_null_audit(df: DataFrame) -> DataFrame:
    """Compute per-column non-null counts, null counts, and null percentages using PySpark."""
    total = df.count()
    agg_exprs = [F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in df.columns]
    counts_row = df.agg(*agg_exprs).collect()[0].asDict()
    schema_map = dict(df.dtypes)
    rows = [
        (col_name, schema_map[col_name], total, int(counts_row[col_name]), round((counts_row[col_name] / total) * 100.0, 2) if total else 0.0)
        for col_name in df.columns
    ]
    return df.sparkSession.createDataFrame(
        rows, ["column_name", "spark_type", "total_rows", "null_rows", "null_pct"]
    )


def clean_and_engineer_features(df_raw: DataFrame) -> tuple[DataFrame, dict[str, int]]:
    """Clean FPA FOD records and derive temporal, duration, and severity features without dropping original attributes."""
    raw_count = df_raw.count()

    # Deduplicate on global unique FOD_ID defensively if duplicate rows appear.
    df_dedup = df_raw.dropDuplicates(["FOD_ID"])
    dedup_count = df_dedup.count()

    # Validate core domain bounds: positive burned area and valid US/territory coordinates.
    df_valid = df_dedup.filter(
        F.col("FIRE_SIZE").isNotNull()
        & (F.col("FIRE_SIZE") > 0.0)
        & F.col("LATITUDE").between(17.0, 72.0)
        & F.col("LONGITUDE").between(-180.0, -64.0)
        & F.col("DISCOVERY_DT").isNotNull()
    )
    valid_count = df_valid.count()

    two_pi = 2.0 * math.pi
    doy_angle = two_pi * (F.col("DISCOVERY_DOY").cast(T.DoubleType()) / F.lit(366.0))

    df_feat = (
        df_valid
        # Impute high-level categorical descriptors explicitly rather than dropping rows.
        .withColumn("STAT_CAUSE_DESCR", F.coalesce(F.trim(F.col("STAT_CAUSE_DESCR")), F.lit("Missing/Undefined")))
        .withColumn("OWNER_DESCR", F.coalesce(F.trim(F.col("OWNER_DESCR")), F.lit("MISSING/NOT SPECIFIED")))
        .withColumn("NWCG_REPORTING_AGENCY", F.coalesce(F.trim(F.col("NWCG_REPORTING_AGENCY")), F.lit("UNKNOWN")))
        .withColumn("SOURCE_SYSTEM_TYPE", F.coalesce(F.trim(F.col("SOURCE_SYSTEM_TYPE")), F.lit("UNKNOWN")))
        .withColumn("STATE", F.upper(F.trim(F.col("STATE"))))
        .withColumn("FIRE_SIZE_CLASS", F.upper(F.trim(F.col("FIRE_SIZE_CLASS"))))
        # Temporal derivations
        .withColumn("DISCOVERY_MONTH", F.month(F.col("DISCOVERY_DT")))
        .withColumn("DISCOVERY_DOW", F.dayofweek(F.col("DISCOVERY_DT")))  # 1=Sun .. 7=Sat
        .withColumn("IS_WEEKEND", F.when(F.col("DISCOVERY_DOW").isin(1, 7), F.lit(1)).otherwise(F.lit(0)))
        .withColumn(
            "SEASON",
            F.when(F.col("DISCOVERY_MONTH").isin(12, 1, 2), F.lit("Winter"))
            .when(F.col("DISCOVERY_MONTH").isin(3, 4, 5), F.lit("Spring"))
            .when(F.col("DISCOVERY_MONTH").isin(6, 7, 8), F.lit("Summer"))
            .otherwise(F.lit("Fall")),
        )
        .withColumn("DISCOVERY_HOUR", _parse_hhmm_hour("DISCOVERY_TIME"))
        .withColumn("SIN_DOY", F.sin(doy_angle))
        .withColumn("COS_DOY", F.cos(doy_angle))
        # Containment duration & completeness indicator
        .withColumn("HAS_CONT_DATE", F.when(F.col("CONT_DT").isNotNull(), F.lit(1)).otherwise(F.lit(0)))
        .withColumn(
            "CONTAINMENT_DAYS",
            F.when(
                F.col("CONT_DT").isNotNull() & (F.col("CONT_DT") >= F.col("DISCOVERY_DT")),
                F.datediff(F.col("CONT_DT"), F.col("DISCOVERY_DT")).cast(T.DoubleType()),
            ).otherwise(F.lit(None).cast(T.DoubleType())),
        )
        # Severity / burned-area targets (kept separate from non-leakage predictor features)
        .withColumn("LOG_FIRE_SIZE", F.log1p(F.col("FIRE_SIZE").cast(T.DoubleType())))
        .withColumn(
            "IS_LARGE_FIRE",
            F.when(F.col("FIRE_SIZE_CLASS").isin("E", "F", "G") | (F.col("FIRE_SIZE") >= 300.0), F.lit(1)).otherwise(F.lit(0)),
        )
    )

    stats = {
        "raw_rows": raw_count,
        "after_dedup_rows": dedup_count,
        "after_domain_validation_rows": valid_count,
        "dropped_invalid_rows": raw_count - valid_count,
        "original_columns_retained": len(df_raw.columns),
        "total_columns_with_engineered": len(df_feat.columns),
    }
    return df_feat, stats


def run_cleaning(spark: SparkSession | None = None) -> dict[str, int]:
    """Execute Phase 2 cleaning and feature engineering on ingested Parquet data."""
    t0 = time.perf_counter()
    owns_spark = spark is None
    if spark is None:
        spark = create_spark_session(app_name="WildfiresPhase2Clean")

    if not RAW_PARQUET_DIR.exists():
        raise FileNotFoundError(f"Ingested Parquet not found at {RAW_PARQUET_DIR}. Run ingest_sqlite.py first.")

    df_raw = spark.read.parquet(RAW_PARQUET_DIR.as_posix())
    df_audit = compute_null_audit(df_raw)
    AUDIT_CSV_DIR.mkdir(parents=True, exist_ok=True)
    df_audit.coalesce(1).write.mode("overwrite").option("header", True).csv((AUDIT_CSV_DIR / "null_audit_raw").as_posix())

    df_clean, stats = clean_and_engineer_features(df_raw)
    CLEAN_PARQUET_DIR.parent.mkdir(parents=True, exist_ok=True)
    df_clean.write.mode("overwrite").partitionBy("FIRE_YEAR").parquet(CLEAN_PARQUET_DIR.as_posix())

    print("=== Phase 2 Cleaning Summary ===")
    for k, v in stats.items():
        print(f"  {k}: {v:,}")
    print(f"Phase 2 finished in {time.perf_counter() - t0:.1f}s -> {CLEAN_PARQUET_DIR}")

    if owns_spark:
        spark.stop()
    return stats


if __name__ == "__main__":
    run_cleaning()
