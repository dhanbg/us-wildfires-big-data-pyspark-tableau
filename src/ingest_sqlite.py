"""Phase 1: Ingest the FPA_FOD_20170508.sqlite Fires table into partitioned Parquet via PySpark."""

from __future__ import annotations

import os
import sqlite3
import sys
import time
import zipfile
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql import types as T

from spark_session import PROJECT_ROOT, create_spark_session

DATA_DIR = PROJECT_ROOT / "data"
RAW_SQLITE = DATA_DIR / "FPA_FOD_20170508.sqlite"
PARQUET_DIR = DATA_DIR / "parquet" / "fires"
JULIAN_EPOCH_OFFSET = 2440587.5  # Julian date of Unix epoch 1970-01-01 00:00:00 UTC


def locate_or_extract_sqlite() -> Path:
    """Locate FPA_FOD_20170508.sqlite in data/ or extract it from an archive in data/ or Downloads."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    if RAW_SQLITE.exists():
        return RAW_SQLITE

    candidates = list(DATA_DIR.glob("*.zip"))
    downloads = Path.home() / "Downloads"
    if downloads.exists():
        for pat in ("*FPA*FOD*.sqlite", "*188*wildfires*.zip", "*RDS-2013-0009.4*.zip", "archive*.zip"):
            candidates.extend(downloads.glob(pat))

    for cand in candidates:
        if cand.suffix.lower() == ".sqlite" and cand.name.lower() == "fpa_fod_20170508.sqlite":
            print(f"Found SQLite in Downloads: {cand}")
            return cand
        if cand.suffix.lower() == ".zip":
            with zipfile.ZipFile(cand) as zf:
                matches = [m for m in zf.namelist() if m.lower().endswith("fpa_fod_20170508.sqlite")]
                if matches:
                    print(f"Extracting {matches[0]} from {cand} -> {RAW_SQLITE} ...")
                    with zf.open(matches[0]) as src, open(RAW_SQLITE, "wb") as dst:
                        while chunk := src.read(8 * 1024 * 1024):
                            dst.write(chunk)
                    return RAW_SQLITE

    raise FileNotFoundError(
        f"Dataset not found at {RAW_SQLITE}. Download FPA_FOD_20170508.sqlite from "
        "https://www.kaggle.com/datasets/rtatman/188-million-us-wildfires and place it (or the .zip) "
        f"inside {DATA_DIR}."
    )


def inspect_sqlite_schema(db_path: Path) -> tuple[list[tuple[str, str]], int]:
    """Read SQLite metadata for Fires using standard library sqlite3 before JDBC load."""
    with sqlite3.connect(db_path) as conn:
        cols = [(row[1], row[2] or "TEXT") for row in conn.execute("PRAGMA table_info(Fires)").fetchall()]
        row_count = conn.execute("SELECT COUNT(*) FROM Fires").fetchone()[0]
    return cols, int(row_count)


def main() -> None:
    t0 = time.perf_counter()
    print(f"User: {os.environ.get('USERNAME', 'unknown')} | Host: {os.environ.get('COMPUTERNAME', 'unknown')}")
    db_path = locate_or_extract_sqlite()
    print(f"SQLite Source: {db_path} ({db_path.stat().st_size / (1024 ** 2):.2f} MB)")

    cols, sqlite_count = inspect_sqlite_schema(db_path)
    print(f"SQLite Fires columns: {len(cols)} | Exact row count: {sqlite_count:,}")

    # Exclude SpatiaLite binary geometry blob (Shape) only if present, keeping >= 97% of original columns.
    selected_schema = [(name, ctype) for name, ctype in cols if name.lower() != "shape" and "BLOB" not in ctype.upper()]
    selected_cols = [name for name, _ in selected_schema]
    col_expr = ", ".join(f'"{c}"' for c in selected_cols)
    retention_pct = (len(selected_cols) / len(cols)) * 100.0
    print(f"Selected columns via JDBC: {len(selected_cols)}/{len(cols)} ({retention_pct:.1f}% retained)")

    spark = create_spark_session(app_name="WildfiresPhase1Ingest")
    print(f"Spark Version: {spark.version} | Python: {sys.version.split()[0]}")

    # Partition JDBC reads by contiguous OBJECTID range for balanced parallel SQLite extraction.
    with sqlite3.connect(db_path) as conn:
        min_id, max_id = conn.execute("SELECT MIN(OBJECTID), MAX(OBJECTID) FROM Fires").fetchone()

    subquery = f"(SELECT {col_expr} FROM Fires) AS fires_src"
    df_raw = (
        spark.read.format("jdbc")
        .option("url", f"jdbc:sqlite:{db_path.as_posix()}")
        .option("dbtable", subquery)
        .option("driver", "org.sqlite.JDBC")
        .option("partitionColumn", "OBJECTID")
        .option("lowerBound", str(min_id))
        .option("upperBound", str(max_id))
        .option("numPartitions", "8")
        .option("fetchsize", "10000")
        .load()
    )

    # SQLite custom affinities (int16, int32, float64, realdate) default to Decimal(38,18) in Spark JDBC;
    # normalize them explicitly to native IntegerType, DoubleType, and StringType before writing Parquet.
    cast_exprs = []
    for name, ctype in selected_schema:
        low = ctype.lower()
        if low in ("integer", "int16", "int32"):
            cast_exprs.append(F.col(name).cast(T.IntegerType()).alias(name))
        elif low in ("float64", "real", "double", "realdate"):
            cast_exprs.append(F.col(name).cast(T.DoubleType()).alias(name))
        else:
            cast_exprs.append(F.col(name).cast(T.StringType()).alias(name))
    df_typed = df_raw.select(*cast_exprs)

    # Standardize Julian dates (days since 4713 BC noon) into SQL Date columns while keeping originals.
    df_std = (
        df_typed
        .withColumn("DISCOVERY_DT", F.to_date(F.from_unixtime((F.col("DISCOVERY_DATE") - F.lit(JULIAN_EPOCH_OFFSET)) * 86400.0)))
        .withColumn("CONT_DT", F.to_date(F.from_unixtime((F.col("CONT_DATE") - F.lit(JULIAN_EPOCH_OFFSET)) * 86400.0)))
    )

    PARQUET_DIR.parent.mkdir(parents=True, exist_ok=True)
    df_std.write.mode("overwrite").partitionBy("FIRE_YEAR").parquet(PARQUET_DIR.as_posix())

    df_verify = spark.read.parquet(PARQUET_DIR.as_posix())
    pq_count = df_verify.count()
    print(f"Verified Parquet row count: {pq_count:,} | Columns: {len(df_verify.columns)}")
    df_verify.printSchema()
    df_verify.select(
        "FOD_ID", "FIRE_YEAR", "STATE", "STAT_CAUSE_DESCR", "FIRE_SIZE", "FIRE_SIZE_CLASS", "DISCOVERY_DT", "CONT_DT"
    ).show(5, truncate=False)

    spark.stop()
    print(f"Phase 1 ingestion finished in {time.perf_counter() - t0:.1f}s.")


if __name__ == "__main__":
    main()
