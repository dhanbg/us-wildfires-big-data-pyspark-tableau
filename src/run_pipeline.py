"""End-to-end orchestrator running Phases 1, 2, and 3 exclusively in Apache PySpark."""

from __future__ import annotations

import os
import sys
import time

from clean_and_features import run_cleaning
from eda_and_tableau_export import run_eda_and_exports
from ingest_sqlite import main as run_ingest
from spark_session import create_spark_session
from train_models import run_all_models


def main() -> None:
    t0 = time.perf_counter()
    print("============================================================")
    print("ST7082CEM US Wildfires (1992-2015) PySpark Big Data Pipeline")
    print(f"User: {os.environ.get('USERNAME', 'unknown')} | Host: {os.environ.get('COMPUTERNAME', 'unknown')}")
    print(f"Python: {sys.version.split()[0]}")
    print("============================================================")

    run_ingest()

    spark = create_spark_session(app_name="WildfiresFullPipeline")
    try:
        run_cleaning(spark=spark)
        run_eda_and_exports(spark=spark)
        run_all_models(spark=spark)
    finally:
        spark.stop()

    print(f"Full pipeline finished cleanly in {time.perf_counter() - t0:.1f}s.")


if __name__ == "__main__":
    main()
