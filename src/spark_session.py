"""SparkSession factory configured for local Windows execution with SQLite JDBC."""

from __future__ import annotations

import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_JDK_HOME = Path(r"C:\Users\Administrator\tools\jdk-17")


def _windows_short_path(path: Path) -> str:
    """Return Windows 8.3 short path when available to avoid spaces in SPARK/PYSPARK paths."""
    resolved = str(path.resolve())
    if os.name != "nt":
        return resolved
    try:
        import ctypes

        buf = ctypes.create_unicode_buffer(260)
        if ctypes.windll.kernel32.GetShortPathNameW(resolved, buf, 260) > 0:
            return buf.value
    except Exception:
        pass
    return resolved


def configure_environment() -> None:
    """Ensure JAVA_HOME and PYSPARK_PYTHON are set consistently for Windows/venv execution."""
    if not os.environ.get("JAVA_HOME") and DEFAULT_JDK_HOME.exists():
        os.environ["JAVA_HOME"] = str(DEFAULT_JDK_HOME)
    java_bin = Path(os.environ.get("JAVA_HOME", "")) / "bin"
    if java_bin.exists() and str(java_bin) not in os.environ.get("PATH", ""):
        os.environ["PATH"] = f"{java_bin};{os.environ.get('PATH', '')}"

    py_exec = _windows_short_path(Path(sys.executable))
    os.environ["PYSPARK_PYTHON"] = py_exec
    os.environ["PYSPARK_DRIVER_PYTHON"] = py_exec


def create_spark_session(
    app_name: str = "USWildfiresBigData",
    driver_memory: str = "4g",
    shuffle_partitions: int = 16,
) -> SparkSession:
    """Create and configure a local PySpark session with SQLite JDBC and BareLocalFileSystem."""
    configure_environment()
    jars_dir = PROJECT_ROOT / "jars"
    jar_paths = sorted(str(p.resolve()) for p in jars_dir.glob("*.jar"))
    classpath = os.pathsep.join(jar_paths)

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.execution.arrow.pyspark.enabled", "false")
        .config("spark.hadoop.fs.file.impl", "com.globalmentor.apache.hadoop.fs.BareLocalFileSystem")
        .config("spark.hadoop.fs.AbstractFileSystem.file.impl", "org.apache.hadoop.fs.local.LocalFs")
    )
    if classpath:
        builder = builder.config("spark.driver.extraClassPath", classpath).config(
            "spark.executor.extraClassPath", classpath
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
