"""Phase 3B: PySpark MLlib training and evaluation (Classification, Regression, Clustering)."""

from __future__ import annotations

import time
from typing import Any

from pyspark.ml import Pipeline
from pyspark.ml.classification import (
    DecisionTreeClassifier,
    GBTClassifier,
    LogisticRegression,
    RandomForestClassifier,
)
from pyspark.ml.clustering import BisectingKMeans, KMeans
from pyspark.ml.evaluation import (
    BinaryClassificationEvaluator,
    ClusteringEvaluator,
    MulticlassClassificationEvaluator,
    RegressionEvaluator,
)
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.regression import (
    DecisionTreeRegressor,
    GBTRegressor,
    LinearRegression,
    RandomForestRegressor,
)
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.storagelevel import StorageLevel

from eda_and_tableau_export import TABLEAU_DIR, write_single_csv
from spark_session import PROJECT_ROOT, create_spark_session

CLEAN_PARQUET_DIR = PROJECT_ROOT / "data" / "parquet" / "fires_clean"
MODEL_OUTPUT_DIR = PROJECT_ROOT / "output" / "models"


def build_feature_stages(
    categorical_cols: list[str],
    numeric_cols: list[str],
    scale_features: bool = False,
) -> tuple[list[Any], str]:
    """Build reusable StringIndexer + OneHotEncoder + VectorAssembler pipeline stages."""
    stages: list[Any] = []
    ohe_cols: list[str] = []

    for col in categorical_cols:
        idx_col = f"{col}_idx"
        vec_col = f"{col}_ohe"
        stages.append(StringIndexer(inputCol=col, outputCol=idx_col, handleInvalid="keep"))
        stages.append(OneHotEncoder(inputCol=idx_col, outputCol=vec_col, dropLast=True))
        ohe_cols.append(vec_col)

    raw_vec_col = "features_raw" if scale_features else "features"
    stages.append(
        VectorAssembler(inputCols=[*numeric_cols, *ohe_cols], outputCol=raw_vec_col, handleInvalid="skip")
    )
    if scale_features:
        stages.append(StandardScaler(inputCol=raw_vec_col, outputCol="features", withMean=False, withStd=True))
    return stages, "features"


def _prepare_supervised_vectors(
    train_df: DataFrame,
    test_df: DataFrame,
    cat_cols: list[str],
    num_cols: list[str],
    label_expr: F.Column,
) -> tuple[DataFrame, DataFrame]:
    """Assemble and cache scaled feature vectors alongside a numeric label column."""
    feat_stages, _ = build_feature_stages(cat_cols, num_cols, scale_features=True)
    prep_model = Pipeline(stages=feat_stages).fit(train_df)
    train_vec = prep_model.transform(train_df).select("features", label_expr.alias("label")).cache()
    test_vec = prep_model.transform(test_df).select("features", label_expr.alias("label")).cache()
    return train_vec, test_vec


def run_cause_classification(train_df: DataFrame, test_df: DataFrame) -> list[dict[str, Any]]:
    """Task 1A: Multi-class classification of STAT_CAUSE_DESCR (excluding leakage IDs/containment)."""
    label_indexer = StringIndexer(inputCol="STAT_CAUSE_DESCR", outputCol="label_idx", handleInvalid="skip").fit(train_df)
    train_ready = label_indexer.transform(train_df)
    test_ready = label_indexer.transform(test_df)

    cat_cols = ["STATE", "OWNER_DESCR", "NWCG_REPORTING_AGENCY", "SEASON", "FIRE_SIZE_CLASS"]
    num_cols = ["LATITUDE", "LONGITUDE", "FIRE_YEAR", "SIN_DOY", "COS_DOY", "IS_WEEKEND", "LOG_FIRE_SIZE"]
    train_vec, test_vec = _prepare_supervised_vectors(
        train_ready, test_ready, cat_cols, num_cols, F.col("label_idx")
    )

    models = [
        ("LogisticRegression", LogisticRegression(maxIter=40, regParam=0.05)),
        ("DecisionTreeClassifier", DecisionTreeClassifier(maxDepth=8, seed=42)),
        ("RandomForestClassifier", RandomForestClassifier(numTrees=30, maxDepth=8, seed=42)),
    ]

    eval_acc = MulticlassClassificationEvaluator(metricName="accuracy")
    eval_f1 = MulticlassClassificationEvaluator(metricName="f1")
    eval_prec = MulticlassClassificationEvaluator(metricName="weightedPrecision")
    eval_rec = MulticlassClassificationEvaluator(metricName="weightedRecall")

    results = []
    for name, est in models:
        t0 = time.perf_counter()
        print(f"  [Task 1A - Cause] Fitting {name}...", flush=True)
        preds = est.fit(train_vec).transform(test_vec)
        res = {
            "task": "Classification_Cause",
            "target": "STAT_CAUSE_DESCR",
            "model": name,
            "primary_metric_name": "weighted_f1",
            "primary_metric": round(float(eval_f1.evaluate(preds)), 4),
            "secondary_metric_name": "accuracy",
            "secondary_metric": round(float(eval_acc.evaluate(preds)), 4),
            "extra_metric_1": f"weightedPrecision={eval_prec.evaluate(preds):.4f}",
            "extra_metric_2": f"weightedRecall={eval_rec.evaluate(preds):.4f}",
            "train_seconds": round(time.perf_counter() - t0, 2),
        }
        print(f"    -> {name}: F1={res['primary_metric']} Acc={res['secondary_metric']} ({res['train_seconds']}s)", flush=True)
        results.append(res)

    train_vec.unpersist()
    test_vec.unpersist()
    return results


def run_large_fire_classification(train_df: DataFrame, test_df: DataFrame) -> list[dict[str, Any]]:
    """Task 1B: Binary classification of large fires (>= 300 acres) without post-fire size/containment leakage."""
    cat_cols = ["STATE", "OWNER_DESCR", "NWCG_REPORTING_AGENCY", "STAT_CAUSE_DESCR", "SEASON"]
    num_cols = ["LATITUDE", "LONGITUDE", "FIRE_YEAR", "SIN_DOY", "COS_DOY", "IS_WEEKEND"]
    train_vec, test_vec = _prepare_supervised_vectors(
        train_df, test_df, cat_cols, num_cols, F.col("IS_LARGE_FIRE").cast("double")
    )

    models = [
        ("LogisticRegression", LogisticRegression(maxIter=40, regParam=0.05)),
        ("RandomForestClassifier", RandomForestClassifier(numTrees=30, maxDepth=8, seed=42)),
        ("GBTClassifier", GBTClassifier(maxIter=20, maxDepth=5, seed=42)),
    ]

    eval_roc = BinaryClassificationEvaluator(metricName="areaUnderROC")
    eval_pr = BinaryClassificationEvaluator(metricName="areaUnderPR")
    eval_f1 = MulticlassClassificationEvaluator(metricName="f1")
    eval_acc = MulticlassClassificationEvaluator(metricName="accuracy")

    results = []
    for name, est in models:
        t0 = time.perf_counter()
        print(f"  [Task 1B - LargeFire] Fitting {name}...", flush=True)
        preds = est.fit(train_vec).transform(test_vec)
        res = {
            "task": "Classification_LargeFire",
            "target": "IS_LARGE_FIRE",
            "model": name,
            "primary_metric_name": "roc_auc",
            "primary_metric": round(float(eval_roc.evaluate(preds)), 4),
            "secondary_metric_name": "weighted_f1",
            "secondary_metric": round(float(eval_f1.evaluate(preds)), 4),
            "extra_metric_1": f"accuracy={eval_acc.evaluate(preds):.4f}",
            "extra_metric_2": f"pr_auc={eval_pr.evaluate(preds):.4f}",
            "train_seconds": round(time.perf_counter() - t0, 2),
        }
        print(f"    -> {name}: ROC-AUC={res['primary_metric']} F1={res['secondary_metric']} ({res['train_seconds']}s)", flush=True)
        results.append(res)

    train_vec.unpersist()
    test_vec.unpersist()
    return results


def run_burned_area_regression(train_df: DataFrame, test_df: DataFrame) -> list[dict[str, Any]]:
    """Task 2: Regression predicting LOG_FIRE_SIZE = log1p(FIRE_SIZE) from pre-containment features."""
    cat_cols = ["STATE", "OWNER_DESCR", "NWCG_REPORTING_AGENCY", "STAT_CAUSE_DESCR", "SEASON"]
    num_cols = ["LATITUDE", "LONGITUDE", "FIRE_YEAR", "SIN_DOY", "COS_DOY", "IS_WEEKEND"]
    train_vec, test_vec = _prepare_supervised_vectors(
        train_df, test_df, cat_cols, num_cols, F.col("LOG_FIRE_SIZE")
    )

    models = [
        ("LinearRegression", LinearRegression(maxIter=50, regParam=0.1, elasticNetParam=0.0)),
        ("DecisionTreeRegressor", DecisionTreeRegressor(maxDepth=8, seed=42)),
        ("RandomForestRegressor", RandomForestRegressor(numTrees=30, maxDepth=8, seed=42)),
        ("GBTRegressor", GBTRegressor(maxIter=20, maxDepth=5, seed=42)),
    ]

    eval_rmse = RegressionEvaluator(metricName="rmse")
    eval_mae = RegressionEvaluator(metricName="mae")
    eval_r2 = RegressionEvaluator(metricName="r2")

    results = []
    for name, est in models:
        t0 = time.perf_counter()
        print(f"  [Task 2 - Regression] Fitting {name}...", flush=True)
        preds = est.fit(train_vec).transform(test_vec)
        res = {
            "task": "Regression_BurnedArea",
            "target": "LOG_FIRE_SIZE",
            "model": name,
            "primary_metric_name": "rmse",
            "primary_metric": round(float(eval_rmse.evaluate(preds)), 4),
            "secondary_metric_name": "r2",
            "secondary_metric": round(float(eval_r2.evaluate(preds)), 4),
            "extra_metric_1": f"mae={eval_mae.evaluate(preds):.4f}",
            "extra_metric_2": "scale=log1p(acres)",
            "train_seconds": round(time.perf_counter() - t0, 2),
        }
        print(f"    -> {name}: RMSE={res['primary_metric']} R2={res['secondary_metric']} ({res['train_seconds']}s)", flush=True)
        results.append(res)

    train_vec.unpersist()
    test_vec.unpersist()
    return results


def run_regime_clustering(spark: SparkSession, df: DataFrame, sample_limit: int = 100_000) -> tuple[list[dict[str, Any]], DataFrame]:
    """Task 3: Unsupervised K-Means & Bisecting K-Means clustering across spatiotemporal & severity features."""
    cluster_nums = ["LATITUDE", "LONGITUDE", "SIN_DOY", "COS_DOY", "LOG_FIRE_SIZE", "FIRE_YEAR"]
    assembler = VectorAssembler(inputCols=cluster_nums, outputCol="raw_cluster_features", handleInvalid="skip")
    scaler = StandardScaler(inputCol="raw_cluster_features", outputCol="features", withMean=True, withStd=True)

    df_assembled = assembler.transform(df)
    scaler_model = scaler.fit(df_assembled)
    df_scaled = scaler_model.transform(df_assembled).cache()

    # Cache evaluation sample once before the k-sweep to avoid recomputing across iterations.
    sampled = df_scaled.sample(withReplacement=False, fraction=0.05, seed=42).cache()
    if sampled.count() >= 20:
        eval_sample = sampled
    else:
        sampled.unpersist()
        eval_sample = df_scaled
    eval_sample_rows = eval_sample.count()
    sil_eval = ClusteringEvaluator(metricName="silhouette", distanceMeasure="squaredEuclidean")

    results: list[dict[str, Any]] = []
    best_model = None
    best_k = 5
    best_sil = -1.0

    for k in (3, 4, 5, 6):
        for algo_name, cls in (("KMeans", KMeans), ("BisectingKMeans", BisectingKMeans)):
            t0 = time.perf_counter()
            print(f"  [Task 3 - Clustering] Fitting {algo_name}(k={k})...", flush=True)
            model = cls(k=k, seed=42, maxIter=30).fit(df_scaled)
            wsse = float(model.summary.trainingCost)
            preds_eval = model.transform(eval_sample)
            n_clusters_found = preds_eval.select("prediction").distinct().count()
            sil = round(float(sil_eval.evaluate(preds_eval)), 4) if n_clusters_found > 1 else None
            res = {
                "task": f"Clustering_k{k}",
                "target": "Wildfire_Regimes",
                "model": f"{algo_name}(k={k})",
                "primary_metric_name": "silhouette",
                "primary_metric": sil,
                "secondary_metric_name": "wsse",
                "secondary_metric": round(wsse, 2),
                "extra_metric_1": f"k={k},active_clusters={n_clusters_found}",
                "extra_metric_2": f"eval_sample_rows={eval_sample_rows}",
                "train_seconds": round(time.perf_counter() - t0, 2),
            }
            print(f"    -> {algo_name}(k={k}): Silhouette={sil} WSSE={res['secondary_metric']} ({res['train_seconds']}s)", flush=True)
            results.append(res)
            if algo_name == "KMeans" and sil is not None and sil > best_sil:
                best_sil = sil
                best_k = k
                best_model = model

    if best_model is None:
        best_k = 5
        best_model = KMeans(k=best_k, seed=42, maxIter=30).fit(df_scaled)

    print(f"Selected best KMeans cluster count k={best_k} (Silhouette={best_sil:.4f})")
    df_clustered = best_model.transform(df_scaled).withColumnRenamed("prediction", "cluster_id")

    cluster_profiles = (
        df_clustered.groupBy("cluster_id")
        .agg(
            F.count("*").alias("fire_count"),
            F.round(F.avg("LATITUDE"), 3).alias("mean_lat"),
            F.round(F.avg("LONGITUDE"), 3).alias("mean_lon"),
            F.round(F.avg("FIRE_SIZE"), 2).alias("mean_acres"),
            F.round(F.sum("FIRE_SIZE"), 2).alias("total_acres"),
            F.round(F.avg("DISCOVERY_DOY"), 1).alias("mean_doy"),
            F.sum("IS_LARGE_FIRE").alias("large_fire_count"),
        )
        .orderBy("cluster_id")
    )
    write_single_csv(cluster_profiles, TABLEAU_DIR / "tableau_cluster_profiles.csv")

    total_rows = df_clustered.count()
    sample_frac = min(1.0, sample_limit / max(total_rows, 1))
    geo_sample = (
        df_clustered.sample(withReplacement=False, fraction=sample_frac, seed=42)
        .select(
            "FOD_ID", "FIRE_YEAR", "STATE", "COUNTY", "STAT_CAUSE_DESCR",
            "FIRE_SIZE", "FIRE_SIZE_CLASS", "IS_LARGE_FIRE", "OWNER_DESCR",
            "SEASON", "LATITUDE", "LONGITUDE", "CONTAINMENT_DAYS", "cluster_id",
        )
        .limit(sample_limit)
    )
    write_single_csv(geo_sample, TABLEAU_DIR / "tableau_geo_sample_clusters.csv")

    if eval_sample is not df_scaled:
        eval_sample.unpersist()
    df_scaled.unpersist()
    return results, cluster_profiles


def run_all_models(spark: SparkSession | None = None) -> None:
    """Run all Phase 3B PySpark MLlib experiments and export model benchmarks for Tableau."""
    t0 = time.perf_counter()
    owns_spark = spark is None
    if spark is None:
        spark = create_spark_session(app_name="WildfiresPhase3MLlib", driver_memory="3g")

    if not CLEAN_PARQUET_DIR.exists():
        raise FileNotFoundError(f"Cleaned Parquet not found at {CLEAN_PARQUET_DIR}. Run clean_and_features.py first.")

    model_cols = [
        "FOD_ID", "FIRE_YEAR", "STATE", "COUNTY", "OWNER_DESCR",
        "NWCG_REPORTING_AGENCY", "STAT_CAUSE_DESCR", "SEASON",
        "FIRE_SIZE", "FIRE_SIZE_CLASS", "LOG_FIRE_SIZE", "IS_LARGE_FIRE",
        "LATITUDE", "LONGITUDE", "DISCOVERY_DOY", "SIN_DOY", "COS_DOY",
        "IS_WEEKEND", "CONTAINMENT_DAYS",
    ]
    df = spark.read.parquet(CLEAN_PARQUET_DIR.as_posix()).select(*model_cols)
    # Deterministic hash split on FOD_ID avoids caching the entire multi-column table in RAM twice.
    split_bucket = F.pmod(F.abs(F.hash(F.col("FOD_ID"))), F.lit(10))
    train_df = df.filter(split_bucket < 8)
    test_df = df.filter(split_bucket >= 8)
    print(f"Deterministic 80/20 split -> Train: {train_df.count():,} | Test: {test_df.count():,}", flush=True)

    all_metrics: list[dict[str, Any]] = []
    all_metrics.extend(run_cause_classification(train_df, test_df))
    all_metrics.extend(run_large_fire_classification(train_df, test_df))
    all_metrics.extend(run_burned_area_regression(train_df, test_df))

    cluster_metrics, cluster_profiles = run_regime_clustering(spark, df)
    all_metrics.extend(cluster_metrics)

    metrics_schema = T.StructType([
        T.StructField("task", T.StringType(), False),
        T.StructField("target", T.StringType(), False),
        T.StructField("model", T.StringType(), False),
        T.StructField("primary_metric_name", T.StringType(), False),
        T.StructField("primary_metric", T.DoubleType(), True),
        T.StructField("secondary_metric_name", T.StringType(), False),
        T.StructField("secondary_metric", T.DoubleType(), True),
        T.StructField("extra_metric_1", T.StringType(), True),
        T.StructField("extra_metric_2", T.StringType(), True),
        T.StructField("train_seconds", T.DoubleType(), False),
    ])
    metrics_df = spark.createDataFrame(all_metrics, schema=metrics_schema)
    write_single_csv(metrics_df, TABLEAU_DIR / "tableau_model_metrics.csv")

    print("=== MLlib Experiment Benchmarks ===")
    metrics_df.show(50, truncate=False)
    print("=== Best KMeans Cluster Profiles ===")
    cluster_profiles.show(20, truncate=False)
    print(f"Phase 3B MLlib completed in {time.perf_counter() - t0:.1f}s.")

    if owns_spark:
        spark.stop()


if __name__ == "__main__":
    run_all_models()
