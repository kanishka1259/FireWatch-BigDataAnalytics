"""Train and evaluate four PySpark classifiers for wildfire dispatch severity."""

import argparse
import json
import sys
import time
from pathlib import Path

if sys.platform.startswith("win"):
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")

from pyspark.ml.classification import (
    DecisionTreeClassifier,
    GBTClassifier,
    LogisticRegression,
    RandomForestClassifier,
)
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, floor, month, to_date, when
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DATA = PROJECT_ROOT / "fire_archive_SV-C2_817450.csv"
OUTPUT_DIR = PROJECT_ROOT / "outputs" / "data"
CHART_DIR = PROJECT_ROOT / "outputs" / "charts"
FEATURE_COLUMNS = [
    "latitude",
    "longitude",
    "brightness",
    "bright_t31",
    "brightness_diff",
    "scan",
    "track",
    "hour",
    "month",
    "is_day",
    "confidence_num",
]

CSV_SCHEMA = StructType(
    [
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("brightness", DoubleType(), True),
        StructField("scan", DoubleType(), True),
        StructField("track", DoubleType(), True),
        StructField("acq_date", StringType(), True),
        StructField("acq_time", StringType(), True),
        StructField("satellite", StringType(), True),
        StructField("instrument", StringType(), True),
        StructField("confidence", StringType(), True),
        StructField("version", StringType(), True),
        StructField("bright_t31", DoubleType(), True),
        StructField("frp", DoubleType(), True),
        StructField("daynight", StringType(), True),
        StructField("type", IntegerType(), True),
    ]
)


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=DEFAULT_DATA,
        help="NASA FIRMS CSV path (default: project dataset)",
    )
    parser.add_argument(
        "--max-rows",
        type=int,
        default=200_000,
        help="Maximum sampled rows used for training and testing",
    )
    parser.add_argument(
        "--sample-fraction",
        type=float,
        default=0.05,
        help="Fraction randomly sampled from the CSV before applying --max-rows",
    )
    return parser.parse_args()


def create_feature_data(spark, data_path):
    """Project and clean source columns, derive non-target features and label."""
    source = (
        spark.read.option("header", "true")
        .schema(CSV_SCHEMA)
        .csv(str(data_path))
        .withColumn("acq_time_num", col("acq_time").cast("int"))
    )

    usable = source.dropna(
        subset=[
            "latitude",
            "longitude",
            "brightness",
            "bright_t31",
            "scan",
            "track",
            "acq_date",
            "acq_time_num",
            "confidence",
            "daynight",
            "frp",
        ]
    )

    assembler = VectorAssembler(
        inputCols=FEATURE_COLUMNS,
        outputCol="features",
        handleInvalid="skip",
    )
    engineered = (
        usable.withColumn(
            "brightness_diff", col("brightness") - col("bright_t31")
        )
        .withColumn("hour", floor(col("acq_time_num") / 100).cast("double"))
        .withColumn("month", month(to_date(col("acq_date"))).cast("double"))
        .withColumn(
            "is_day",
            when(col("daynight") == "D", 1.0).otherwise(0.0),
        )
        .withColumn(
            "confidence_num",
            when(col("confidence") == "l", 0.0)
            .when(col("confidence") == "h", 2.0)
            .otherwise(1.0),
        )
        .withColumn(
            "label",
            when(col("frp") >= 20.0, 1.0).otherwise(0.0),
        )
    )

    # FRP defines the dispatch-alert target; exclude it from the feature vector.
    return assembler.transform(engineered).select("label", "features")


def build_models():
    """Return exactly four binary classifiers with deterministic seeds."""
    return [
        ("Logistic Regression", LogisticRegression(maxIter=40, regParam=0.01)),
        ("Decision Tree", DecisionTreeClassifier(maxDepth=10, seed=42)),
        (
            "Random Forest",
            RandomForestClassifier(
                numTrees=50,
                maxDepth=12,
                featureSubsetStrategy="sqrt",
                seed=42,
            ),
        ),
        ("Gradient-Boosted Trees", GBTClassifier(maxIter=30, maxDepth=5, seed=42)),
    ]


def generate_charts(results, confusion_matrix, best_model_name):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import numpy as np

    names = [result["model"] for result in results]
    metrics = ["accuracy", "precision_weighted", "recall_weighted", "f1"]
    labels = ["Accuracy", "Precision", "Recall", "F1"]
    x = np.arange(len(names))
    width = 0.19

    fig, ax = plt.subplots(figsize=(12, 6), dpi=180)
    for index, (metric, label) in enumerate(zip(metrics, labels)):
        values = [result[metric] for result in results]
        ax.bar(x + (index - 1.5) * width, values, width, label=label)
    ax.set_xticks(x, names, rotation=12, ha="right")
    ax.set_ylim(0, 1)
    ax.set_ylabel("Test-set score")
    ax.set_title("PySpark Wildfire Dispatch Classifier Comparison")
    ax.legend(loc="lower right")
    ax.grid(axis="y", alpha=0.25)
    fig.tight_layout()
    fig.savefig(CHART_DIR / "pyspark_model_comparison.png")
    plt.close(fig)

    matrix = np.zeros((2, 2), dtype=int)
    for actual, predicted, count in confusion_matrix:
        matrix[int(actual)][int(predicted)] = int(count)
    fig, ax = plt.subplots(figsize=(6, 5), dpi=180)
    image = ax.imshow(matrix, cmap="OrRd")
    ax.set_xticks([0, 1], ["Routine (<20 MW)", "Dispatch (>=20 MW)"])
    ax.set_yticks([0, 1], ["Routine (<20 MW)", "Dispatch (>=20 MW)"])
    ax.set_xlabel("Predicted class")
    ax.set_ylabel("Actual class")
    ax.set_title(f"{best_model_name}: Test Confusion Matrix")
    for row in range(2):
        for column in range(2):
            ax.text(column, row, f"{matrix[row, column]:,}", ha="center", va="center")
    fig.colorbar(image, ax=ax, label="Observations")
    fig.tight_layout()
    fig.savefig(CHART_DIR / "pyspark_best_model_confusion_matrix.png")
    plt.close(fig)


def train_and_evaluate(args):
    if not args.input.is_file():
        raise FileNotFoundError(f"Dataset not found: {args.input}")
    if args.max_rows < 2:
        raise ValueError("--max-rows must be at least 2")
    if not 0 < args.sample_fraction <= 1:
        raise ValueError("--sample-fraction must be in (0, 1]")

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    CHART_DIR.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder.appName("FireWatch_PySpark_Four_Models")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.executor.heartbeatInterval", "60s")
        .config("spark.network.timeout", "300s")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    sampled = None
    try:
        print(f"Reading and preparing features from {args.input}")
        prepared = create_feature_data(spark, args.input)
        sampled = (
            prepared.sample(False, args.sample_fraction, seed=42)
            .limit(args.max_rows)
            .cache()
        )
        sample_count = sampled.count()
        if sample_count < 2:
            raise ValueError(
                "Not enough valid sampled rows; increase --sample-fraction or "
                "check the input data."
            )

        class_counts = {
            int(row["label"]): int(row["count"])
            for row in sampled.groupBy("label").count().collect()
        }
        if len(class_counts) != 2:
            raise ValueError(
                "The sample must contain both FRP classes (<20 MW and >=20 MW); "
                f"observed counts: {class_counts}"
            )

        train_data, test_data = sampled.randomSplit([0.8, 0.2], seed=42)
        train_count = train_data.count()
        test_count = test_data.count()
        if not train_count or not test_count:
            raise ValueError(
                f"Train/test split is empty (train={train_count}, test={test_count})."
            )

        evaluators = {
            metric: MulticlassClassificationEvaluator(
                labelCol="label", predictionCol="prediction", metricName=metric
            )
            for metric in (
                "accuracy",
                "weightedPrecision",
                "weightedRecall",
                "f1",
            )
        }
        metric_names = {
            "accuracy": "accuracy",
            "weightedPrecision": "precision_weighted",
            "weightedRecall": "recall_weighted",
            "f1": "f1",
        }
        results = []
        predictions_by_model = {}

        for model_name, estimator in build_models():
            print(f"Training {model_name}...")
            start = time.time()
            model = estimator.fit(train_data)
            predictions = model.transform(test_data).cache()
            row = {"model": model_name}
            for metric, evaluator in evaluators.items():
                row[metric_names[metric]] = float(evaluator.evaluate(predictions))
            row["training_seconds"] = round(time.time() - start, 3)
            results.append(row)
            predictions_by_model[model_name] = predictions
            print(
                f"  accuracy={row['accuracy']:.4f}, "
                f"precision={row['precision_weighted']:.4f}, "
                f"recall={row['recall_weighted']:.4f}, f1={row['f1']:.4f}"
            )

        best_result = max(results, key=lambda result: result["f1"])
        best_predictions = predictions_by_model[best_result["model"]]
        confusion_rows = (
            best_predictions.groupBy("label", "prediction")
            .count()
            .orderBy("label", "prediction")
            .collect()
        )
        confusion_matrix = [
            (int(row["label"]), int(row["prediction"]), int(row["count"]))
            for row in confusion_rows
        ]

        report = {
            "dataset": str(args.input.resolve()),
            "task": "Binary wildfire dispatch alert classification",
            "target": "FRP >= 20 MW",
            "features": FEATURE_COLUMNS,
            "frp_is_excluded_from_features": True,
            "sample_rows": sample_count,
            "train_rows": train_count,
            "test_rows": test_count,
            "class_counts": class_counts,
            "models_trained": len(results),
            "selection_metric": "weighted F1",
            "best_model": best_result["model"],
            "models": results,
            "best_model_confusion_matrix": {
                "labels": ["Routine (<20 MW)", "Dispatch (>=20 MW)"],
                "cells": confusion_matrix,
            },
        }
        report_path = OUTPUT_DIR / "pyspark_model_performance.json"
        with report_path.open("w", encoding="utf-8") as report_file:
            json.dump(report, report_file, indent=2)

        generate_charts(results, confusion_matrix, best_result["model"])
        print(f"Trained models: {len(results)}")
        print(f"Best model by weighted F1: {best_result['model']}")
        print(f"Metrics: {report_path}")
        print(f"Charts: {CHART_DIR / 'pyspark_model_comparison.png'}")
        print(
            "Confusion matrix: "
            f"{CHART_DIR / 'pyspark_best_model_confusion_matrix.png'}"
        )
    finally:
        if sampled is not None:
            sampled.unpersist()
        spark.stop()


if __name__ == "__main__":
    train_and_evaluate(parse_args())
