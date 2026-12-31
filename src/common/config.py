"""Configuration centrale : chemins, graine, paramètres."""
import argparse
import json
import os
from pathlib import Path

from pyspark.sql import SparkSession

SEED = 42
ROOT = Path(os.environ.get("CINERECO_ROOT", Path(__file__).resolve().parents[2]))
DATASETS = {"small": "ml-latest-small", "25m": "ml-25m"}

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:19092")
RATINGS_TOPIC = "ratings_stream"

SPLIT_QUANTILES = (0.8, 0.9)   # train < q80 <= val < q90 <= test
MIN_RATINGS_GENRE = {"small": 20, "25m": 100}
MIN_RATINGS_USER_BIAS = 50


def paths(dataset: str) -> dict:
    """Chemins des couches pour un jeu de données."""
    data = ROOT / "data"
    return {
        "raw": str(data / "raw" / DATASETS[dataset]),
        "bronze": str(data / "bronze" / dataset),
        "silver": str(data / "silver" / dataset),
        "gold": str(data / "gold" / dataset),
        "metrics": str(ROOT / "docs" / "metrics"),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", choices=sorted(DATASETS), default="small")
    return parser.parse_args()


def get_spark(app_name: str) -> SparkSession:
    """Session Spark : cluster si SPARK_MASTER_URL est défini, sinon local."""
    spark = (SparkSession.builder.appName(app_name)
             .master(os.environ.get("SPARK_MASTER_URL", "local[*]"))
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def save_metrics(name: str, dataset: str, content: dict) -> None:
    folder = Path(paths(dataset)["metrics"])
    folder.mkdir(parents=True, exist_ok=True)
    target = folder / f"{name}_{dataset}.json"
    target.write_text(json.dumps(content, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
