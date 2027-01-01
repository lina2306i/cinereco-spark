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


def get_spark(app_name: str, master: str | None = None) -> SparkSession:
    """Session Spark : cluster si SPARK_MASTER_URL est défini, sinon local."""
    spark = (SparkSession.builder.appName(app_name)
             .master(master or os.environ.get("SPARK_MASTER_URL", "local[*]"))
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def save_metrics(name: str, dataset: str, content: dict) -> None:
    folder = Path(paths(dataset)["metrics"])
    folder.mkdir(parents=True, exist_ok=True)
    target = folder / f"{name}_{dataset}.json"
    target.write_text(json.dumps(content, indent=2, ensure_ascii=False, default=str), encoding="utf-8")


# --- Étape 2 : SparkML ---
ALS_GRID = {"rank": [10, 50, 100], "regParam": [0.01, 0.1, 0.5], "maxIter": [10, 15]}
CONTENT_DIM = 50
KMEANS_K = [5, 10, 20]
EVAL_USERS = 2000          # utilisateurs évalués en top-10
TOP_K = 10
RELEVANT_RATING = 4.0
COLD_ITEM_RATINGS = 10
MIN_CANDIDATE_RATINGS = {"small": 5, "25m": 50}


def model_path(dataset: str, name: str) -> str:
    return str(ROOT / "models" / dataset / name)


# --- Étape 3 : Streaming ---
WATERMARK = "10 minutes"
WINDOW = "1 hour"
SLIDE = "10 minutes"
MIN_VOTES = {"small": 2, "25m": 20}


def stream_paths(dataset: str) -> dict:
    out = ROOT / "data" / "gold" / dataset / "stream"
    return {
        "input": str(ROOT / "data" / "stream_input" / dataset),
        "trending": str(out / "trending"),
        "recs": str(out / "recs"),
        "seen": str(out / "seen"),
        "checkpoints": str(ROOT / "checkpoints" / dataset / "stream"),
        "position": str(ROOT / "checkpoints" / dataset / "producer_position"),
    }


# --- Étape 4 : Graphe ---
GRAPH = {
    "small": {"min_user": 20, "min_movie": 20, "min_co": 10, "neighbors": 10},
    "25m": {"min_user": 50, "min_movie": 100, "min_co": 200, "neighbors": 10},
}
