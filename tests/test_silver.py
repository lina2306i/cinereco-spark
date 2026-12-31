"""Validation de la couche Silver. Jeu choisi par la variable DATASET (small par défaut)."""
import os
import re
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from common import config

P = config.paths(os.environ.get("DATASET", "small"))


@pytest.fixture(scope="session")
def spark():
    session = config.get_spark("cinereco-tests")
    yield session
    session.stop()


def _bounds(spark, name):
    row = spark.read.parquet(f"{P['silver']}/{name}").agg(
        F.min("timestamp").alias("lo"), F.max("timestamp").alias("hi")).first()
    assert row.lo is not None, f"{name} est vide"
    return row.lo, row.hi


def test_split_chronologique(spark):
    train, val, test = (_bounds(spark, n) for n in ("train", "val", "test"))
    assert train[1] < val[0]
    assert val[1] < test[0]


def test_pas_de_doublon(spark):
    ratings = spark.read.parquet(f"{P['silver']}/ratings")
    assert ratings.groupBy("userId", "movieId").count().filter("count > 1").count() == 0


def test_pas_d_infer_schema():
    for script in (config.ROOT / "src").rglob("*.py"):
        assert not re.search("inferSchema", Path(script).read_text(encoding="utf-8")), script
