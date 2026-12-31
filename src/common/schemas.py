"""Schémas explicites des CSV MovieLens."""
from pyspark.sql.types import (FloatType, IntegerType, LongType, StringType,
                               StructField, StructType)


def _schema(*fields) -> StructType:
    return StructType([StructField(name, dtype, True) for name, dtype in fields])


RATINGS = _schema(("userId", IntegerType()), ("movieId", IntegerType()),
                  ("rating", FloatType()), ("timestamp", LongType()))
MOVIES = _schema(("movieId", IntegerType()), ("title", StringType()), ("genres", StringType()))
TAGS = _schema(("userId", IntegerType()), ("movieId", IntegerType()),
               ("tag", StringType()), ("timestamp", LongType()))
LINKS = _schema(("movieId", IntegerType()), ("imdbId", StringType()), ("tmdbId", IntegerType()))
GENOME_SCORES = _schema(("movieId", IntegerType()), ("tagId", IntegerType()), ("relevance", FloatType()))
GENOME_TAGS = _schema(("tagId", IntegerType()), ("tag", StringType()))
