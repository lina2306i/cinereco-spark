"""Fonctions de recommandation partagées (contenu, classement top-N)."""
from pyspark.ml.functions import vector_to_array
from pyspark.ml.stat import Summarizer
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from common import config


def dot(a: str, b: str):
    """Produit scalaire de deux colonnes array (cosinus si normalisées)."""
    return F.aggregate(F.zip_with(a, b, lambda x, y: x * y), F.lit(0.0), lambda s, v: s + v)


def user_profiles(ratings: DataFrame, vectors: DataFrame) -> DataFrame:
    """Profil = moyenne normalisée des vecteurs des films aimés."""
    liked = ratings.filter(F.col("rating") >= config.RELEVANT_RATING).join(vectors, "movieId")
    mean = liked.groupBy("userId").agg(Summarizer.mean(F.col("vec")).alias("m"))
    arr = mean.withColumn("a", vector_to_array("m"))
    norm = F.sqrt(dot("a", "a"))
    return arr.select("userId", F.transform("a", lambda x: x / F.when(norm > 0, norm).otherwise(1.0)).alias("profile"))


def top_k(scored: DataFrame, k: int = config.TOP_K) -> DataFrame:
    """Garde les k meilleurs films par utilisateur (colonne score)."""
    w = Window.partitionBy("userId").orderBy(F.desc("score"), "movieId")
    return scored.withColumn("rang", F.row_number().over(w)).filter(F.col("rang") <= k)


def recommander_cold_start(movies, vectors, popularity, genres=(), tags=(), tag_table=None, top_n=5):
    """Nouvel utilisateur : films proches des films populaires qui portent ses genres ou tags."""
    seed = movies.filter(F.col("genres").rlike("|".join(genres))) if genres else movies.limit(0)
    seed = seed.select("movieId")
    if tags and tag_table is not None:
        wanted = [t.lower() for t in tags]
        seed = seed.unionByName(tag_table.filter(F.lower("tag").isin(wanted)).select("movieId"))
    seed = (seed.distinct().join(popularity, "movieId")
            .orderBy(F.desc("n"), "movieId").limit(30))
    fake = seed.select(F.lit(-1).alias("userId"), "movieId", F.lit(5.0).alias("rating"))
    profile = user_profiles(fake, vectors)
    scored = (vectors.join(popularity.filter("n >= 5"), "movieId").crossJoin(profile)
              .withColumn("score", dot("arr", "profile")))
    return (scored.join(movies, "movieId").orderBy(F.desc("score"), F.desc("n"), "movieId")
            .select("movieId", "title", "genres", "score").limit(top_n))
