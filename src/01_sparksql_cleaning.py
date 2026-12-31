"""Silver : nettoyage, huit requêtes SQL, découpage chronologique, plan d'exécution."""
import contextlib
import io
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from common import config


def clean_ratings(raw: DataFrame) -> DataFrame:
    """Rejette les lignes invalides et garde la note la plus récente par (userId, movieId)."""
    valid = raw.dropna().filter(F.col("rating").between(0.5, 5.0))
    latest = Window.partitionBy("userId", "movieId").orderBy(F.desc("timestamp"), F.desc("rating"))
    return (valid.withColumn("rn", F.row_number().over(latest)).filter("rn = 1").drop("rn")
            .withColumn("rating_ts", F.timestamp_seconds("timestamp"))
            .withColumn("rating_year", F.year("rating_ts"))
            .withColumn("rating_month", F.month("rating_ts")))


def clean_movies(raw: DataFrame) -> DataFrame:
    """Extrait l'année placée entre parenthèses à la fin du titre (null si absente)."""
    year = F.regexp_extract("title", r"\((\d{4})\)\s*$", 1)
    return (raw.dropDuplicates(["movieId"])
            .withColumn("release_year", F.when(year != "", year.cast("int"))))


def explode_genres(movies: DataFrame) -> DataFrame:
    genres = F.when(F.col("genres") == "(no genres listed)", F.array(F.lit("Inconnu"))) \
        .otherwise(F.split("genres", r"\|"))
    return movies.select("movieId", F.explode(genres).alias("genre"))


def queries(min_genre: int) -> dict:
    """Les huit requêtes analytiques."""
    return {
        # a. Distribution globale des notes
        "distribution": """
            SELECT COUNT(*) AS n, AVG(rating) AS moyenne,
                   percentile_approx(rating, 0.5) AS mediane, STDDEV(rating) AS ecart_type
            FROM ratings""",
        # b. Longue traîne : part des films qui concentrent 80 % des notes
        "longue_traine": """
            WITH c AS (SELECT movieId, COUNT(*) AS n FROM ratings GROUP BY movieId),
            r AS (SELECT n,
                    SUM(n) OVER (ORDER BY n DESC, movieId ROWS UNBOUNDED PRECEDING) AS cumul,
                    SUM(n) OVER () AS total FROM c)
            SELECT SUM(CASE WHEN cumul - n < 0.8 * total THEN 1 ELSE 0 END) / COUNT(*) AS part_films
            FROM r""",
        # c. Biais utilisateurs : 20 plus indulgents et 20 plus sévères
        "biais_utilisateurs": f"""
            WITH u AS (SELECT userId, AVG(rating) AS moyenne, COUNT(*) AS n FROM ratings
                       GROUP BY userId HAVING COUNT(*) >= {config.MIN_RATINGS_USER_BIAS})
            (SELECT 'indulgent' AS profil, * FROM u ORDER BY moyenne DESC, userId LIMIT 20)
            UNION ALL
            (SELECT 'severe' AS profil, * FROM u ORDER BY moyenne ASC, userId LIMIT 20)""",
        # d. Top 5 par genre
        "top_genre": f"""
            WITH s AS (SELECT g.genre, r.movieId, AVG(r.rating) AS moyenne, COUNT(*) AS n
                       FROM ratings r JOIN movie_genres g USING (movieId)
                       GROUP BY g.genre, r.movieId HAVING COUNT(*) >= {min_genre})
            SELECT * FROM (SELECT *, row_number() OVER
                (PARTITION BY genre ORDER BY moyenne DESC, n DESC, movieId) AS rang FROM s)
            WHERE rang <= 5 ORDER BY genre, rang""",
        # e. Top 5 par décennie
        "top_decennie": f"""
            WITH s AS (SELECT FLOOR(m.release_year / 10) * 10 AS decennie, r.movieId, m.title,
                              AVG(r.rating) AS moyenne, COUNT(*) AS n
                       FROM ratings r JOIN movies m USING (movieId)
                       WHERE m.release_year IS NOT NULL
                       GROUP BY 1, 2, 3 HAVING COUNT(*) >= {min_genre})
            SELECT * FROM (SELECT *, row_number() OVER
                (PARTITION BY decennie ORDER BY moyenne DESC, n DESC, movieId) AS rang FROM s)
            WHERE rang <= 5 ORDER BY decennie, rang""",
        # f. Volume de notes par mois
        "volume_mensuel": """
            SELECT rating_year, rating_month, COUNT(*) AS n FROM ratings
            GROUP BY rating_year, rating_month ORDER BY rating_year, rating_month""",
        # g. Tags les plus fréquents
        "tags_frequents": """
            SELECT lower(trim(tag)) AS tag, COUNT(*) AS n, COUNT(DISTINCT movieId) AS films
            FROM tags WHERE tag IS NOT NULL GROUP BY 1 ORDER BY n DESC, tag LIMIT 30""",
        # h. Films bien notés mais peu vus
        "pepites_peu_vues": """
            SELECT m.movieId, m.title, AVG(r.rating) AS moyenne, COUNT(*) AS n
            FROM ratings r JOIN movies m USING (movieId)
            GROUP BY m.movieId, m.title HAVING COUNT(*) BETWEEN 3 AND 10 AND AVG(r.rating) >= 4.3
            ORDER BY moyenne DESC, n DESC, m.movieId LIMIT 30""",
    }


def split_by_time(ratings: DataFrame) -> dict:
    """Découpe par quantiles de timestamp : aucun chevauchement entre les trois jeux."""
    t1, t2 = ratings.approxQuantile("timestamp", list(config.SPLIT_QUANTILES), 0.001)
    ts = F.col("timestamp")
    return {"train": ratings.filter(ts < t1),
            "val": ratings.filter((ts >= t1) & (ts < t2)),
            "test": ratings.filter(ts >= t2)}


def run_queries(spark: SparkSession, dataset: str) -> dict:
    results = {}
    for name, sql in queries(config.MIN_RATINGS_GENRE[dataset]).items():
        # Résultats agrégés ou limités : collect() reste petit.
        results[name] = [row.asDict() for row in spark.sql(sql).collect()]
    return results


def main() -> None:
    args = config.parse_args()
    p = config.paths(args.dataset)
    spark = config.get_spark("cinereco-silver")

    raw = spark.read.parquet(f"{p['bronze']}/ratings")
    ratings = clean_ratings(raw).cache()
    movies = clean_movies(spark.read.parquet(f"{p['bronze']}/movies"))
    genres = explode_genres(movies)
    tags = spark.read.parquet(f"{p['bronze']}/tags").dropDuplicates()

    # Une partition mémoire par année pour éviter les petits fichiers.
    (ratings.repartition("rating_year").write.mode("overwrite")
     .partitionBy("rating_year").parquet(f"{p['silver']}/ratings"))
    movies.coalesce(1).write.mode("overwrite").parquet(f"{p['silver']}/movies")
    genres.coalesce(1).write.mode("overwrite").parquet(f"{p['silver']}/movie_genres")
    tags.coalesce(4).write.mode("overwrite").parquet(f"{p['silver']}/tags")

    splits = split_by_time(ratings)
    split_counts = {}
    for name, df in splits.items():
        df.coalesce(8).write.mode("overwrite").parquet(f"{p['silver']}/{name}")
        split_counts[name] = df.count()

    for name, df in {"ratings": ratings, "movies": movies,
                     "movie_genres": genres, "tags": tags}.items():
        df.createOrReplaceTempView(name)

    results = run_queries(spark, args.dataset)

    plan = io.StringIO()
    with contextlib.redirect_stdout(plan):
        ratings.join(movies, "movieId").explain("formatted")
    Path(p["metrics"]).mkdir(parents=True, exist_ok=True)
    Path(p["metrics"], f"explain_join_{args.dataset}.txt").write_text(plan.getvalue(), encoding="utf-8")

    summary = {"notes_brutes": raw.count(), "notes_nettoyees": ratings.count(),
               "films_sans_annee": movies.filter("release_year IS NULL").count(),
               "decoupage": split_counts, "requetes": results}
    config.save_metrics("exploration", args.dataset, summary)
    print({k: v for k, v in summary.items() if k != "requetes"})
    spark.stop()


if __name__ == "__main__":
    main()
