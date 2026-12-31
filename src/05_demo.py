"""Démo (partie ML) : recommandations pour deux profils et un nouvel utilisateur."""
import json
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.ml.recommendation import ALSModel
from pyspark.sql import functions as F

from common import config, reco


def main():
    args = config.parse_args()
    p = config.paths(args.dataset)
    spark = config.get_spark("cinereco-demo")
    train = spark.read.parquet(f"{p['silver']}/train")
    movies = spark.read.parquet(f"{p['silver']}/movies")
    vectors = spark.read.parquet(f"{p['gold']}/movie_content_vectors")
    popularity = train.groupBy("movieId").agg(F.count("*").alias("n"))
    explicit = PipelineModel.load(config.model_path(args.dataset, "als_pipeline"))
    implicit = ALSModel.load(config.model_path(args.dataset, "als_implicit"))

    report = Path(p["metrics"], f"eval_{args.dataset}.json")
    method = json.loads(report.read_text(encoding="utf-8")).get("methode_top10", "als_implicite")
    models = {"als_explicite": explicit, "als_implicite": implicit}
    print("Méthode de classement retenue sur la validation :", method)

    def recommander_films(user_id, top_n=5, model=models[method]):
        pairs = (popularity.filter(F.col("n") >= config.MIN_CANDIDATE_RATINGS[args.dataset])
                 .withColumn("userId", F.lit(user_id))
                 .join(train.filter(F.col("userId") == user_id), "movieId", "left_anti"))
        scored = model.transform(pairs).withColumn("score", F.col("prediction"))
        return (reco.top_k(scored, top_n).join(movies, "movieId").orderBy("rang")
                .select("rang", "title", "genres", "score"))

    counts = train.groupBy("userId").count()
    heavy = counts.orderBy(F.desc("count"), "userId").first()
    light = counts.orderBy("count", "userId").first()
    for label, user in (("Cinéphile", heavy), ("Peu de notes", light)):
        print(f"{label} : utilisateur {user.userId}, {user['count']} notes")
        recommander_films(user.userId).show(truncate=False)
    print("Nouvel utilisateur qui aime Comedy :")
    tags = spark.read.parquet(f"{p['silver']}/tags")
    reco.recommander_cold_start(movies, vectors, popularity, genres=["Comedy"],
                                tag_table=tags).show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
