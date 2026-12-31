"""Structured Streaming : tendances par fenêtre et recommandations des utilisateurs actifs.

Chaque micro-lot écrit dans <sortie>/batch_id=N en mode overwrite : un lot rejoué
après une panne remplace le même dossier, sans créer de doublon.
"""
import argparse
import json
import shutil
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.ml.recommendation import ALSModel
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from common import config, reco, schemas


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), default="small")
    parser.add_argument("--source", choices=["kafka", "files"], default="kafka")
    parser.add_argument("--window", default=config.WINDOW)
    parser.add_argument("--slide", default=config.SLIDE)
    parser.add_argument("--min-votes", type=int)
    parser.add_argument("--per-trigger", type=int, default=100, help="messages max par micro-lot")
    parser.add_argument("--available-now", action="store_true", help="traite l'existant puis s'arrête")
    parser.add_argument("--reset", action="store_true", help="efface sorties et checkpoints")
    parser.add_argument("--show", action="store_true", help="affiche les derniers résultats")
    return parser.parse_args()


def ensure_topic() -> None:
    """Une seule partition : l'ordre chronologique des messages est conservé."""
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError
    admin = KafkaAdminClient(bootstrap_servers=config.KAFKA_BOOTSTRAP)
    try:
        admin.create_topics([NewTopic(config.RATINGS_TOPIC, num_partitions=1, replication_factor=1)])
    except TopicAlreadyExistsError:
        pass
    finally:
        admin.close()


def read_stream(spark, args, sp) -> DataFrame:
    if args.source == "kafka":
        ensure_topic()
        raw = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
               .option("subscribe", config.RATINGS_TOPIC)
               .option("startingOffsets", "earliest")
               .option("maxOffsetsPerTrigger", args.per_trigger).load())
        rows = raw.select(F.from_json(F.col("value").cast("string"), schemas.RATINGS).alias("r")).select("r.*")
    else:
        Path(sp["input"]).mkdir(parents=True, exist_ok=True)
        rows = (spark.readStream.schema(schemas.RATINGS)
                .option("maxFilesPerTrigger", max(1, args.per_trigger // 100)).json(sp["input"]))
    return rows.dropna().withColumn("event_time", F.timestamp_seconds("timestamp"))


def latest_trending(spark, sp, movies, min_votes, top_n=10):
    """Dernière valeur de chaque (fenêtre, film), puis top de la fenêtre la plus récente éligible."""
    if not Path(sp["trending"]).exists():
        return None
    newest = Window.partitionBy("start", "movieId").orderBy(F.desc("batch_id"))
    rows = (spark.read.parquet(sp["trending"])
            .withColumn("rn", F.row_number().over(newest)).filter("rn = 1")
            .filter(F.col("votes") >= min_votes))
    last = rows.agg(F.max("start")).first()[0]
    if last is None:
        return None
    return (rows.filter(F.col("start") == F.lit(last)).join(movies, "movieId")
            .orderBy(F.desc("votes"), F.desc("moyenne"), "movieId")
            .select("start", "end", "title", "votes", F.round("moyenne", 2).alias("moyenne"))
            .limit(top_n))


def show(spark, sp, movies, min_votes) -> None:
    trending = latest_trending(spark, sp, movies, min_votes)
    if trending is None:
        print(f"Aucune fenêtre avec au moins {min_votes} votes.")
    else:
        trending.show(truncate=False)
    if Path(sp["recs"]).exists():
        recs = spark.read.parquet(sp["recs"])
        last = recs.agg(F.max("batch_id")).first()[0]
        (recs.filter(F.col("batch_id") == last).join(movies, "movieId")
         .orderBy("userId", "rang").select("userId", "rang", "title", "score").show(15, truncate=False))


def load_factors(args):
    """Facteurs du modèle retenu à l'étape 2 pour le classement top-N."""
    report = Path(config.paths(args.dataset)["metrics"], f"eval_{args.dataset}.json")
    method = json.loads(report.read_text(encoding="utf-8")).get("methode_top10", "als_implicite")
    if method == "als_explicite":
        model = PipelineModel.load(config.model_path(args.dataset, "als_pipeline")).stages[0]
    else:
        model = ALSModel.load(config.model_path(args.dataset, "als_implicit"))
    users = model.userFactors.select(F.col("id").alias("userId"), F.col("features").alias("u"))
    items = model.itemFactors.select(F.col("id").alias("movieId"), F.col("features").alias("i"))
    print("Modèle utilisé pour les recommandations :", method)
    return users, items


def main() -> None:
    args = parse_args()
    p, sp = config.paths(args.dataset), config.stream_paths(args.dataset)
    min_votes = args.min_votes or config.MIN_VOTES[args.dataset]
    if args.reset:
        for key in ("trending", "recs", "seen", "checkpoints", "input"):
            shutil.rmtree(sp[key], ignore_errors=True)
        Path(sp["position"]).unlink(missing_ok=True)

    spark = config.get_spark("cinereco-streaming", master="local[2]" if args.show else None)
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    movies = spark.read.parquet(f"{p['silver']}/movies").select("movieId", "title").cache()
    if args.show:
        show(spark, sp, movies, min_votes)
        spark.stop()
        return

    history = (spark.read.parquet(f"{p['silver']}/train")
               .unionByName(spark.read.parquet(f"{p['silver']}/val"))
               .select("userId", "movieId"))
    candidates = (history.groupBy("movieId").count()
                  .filter(F.col("count") >= config.MIN_CANDIDATE_RATINGS[args.dataset]))
    users, items = load_factors(args)
    items = items.join(candidates.select("movieId"), "movieId", "left_semi").cache()
    users = users.cache()
    history = history.cache()
    stream = read_stream(spark, args, sp)

    # Requête A : fenêtre glissante avec watermark.
    trending = (stream.withWatermark("event_time", config.WATERMARK)
                .groupBy(F.window("event_time", args.window, args.slide), "movieId")
                .agg(F.count("*").alias("votes"), F.avg("rating").alias("moyenne"))
                .select(F.col("window.start").alias("start"), F.col("window.end").alias("end"),
                        "movieId", "votes", "moyenne"))

    def write_trending(batch: DataFrame, batch_id: int) -> None:
        batch.write.mode("overwrite").parquet(f"{sp['trending']}/batch_id={batch_id}")
        print(f"[tendances] lot {batch_id} écrit", flush=True)

    # Requête B : jointure flux-statique avec les facteurs ALS.
    def write_recs(batch: DataFrame, batch_id: int) -> None:
        session = batch.sparkSession
        target = f"{sp['seen']}/batch_id={batch_id}"
        batch.select("userId", "movieId", "rating", "timestamp").write.mode("overwrite").parquet(target)
        received = session.read.parquet(sp["seen"])
        active = session.read.parquet(target).select("userId").distinct()
        known = active.join(users, "userId")
        seen = history.unionByName(received.select("userId", "movieId"))
        pairs = (known.crossJoin(items)
                 .join(seen, ["userId", "movieId"], "left_anti")
                 .withColumn("score", reco.dot("u", "i")))
        reco.top_k(pairs.select("userId", "movieId", "score")) \
            .write.mode("overwrite").parquet(f"{sp['recs']}/batch_id={batch_id}")
        print(f"[recos] lot {batch_id} : {received.count()} notes reçues au total", flush=True)

    def start(frame, name, sink, mode):
        writer = (frame.writeStream.queryName(name).outputMode(mode).foreachBatch(sink)
                  .option("checkpointLocation", f"{sp['checkpoints']}/{name}"))
        trigger = {"availableNow": True} if args.available_now else {"processingTime": "5 seconds"}
        return writer.trigger(**trigger).start()

    queries = [start(trending, "trending", write_trending, "update"),
               start(stream, "recs", write_recs, "append")]
    if args.available_now:
        for query in queries:
            query.awaitTermination()
        show(spark, sp, movies, min_votes)
    else:
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
