"""SparkML : baselines, ALS, GBT, contenu, hybride, évaluation. --quick réduit la grille."""
import csv
import itertools
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator, RankingEvaluator, RegressionEvaluator
from pyspark.ml.feature import IDF, PCA, CountVectorizer, Normalizer, StandardScaler, VectorAssembler
from pyspark.ml.functions import array_to_vector, vector_to_array
from pyspark.ml.recommendation import ALS
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import functions as F

from common import config, reco

QUICK = "--quick" in sys.argv
if QUICK:
    sys.argv.remove("--quick")


def rmse(df, col):
    return RegressionEvaluator(labelCol="rating", predictionCol=col, metricName="rmse").evaluate(df)


def clip(col):
    return F.greatest(F.lit(0.5), F.least(F.lit(5.0), col))


def content_vectors(spark, p, movies, train):
    """Genome si disponible, sinon genres + tags antérieurs à la fin du train."""
    if Path(p["bronze"], "genome-scores").exists():
        scores = spark.read.parquet(f"{p['bronze']}/genome-scores")
        base = (scores.groupBy("movieId")
                .agg(F.sort_array(F.collect_list(F.struct("tagId", "relevance"))).alias("s"))
                .select("movieId", array_to_vector(F.col("s.relevance")).alias("raw")))
        first, source = [], "genome"
    else:
        end = train.agg(F.max("timestamp")).first()[0]
        tags = (spark.read.parquet(f"{p['silver']}/tags").filter(F.col("timestamp") <= end)
                .select("movieId", F.concat(F.lit("t:"), F.lower(F.trim("tag"))).alias("token")))
        genres = (spark.read.parquet(f"{p['silver']}/movie_genres")
                  .select("movieId", F.concat(F.lit("g:"), "genre").alias("token")))
        base = genres.unionByName(tags).groupBy("movieId").agg(F.collect_list("token").alias("tokens"))
        first = [CountVectorizer(inputCol="tokens", outputCol="tf", minDF=1.0),
                 IDF(inputCol="tf", outputCol="raw")]
        source = "genres_tags"
    base = base.join(movies.select("movieId"), "movieId", "left_semi").cache()
    if first:
        prep = Pipeline(stages=first).fit(base)
        base = prep.transform(base).select("movieId", "raw").cache()
    dim = min(config.CONTENT_DIM, base.first()["raw"].size)
    stages = [StandardScaler(inputCol="raw", outputCol="std", withMean=True, withStd=False),
              PCA(k=dim, inputCol="std", outputCol="pca"),
              Normalizer(inputCol="pca", outputCol="vec", p=2.0)]
    out = Pipeline(stages=stages).fit(base).transform(base)
    return out.select("movieId", "vec", vector_to_array("vec").alias("arr")).cache(), source


def tune_als(train, val, dataset):
    grid = {"rank": [10], "regParam": [0.1, 0.5], "maxIter": [10]} if QUICK else config.ALS_GRID
    trials = []
    for rank, reg, it in itertools.product(grid["rank"], grid["regParam"], grid["maxIter"]):
        als = ALS(userCol="userId", itemCol="movieId", ratingCol="rating", rank=rank, regParam=reg,
                  maxIter=it, coldStartStrategy="drop", nonnegative=True, seed=config.SEED,
                  checkpointInterval=5)
        model = Pipeline(stages=[als]).fit(train)
        score = rmse(model.transform(val), "prediction")
        trials.append({"rank": rank, "regParam": reg, "maxIter": it, "rmse_val": score})
        print("essai", trials[-1], flush=True)
    folder = Path(config.paths(dataset)["metrics"])
    with open(folder / f"als_tuning_{dataset}.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(trials[0]))
        writer.writeheader()
        writer.writerows(trials)
    plt.figure(figsize=(7, 4))
    for reg in grid["regParam"]:
        pts = [(t["rank"], t["rmse_val"]) for t in trials
               if t["regParam"] == reg and t["maxIter"] == grid["maxIter"][0]]
        plt.plot(*zip(*pts), marker="o", label=f"regParam={reg}")
    plt.xlabel("rank"), plt.ylabel("RMSE validation"), plt.legend()
    plt.savefig(folder / f"als_tuning_{dataset}.png", dpi=120)
    plt.close()
    best = min(trials, key=lambda t: t["rmse_val"])
    als = ALS(userCol="userId", itemCol="movieId", ratingCol="rating", coldStartStrategy="drop",
              nonnegative=True, seed=config.SEED, checkpointInterval=5,
              rank=best["rank"], regParam=best["regParam"], maxIter=best["maxIter"])
    return Pipeline(stages=[als]).fit(train), best


def gbt_rmse(train, test, genres, graph_features=None):
    """Second modèle. Sur le train, les moyennes excluent la note à prédire (pas de fuite).
    graph_features : DataFrame optionnel (movieId, graph_score), ex. PageRank du train.
    """
    mu = train.agg(F.avg("rating")).first()[0]
    names = [r.genre for r in genres.select("genre").distinct().orderBy("genre").collect()]
    hot = genres.groupBy("movieId").agg(F.collect_set("genre").alias("gs")).select(
        "movieId", *[F.array_contains("gs", g).cast("int").alias(f"g{i}") for i, g in enumerate(names)])
    stats = {k: train.groupBy(k).agg(F.sum("rating").alias(f"s_{k}"), F.count("*").alias(f"n_{k}"))
             for k in ("userId", "movieId")}

    def features(df, loo):
        for key, table in stats.items():
            df = df.join(table, key, "left").fillna(0, [f"s_{key}", f"n_{key}"])
            n = F.col(f"n_{key}") - (1 if loo else 0)
            s = F.col(f"s_{key}") - (F.col("rating") if loo else F.lit(0))
            df = df.withColumn(f"mean_{key}", F.when(n > 0, s / n).otherwise(mu)).withColumn(f"c_{key}", n)
        df = df.join(hot, "movieId", "left").fillna(0)
        if graph_features is not None:
            df = df.join(graph_features, "movieId", "left").fillna(0, ["graph_score"])
        return df

    cols = ["mean_userId", "c_userId", "mean_movieId", "c_movieId"] + [f"g{i}" for i in range(len(names))]
    if graph_features is not None:
        cols = cols + ["graph_score"]
    pipe = Pipeline(stages=[VectorAssembler(inputCols=cols, outputCol="features"),
                            GBTRegressor(labelCol="rating", maxIter=10 if QUICK else 40,
                                         maxDepth=4, seed=config.SEED)])
    out = pipe.fit(features(train, True)).transform(features(test, False))
    return rmse(out.withColumn("p", clip(F.col("prediction"))), "p")


def with_predictions(df, als_model, stats):
    """Ajoute toutes les prédictions, sans NaN, pour les mêmes lignes."""
    pred = als_model.stages[0].copy({als_model.stages[0].coldStartStrategy: "nan"}).transform(df)
    out = (pred.join(stats["items"], "movieId", "left").join(stats["users"], "userId", "left")
           .join(stats["vectors"].select("movieId", "arr"), "movieId", "left")
           .join(stats["profiles"], "userId", "left"))
    mu = F.lit(stats["mu"])
    return (out.withColumn("als", F.when(~F.isnan("prediction"), clip(F.col("prediction"))))
            .withColumn("global_mean", mu)
            .withColumn("item_mean", F.coalesce("item_avg", mu))
            .withColumn("cos", F.when(F.col("arr").isNotNull() & F.col("profile").isNotNull(),
                                      reco.dot("arr", "profile")))
            .withColumn("n", F.coalesce("n", F.lit(0)))
            .drop("prediction"))


def hybrid(beta, k):
    """alpha = n / (n + k) : plus le film a de notes, plus ALS pèse."""
    content = clip(F.coalesce("user_avg", "item_mean") + F.lit(beta) * F.coalesce("cos", F.lit(0.0)))
    alpha = F.col("n") / (F.col("n") + F.lit(k))
    return F.when(F.col("als").isNotNull(), alpha * F.col("als") + (1 - alpha) * content).otherwise(content)


def ranking_metrics(scored, truth):
    preds = reco.top_k(scored).groupBy("userId").agg(
        F.sort_array(F.collect_list(F.struct("rang", "movieId"))).alias("l"))
    preds = preds.select("userId", F.col("l.movieId").cast("array<double>").alias("prediction"))
    joined = truth.join(preds, "userId", "left").withColumn(
        "prediction", F.coalesce("prediction", F.array().cast("array<double>"))).cache()
    out = {}
    for name, metric in (("precision@10", "precisionAtK"), ("ndcg@10", "ndcgAtK")):
        out[name] = RankingEvaluator(metricName=metric, k=config.TOP_K).evaluate(joined)
    return out


def ranking_frame(split, seen, candidates, known):
    """Même pool d'utilisateurs et de films candidats pour toutes les méthodes de top-K."""
    truth = (split.filter(F.col("rating") >= config.RELEVANT_RATING)
             .join(known, "userId", "left_semi").join(candidates, "movieId", "left_semi")
             .groupBy("userId").agg(F.collect_list(F.col("movieId").cast("double")).alias("label")))
    users = truth.select("userId").orderBy(F.xxhash64("userId")).limit(config.EVAL_USERS)
    truth = truth.join(users, "userId", "left_semi").cache()
    pairs = (users.crossJoin(candidates.select("movieId", "n"))
             .join(seen.select("userId", "movieId"), ["userId", "movieId"], "left_anti").cache())
    return truth, pairs


def evaluate_ranking(truth, pairs, als_model, implicit_model):
    """Évalue popularité / ALS explicite / ALS implicite sur le même (truth, pairs)."""
    out = {"utilisateurs": truth.count()}
    if out["utilisateurs"]:
        out["popularite"] = ranking_metrics(pairs.withColumn("score", F.col("n")), truth)
        out["als_explicite"] = ranking_metrics(
            als_model.transform(pairs).withColumn("score", F.col("prediction")), truth)
        out["als_implicite"] = ranking_metrics(
            implicit_model.transform(pairs).withColumn("score", F.col("prediction")), truth)
    return out


def tune_als_implicit(train, truth, pairs, dataset):
    """Règle rank / regParam / alpha sur la validation via precision@10 uniquement."""
    grid = ({"rank": [10], "regParam": [0.1, 0.5], "alpha": [1.0, 40.0]} if QUICK
            else {"rank": [10, 50, 100], "regParam": [0.01, 0.1, 0.5], "alpha": [1.0, 10.0, 40.0]})
    trials = []
    for rank, reg, alpha in itertools.product(grid["rank"], grid["regParam"], grid["alpha"]):
        model = ALS(userCol="userId", itemCol="movieId", ratingCol="rating", implicitPrefs=True,
                    rank=rank, regParam=reg, alpha=alpha, maxIter=10, coldStartStrategy="drop",
                    seed=config.SEED, checkpointInterval=5).fit(train)
        metrics = ranking_metrics(
            model.transform(pairs).withColumn("score", F.col("prediction")), truth)
        trial = {"rank": rank, "regParam": reg, "alpha": alpha,
                 "precision@10": metrics["precision@10"], "ndcg@10": metrics["ndcg@10"]}
        trials.append(trial)
        print("essai implicite", trial, flush=True)
    folder = Path(config.paths(dataset)["metrics"])
    with open(folder / f"als_implicit_tuning_{dataset}.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(trials[0]))
        writer.writeheader()
        writer.writerows(trials)
    best = max(trials, key=lambda t: (t["precision@10"], t["ndcg@10"]))
    model = ALS(userCol="userId", itemCol="movieId", ratingCol="rating", implicitPrefs=True,
                rank=best["rank"], regParam=best["regParam"], alpha=best["alpha"], maxIter=10,
                coldStartStrategy="drop", seed=config.SEED, checkpointInterval=5).fit(train)
    return model, best


def main():
    args = config.parse_args()
    p = config.paths(args.dataset)
    spark = config.get_spark("cinereco-sparkml")
    spark.sparkContext.setCheckpointDir(str(config.ROOT / "checkpoints" / "als"))

    train, val, test = (spark.read.parquet(f"{p['silver']}/{n}")
                        .select("userId", "movieId", "rating", "timestamp").cache()
                        for n in ("train", "val", "test"))
    movies = spark.read.parquet(f"{p['silver']}/movies").cache()
    Path(p["metrics"]).mkdir(parents=True, exist_ok=True)

    vectors, source = content_vectors(spark, p, movies, train)
    mu = train.agg(F.avg("rating")).first()[0]
    stats = {"mu": mu, "vectors": vectors,
             "items": train.groupBy("movieId").agg(F.avg("rating").alias("item_avg"), F.count("*").alias("n")).cache(),
             "users": train.groupBy("userId").agg(F.avg("rating").alias("user_avg")).cache(),
             "profiles": reco.user_profiles(train, vectors).cache()}

    als_model, best = tune_als(train, val, args.dataset)

    # Hybride : beta et k choisis sur la validation.
    v = with_predictions(val, als_model, stats).cache()
    beta, k = min(itertools.product([0.0, 0.5, 1.0], [2, 5, 10, 25]),
                  key=lambda c: rmse(v.withColumn("h", hybrid(*c)), "h"))

    t = with_predictions(test, als_model, stats).withColumn("hybrid", hybrid(beta, k)).cache()
    common_rows = t.filter("als IS NOT NULL")
    cold = t.filter(F.col("n") < config.COLD_ITEM_RATINGS).withColumn(
        "sans_contenu", F.coalesce("als", "item_mean"))
    n_test, n_common, n_cold = t.count(), common_rows.count(), cold.count()
    result = {
        "source_contenu": source, "als_choisi": best, "hybride": {"beta": beta, "k": k},
        "lignes_test": n_test, "lignes_retirees_par_als": n_test - n_common,
        "rmse_memes_lignes": {c: rmse(common_rows, c) for c in ("global_mean", "item_mean", "als", "hybrid")}
        if n_common else {},
        "rmse_toutes_lignes": {c: rmse(t, c) for c in ("global_mean", "item_mean", "hybrid")},
        "rmse_gbt_toutes_lignes": gbt_rmse(train, test, spark.read.parquet(f"{p['silver']}/movie_genres")),
        "demarrage_a_froid": {"lignes": n_cold, "rmse_sans_contenu": rmse(cold, "sans_contenu"),
                              "rmse_hybride": rmse(cold, "hybrid")} if n_cold else {"lignes": 0},
    }

    # Top-10 : mêmes utilisateurs et mêmes films candidats pour toutes les méthodes.
    candidates = stats["items"].filter(F.col("n") >= config.MIN_CANDIDATE_RATINGS[args.dataset])
    known = train.select("userId").distinct()
    val_truth, val_pairs = ranking_frame(val, train, candidates, known)
    implicit, best_imp = tune_als_implicit(train, val_truth, val_pairs, args.dataset)
    result["als_implicite_choisi"] = best_imp
    result["classement_val"] = evaluate_ranking(val_truth, val_pairs, als_model, implicit)
    # Une seule évaluation test, sans retoucher les hyperparamètres.
    test_truth, test_pairs = ranking_frame(test, train.unionByName(val), candidates, known)
    result["classement_test"] = evaluate_ranking(test_truth, test_pairs, als_model, implicit)

    # KMeans sur le contenu : k choisi par silhouette.
    scored = []
    for n_clusters in config.KMEANS_K[:2] if QUICK else config.KMEANS_K:
        model = Pipeline(stages=[KMeans(featuresCol="vec", k=n_clusters, seed=config.SEED)]).fit(vectors)
        sil = ClusteringEvaluator(featuresCol="vec").evaluate(model.transform(vectors))
        scored.append((sil, n_clusters, model))
    silhouette, n_clusters, kmeans = max(scored, key=lambda s: s[0])
    result["kmeans"] = {"k": n_clusters, "silhouette": silhouette}

    # Sauvegarde puis rechargement.
    als_model.write().overwrite().save(config.model_path(args.dataset, "als_pipeline"))
    kmeans.write().overwrite().save(config.model_path(args.dataset, "kmeans_pipeline"))
    implicit.write().overwrite().save(config.model_path(args.dataset, "als_implicit"))
    reloaded = PipelineModel.load(config.model_path(args.dataset, "als_pipeline"))
    sample = test.join(als_model.transform(test).select("userId", "movieId"), ["userId", "movieId"]) \
        .orderBy("userId", "movieId").limit(100)
    before = als_model.transform(sample).select("userId", "movieId", F.col("prediction").alias("a"))
    after = reloaded.transform(sample).select("userId", "movieId", F.col("prediction").alias("b"))
    result["ecart_rechargement"] = before.join(after, ["userId", "movieId"]) \
        .agg(F.max(F.abs(F.col("a") - F.col("b")))).first()[0]

    als = als_model.stages[0]
    als.userFactors.write.mode("overwrite").parquet(f"{p['gold']}/als_factors/user")
    als.itemFactors.write.mode("overwrite").parquet(f"{p['gold']}/als_factors/item")
    vectors.write.mode("overwrite").parquet(f"{p['gold']}/movie_content_vectors")

    r = result["rmse_memes_lignes"]
    rank = result["classement_test"]
    result["criteres"] = {
        "als_bat_moyenne_globale": bool(r) and r["als"] < r["global_mean"],
        "als_bat_moyenne_film": bool(r) and r["als"] < r["item_mean"],
        # La méthode de classement est choisie sur la validation, puis jugée sur le test.
        "top10_bat_popularite": False,
    }
    if rank["utilisateurs"] and result["classement_val"]["utilisateurs"]:
        method = max(("als_explicite", "als_implicite"),
                     key=lambda m: result["classement_val"][m]["precision@10"])
        result["methode_top10"] = method
        result["criteres"]["top10_bat_popularite"] = \
            rank[method]["precision@10"] > rank["popularite"]["precision@10"]
    config.save_metrics("eval", args.dataset, result)
    for key, value in result.items():
        print(key, ":", value)
    spark.stop()


if __name__ == "__main__":
    main()
