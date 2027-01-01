"""GraphFrames : graphe biparti, graphe de films, communautés, et PageRank dans le modèle GBT.

Tout est construit sur le train seul.
"""
import importlib
from pathlib import Path

from graphframes import GraphFrame
from graphframes.lib import AggregateMessages as AM
from graphframes.lib import Pregel
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import config


def filter_ratings(train, cfg):
    movies = train.groupBy("movieId").count().filter(F.col("count") >= cfg["min_movie"])
    users = train.groupBy("userId").count().filter(F.col("count") >= cfg["min_user"])
    return (train.join(movies.select("movieId"), "movieId", "left_semi")
            .join(users.select("userId"), "userId", "left_semi"))


def movie_edges(ratings, cfg):
    """Films aimés par les mêmes personnes ; on garde les voisins les plus proches de chaque film."""
    liked = ratings.filter(F.col("rating") >= config.RELEVANT_RATING).select("userId", "movieId")
    degree = liked.groupBy("movieId").count()
    pairs = (liked.withColumnRenamed("movieId", "a").join(liked.withColumnRenamed("movieId", "b"), "userId")
             .filter("a != b").groupBy("a", "b").count().filter(F.col("count") >= cfg["min_co"]))
    pairs = (pairs.join(degree.toDF("a", "na"), "a").join(degree.toDF("b", "nb"), "b")
             .withColumn("sim", F.col("count") / F.sqrt(F.col("na") * F.col("nb"))))
    best = Window.partitionBy("a").orderBy(F.desc("sim"), "b")
    kept = pairs.withColumn("r", F.row_number().over(best)).filter(F.col("r") <= cfg["neighbors"])
    # Arêtes non orientées : une ligne dans chaque sens, sans doublon.
    both = (kept.select("a", "b", "count")
            .unionByName(kept.select(F.col("b").alias("a"), F.col("a").alias("b"), "count")).distinct())
    return both.select(F.concat(F.lit("m"), "a").alias("src"), F.concat(F.lit("m"), "b").alias("dst"),
                       F.col("count").alias("weight"))


def community_table(communities, genres, min_size=3):
    """Effectif des genres par communauté, genre dominant, pureté et rapport à la moyenne."""
    member = communities.select("movieId", F.col("label").alias("communaute"))
    size = member.groupBy("communaute").count().withColumnRenamed("count", "films").filter(F.col("films") >= min_size)
    long = member.join(genres, "movieId").groupBy("communaute", "genre").count().join(size, "communaute")
    share = (genres.join(member.select("movieId"), "movieId", "left_semi").groupBy("genre").count()
             .select("genre", (F.col("count") / F.lit(member.count())).alias("part_globale")))
    best = Window.partitionBy("communaute").orderBy(F.desc("count"), "genre")
    dominant = (long.withColumn("r", F.row_number().over(best)).filter("r = 1").join(share, "genre")
                .select("communaute", "films", F.col("genre").alias("dominant"),
                        (F.col("count") / F.col("films")).alias("purete"), "part_globale")
                .orderBy(F.desc("films"), "communaute"))
    cross = long.groupBy("communaute").pivot("genre").sum("count").fillna(0).orderBy("communaute")
    return dominant, cross


def markdown(rows, columns):
    lines = ["| " + " | ".join(columns) + " |", "|" + "---|" * len(columns)]
    for row in rows:
        lines.append("| " + " | ".join(
            f"{row[c]:.3f}" if isinstance(row[c], float) else str(row[c]).replace("|", "/")
            for c in columns) + " |")
    return "\n".join(lines)


def main():
    args = config.parse_args()
    p, cfg = config.paths(args.dataset), config.GRAPH[args.dataset]
    out = f"{p['gold']}/graph"
    spark = config.get_spark("cinereco-graph")
    spark.sparkContext.setCheckpointDir(str(config.ROOT / "checkpoints" / "graph"))
    # Les algorithmes itératifs produisent des plans énormes : limiter leur texte en mémoire.
    spark.conf.set("spark.sql.maxPlanStringLength", "10000")

    train = spark.read.parquet(f"{p['silver']}/train")
    movies = spark.read.parquet(f"{p['silver']}/movies").select("movieId", "title")
    genres = spark.read.parquet(f"{p['silver']}/movie_genres")
    ratings = filter_ratings(train, cfg).cache()

    # 1. Graphe biparti utilisateurs -> films.
    edges = ratings.select(F.concat(F.lit("u"), "userId").alias("src"),
                           F.concat(F.lit("m"), "movieId").alias("dst"), "rating")
    film_vertices = (ratings.select("movieId").distinct().join(movies, "movieId")
                     .select(F.concat(F.lit("m"), "movieId").alias("id"), F.lit("movie").alias("type"),
                             "movieId", "title"))
    user_vertices = ratings.select("userId").distinct().select(
        F.concat(F.lit("u"), "userId").alias("id"), F.lit("user").alias("type"),
        F.lit(None).cast("int").alias("movieId"), F.lit(None).cast("string").alias("title"))
    vertices = film_vertices.unionByName(user_vertices)
    if film_vertices.count() == 0:
        raise SystemExit("Graphe vide : baisser les seuils dans config.GRAPH")
    # checkpoint() coupe la lignée avant les algorithmes itératifs.
    film_vertices = film_vertices.checkpoint()
    bipartite = GraphFrame(vertices.checkpoint(), edges.checkpoint())
    ranks = bipartite.pageRank(resetProbability=0.15, maxIter=10).vertices
    film_ranks = ranks.filter("type = 'movie'").select("movieId", "title", "pagerank").cache()
    top = film_ranks.orderBy(F.desc("pagerank"), "movieId").limit(20).collect()

    # 2. aggregateMessages : note moyenne reçue par chaque film.
    received = bipartite.aggregateMessages(
        F.avg(AM.msg).alias("note_recue"), sendToDst=AM.edge["rating"])

    # 3. Graphe de films : communautés, composantes, et Pregel pour les vérifier.
    links = movie_edges(ratings, cfg).checkpoint()
    films = GraphFrame(film_vertices, links)
    communities = films.labelPropagation(maxIter=5).select("id", "movieId", "label").cache()
    components = films.connectedComponents().select("id", "component").cache()
    minimum = (films.pregel.setMaxIter(15)
               .withVertexColumn("plus_petit", F.col("id"), F.least(Pregel.msg(), F.col("plus_petit")))
               .sendMsgToDst(Pregel.src("plus_petit"))
               .aggMsgs(F.min(Pregel.msg()))
               .run())
    n_components = components.select("component").distinct().count()
    n_pregel = minimum.select("plus_petit").distinct().count()

    dominant, cross = community_table(communities, genres)
    dom_rows = dominant.limit(15).collect()
    cross_rows = cross.join(dominant.limit(15).select("communaute"), "communaute", "left_semi").collect()

    for name, df in {"vertices": vertices, "edges": edges, "movie_edges": links, "pagerank": ranks,
                     "communities": communities, "components": components,
                     "received": received}.items():
        df.write.mode("overwrite").parquet(f"{out}/{name}")

    # 4. PageRank dans le second modèle : même GBT, avec puis sans la variable.
    ml = importlib.import_module("02_sparkml_als_coldstart")
    test = spark.read.parquet(f"{p['silver']}/test")
    feature = film_ranks.select("movieId", F.col("pagerank").alias("graph_score"))
    without = ml.gbt_rmse(train, test, genres)
    with_pr = ml.gbt_rmse(train, test, genres, feature)
    model = {"rmse_sans_pagerank": without, "rmse_avec_pagerank": with_pr, "gain": without - with_pr}
    config.save_metrics("graph", args.dataset, {
        "films": film_vertices.count(), "utilisateurs": user_vertices.count(),
        "aretes_biparti": edges.count(), "aretes_films": links.count(),
        "composantes": n_components, "composantes_pregel": n_pregel, "modele": model})

    report = [
        f"# Rapport graphe ({args.dataset})", "",
        "## Constats chiffrés",
        f"- Graphe biparti : {film_vertices.count()} films, {user_vertices.count()} utilisateurs, {edges.count()} notes.",
        f"- Graphe de films : {links.count()} arêtes orientées, {n_components} composante(s) "
        f"(Pregel, 15 itérations au plus : {n_pregel}).",
        f"- GBT, RMSE test : {without:.4f} sans PageRank, {with_pr:.4f} avec (gain {without - with_pr:+.4f}).",
        "", "## Top 20 PageRank", markdown(top, ["movieId", "title", "pagerank"]),
        "", "## Communautés (3 films ou plus, 15 plus grandes)",
        markdown(dom_rows, ["communaute", "films", "dominant", "purete", "part_globale"]),
        "", "## Tableau communautés x genres",
        markdown(cross_rows, cross.columns),
        "", "## Discussion (à rédiger après lecture des résultats, 10 lignes)",
        "- Une pureté proche de `part_globale` signifie que la communauté ne reflète pas le genre.",
        "- Un PageRank élevé suit surtout la popularité : à comparer au nombre de notes.",
    ]
    Path(config.ROOT, "docs", "graph_report.md").write_text("\n".join(report), encoding="utf-8")
    print("\n".join(report[:7]))
    spark.stop()


if __name__ == "__main__":
    main()
