"""Bronze : lecture des CSV avec schéma explicite, copie Parquet sans transformation."""
from pathlib import Path

from common import config, schemas


def main() -> None:
    args = config.parse_args()
    p = config.paths(args.dataset)
    spark = config.get_spark("cinereco-bronze")

    tables = {"ratings": schemas.RATINGS, "movies": schemas.MOVIES,
              "tags": schemas.TAGS, "links": schemas.LINKS}
    if Path(p["raw"], "genome-scores.csv").exists():
        tables["genome-scores"] = schemas.GENOME_SCORES
        tables["genome-tags"] = schemas.GENOME_TAGS

    counts = {}
    for name, schema in tables.items():
        df = (spark.read.schema(schema)
              .option("header", True).option("quote", '"').option("escape", '"')
              .option("mode", "FAILFAST")
              .csv(f"{p['raw']}/{name}.csv"))
        df.write.mode("overwrite").parquet(f"{p['bronze']}/{name}")
        counts[name] = spark.read.parquet(f"{p['bronze']}/{name}").count()

    config.save_metrics("bronze", args.dataset, counts)
    print(counts)
    spark.stop()


if __name__ == "__main__":
    main()
