"""Contrôle après reprise : ni perte ni doublon. spark-submit scripts/check_stream.py"""
from pathlib import Path

from common import config

args = config.parse_args()
sp = config.stream_paths(args.dataset)
expected = int(Path(sp["position"]).read_text())
spark = config.get_spark("cinereco-check", master="local[2]")
seen = spark.read.parquet(sp["seen"])
total = seen.count()
unique = seen.select("userId", "movieId").distinct().count()
print(f"envoyées={expected} traitées={total} uniques={unique}")
spark.stop()
if not expected == total == unique:
    raise SystemExit("ÉCHEC : perte ou doublon")
print("OK : ni perte ni doublon")
