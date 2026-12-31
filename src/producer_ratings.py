"""Rejoue les notes du jeu de test, par ordre chronologique, vers Kafka ou des fichiers.

Chaque lancement continue là où le précédent s'est arrêté : les horodatages avancent
toujours, donc le watermark ne les écarte pas. --restart revient au début.
"""
import argparse
import json
import time
from pathlib import Path

from common import config


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), default="small")
    parser.add_argument("--source", choices=["kafka", "files"], default="kafka")
    parser.add_argument("--batch", type=int, default=500, help="nombre de notes à envoyer")
    parser.add_argument("--rate", type=float, default=0, help="messages/s (0 = sans limite)")
    parser.add_argument("--restart", action="store_true")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    sp = config.stream_paths(args.dataset)
    position = Path(sp["position"])
    start = 0 if args.restart or not position.exists() else int(position.read_text())

    # Local : le job de streaming occupe déjà les cœurs du cluster.
    spark = config.get_spark("cinereco-producer", master="local[2]")
    rows = (spark.read.parquet(f"{config.paths(args.dataset)['silver']}/test")
            .select("userId", "movieId", "rating", "timestamp")
            .orderBy("timestamp", "userId", "movieId")
            .offset(start).limit(args.batch))
    messages = [r.asDict() for r in rows.collect()]  # limité à --batch lignes
    spark.stop()
    if not messages:
        print("Plus de notes à envoyer (utiliser --restart).")
        return

    if args.source == "kafka":
        from kafka import KafkaProducer
        producer = KafkaProducer(bootstrap_servers=config.KAFKA_BOOTSTRAP, acks="all",
                                 value_serializer=lambda m: json.dumps(m).encode())
        for message in messages:
            producer.send(config.RATINGS_TOPIC, message).add_errback(
                lambda e: print("Échec d'envoi :", e))
            if args.rate:
                time.sleep(1 / args.rate)
        producer.flush()
        producer.close()
    else:
        folder = Path(sp["input"])
        folder.mkdir(parents=True, exist_ok=True)
        size = 100
        for i in range(0, len(messages), size):
            chunk = messages[i:i + size]
            name = f"part-{start + i:010d}.json"
            temp = folder / f".{name}"  # fichier caché, ignoré par Spark
            temp.write_text("".join(json.dumps(m) + "\n" for m in chunk))
            temp.rename(folder / name)
            if args.rate:
                time.sleep(len(chunk) / args.rate)

    position.parent.mkdir(parents=True, exist_ok=True)
    position.write_text(str(start + len(messages)))
    print(f"{len(messages)} notes envoyées (positions {start} à {start + len(messages) - 1}).")


if __name__ == "__main__":
    main()
