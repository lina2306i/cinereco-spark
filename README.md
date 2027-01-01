# CinéReco

Moteur de recommandation cinématographique distribué conçu avec Apache Spark.

## Présentation

Pipeline de traitement de données dédié à la recommandation de films, en s'appuyant sur l'écosystème Spark :

- **ETL avec Spark SQL** : nettoyage, jointures et stockage Parquet (Bronze / Silver / Gold).
- **Recommandation collaborative** : ALS avec prise en compte du démarrage à froid, plus un second modèle comparé aux baselines.
- **Traitement de flux** : Spark Structured Streaming + Kafka (KRaft).
- **Analyse de graphes** : PageRank et `aggregateMessages` avec GraphFrames.

## Technologies

- Python / PySpark (Spark 3.5)
- Apache Spark SQL / Spark ML
- Parquet
- Structured Streaming + Kafka
- GraphFrames / PageRank
- Docker Compose (1 master, 2 workers) + Jupyter

## Démarrage

Prérequis : Docker Desktop (8 Go de RAM conseillés) et Git.

```bash
docker compose up -d --build
docker compose ps
docker compose exec spark-master python3 scripts/download_data.py small
docker compose exec spark-master spark-submit src/00_ingest_bronze.py --dataset small
docker compose exec spark-master spark-submit src/01_sparksql_cleaning.py --dataset small
docker compose stop jupyter
docker compose exec spark-master python3 -m pytest tests -q -p no:cacheprovider
docker compose start jupyter
```

- Interface Spark : http://localhost:8180
- JupyterLab : http://localhost:8890 (jeton : `cinereco`), notebook `notebooks/01_exploration.ipynb`
- Kafka (hôte) : `localhost:9192`
- Un notebook ouvert garde les cœurs du cluster : arrêter son noyau avant un `spark-submit`.

## Licence

Aucune licence n'est indiquée pour le moment.
