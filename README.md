# CinéReco

Moteur de recommandation cinématographique distribué conçu avec Apache Spark. Le projet est en cours de finalisation.

## Présentation

CinéReco vise à construire un pipeline de traitement de données dédié à la recommandation de films, en s'appuyant sur l'écosystème Spark pour traiter et stocker les données à grande échelle.

Les axes principaux du projet sont :

- **ETL avec Spark SQL** : pipeline de traitement à haut débit et stockage optimisé au format Parquet.
- **Recommandation collaborative** : modèle ALS (*Alternating Least Squares*) avec une prise en compte spécifique du problème de démarrage à froid (*cold start*).
- **Traitement de flux** : intégration de Spark Structured Streaming.
- **Analyse de graphes** : exploration de PageRank avec GraphFrames.

## Technologies

- Python / PySpark
- Apache Spark SQL
- ALS
- Parquet
- Structured Streaming
- GraphFrames / PageRank

## État du projet

Le projet est en cours de finalisation. Les fonctionnalités et les instructions d'installation ou d'exécution seront documentées ici à mesure de leur disponibilité.

## Licence

Aucune licence n'est indiquée pour le moment.
