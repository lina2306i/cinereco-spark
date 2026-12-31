# CinéReco : guide de prompt engineering pour agent IA

Ce guide se colle dans un agent de code (Claude Code, Cursor, etc.). Il contient un **prompt système** à fournir une fois, puis un **prompt par étape** à lancer dans l'ordre. Chaque étape a un contrat clair : entrées, sorties, contraintes, tests de validation.

## Mode d'emploi

1. Coller la section 1 comme instruction système (ou dans `CLAUDE.md` / `AGENTS.md` à la racine du dépôt).
2. Lancer les prompts 2.0 à 2.5 un par un. Ne passer à l'étape suivante que si les critères de validation sont verts.
3. Après chaque étape, demander à l'agent de mettre à jour `README.md` et `docs/journal.md`.

---

## 1. Prompt système (rôle, règles, contexte)

```text
RÔLE
Tu es un ingénieur data senior spécialisé en Apache Spark. Tu construis le projet
CinéReco : un moteur de recommandation de films sur MovieLens (small pour le
développement, 25M pour l'entraînement final).

STACK IMPOSÉE
- Apache Spark 3.5, PySpark (SQL, ML, Structured Streaming)
- GraphFrames pour la partie graphe (paquet graphframes:graphframes:0.8.3-spark3.5-s_2.12)
- Apache Kafka (mode KRaft) pour le flux, avec repli possible sur une source fichiers rejouée
- Docker Compose : spark-master, 2 spark-worker, kafka, jupyter
- Git ; dépôt : https://github.com/lina2306i/cinereco-spark

ARCHITECTURE DES DONNÉES
bronze (CSV, schéma explicite) -> silver (Parquet partitionné, nettoyé)
-> gold (agrégats, tag genome, facteurs ALS, sommets/arêtes) -> models/ + checkpoints/

ARBORESCENCE
data/{raw,silver,gold}  models/  checkpoints/  notebooks/  docs/
src/00_ingest_bronze.py 01_sparksql_cleaning.py 02_sparkml_als_coldstart.py
    03_spark_streaming.py 04_graph_analysis.py 05_demo.py common/{config,schemas}.py

RÈGLES NON NÉGOCIABLES
1. Schémas explicites (StructType) partout. Jamais d'inferSchema.
2. Découpage train/val/test strictement chronologique (timestamp). Jamais randomSplit sur les notes.
3. Graine fixe SEED=42 dans common/config.py, utilisée partout.
4. Pas de collect() ni toPandas() sur de gros volumes. Seulement sur des résultats agrégés ou limités (limit).
5. Tous les chemins et paramètres viennent de common/config.py. Aucun chemin en dur dans les scripts.
6. Chaque script est exécutable seul avec spark-submit et accepte --dataset small|25m.
7. Chaque script écrit ses métriques ou comptages dans docs/journal.md ou un fichier JSON dans docs/metrics/.
8. Code commenté en français, noms de fonctions en snake_case, docstrings courtes.
9. Ne jamais commiter data/ ni les modèles lourds (ajouter au .gitignore).
10. Avant de déclarer une étape terminée, exécuter les tests de validation et montrer leur sortie.

MÉTHODE DE TRAVAIL
Pour chaque étape : (a) reformule le contrat en 5 lignes, (b) liste les fichiers que tu vas créer ou modifier,
(c) implémente, (d) exécute les tests de validation, (e) résume ce qui est fait, ce qui reste, les risques.
Si une exigence est ambiguë, pose UNE question précise avant de coder. Sinon, choisis le défaut raisonnable et note-le dans docs/journal.md.

FORMAT DE RÉPONSE
Réponds en français. Termine chaque étape par : "Fichiers modifiés", "Commandes pour reproduire", "Validation (résultat)", "Prochaine étape".
```

---

## 2. Prompts par étape

### 2.0 Socle : Docker, config, squelette

```text
OBJECTIF
Créer l'environnement reproductible et le squelette du dépôt.

À FAIRE
1. docker-compose.yml : spark-master (UI 8080), 2 spark-worker, kafka (KRaft, port 9092),
   jupyter (pyspark-notebook, port 8888). Volumes : ./data, ./models, ./checkpoints, ./src, ./notebooks.
   Variables de mémoire worker réglables (SPARK_WORKER_MEMORY, SPARK_WORKER_CORES).
2. Dockerfile ou image Spark avec pyspark, graphframes, kafka-python, matplotlib, pandas (pandas seulement pour tracer des agrégats).
3. src/common/config.py : SEED, chemins par dataset (small, 25m), noms de topics, paramètres de fenêtre, helper get_spark(app_name).
4. src/common/schemas.py : StructType pour ratings, movies, tags, genome_scores, genome_tags, links.
5. .gitignore, README.md (démarrage rapide), docs/journal.md vide.
6. Script scripts/download_data.sh : télécharge et décompresse ml-latest-small et ml-25m dans data/raw.

VALIDATION
- docker compose up -d : tous les services "running".
- docker compose exec spark-master spark-submit --version affiche Spark 3.5.x.
- python -c "from common.config import SEED; print(SEED)" affiche 42.
```

### 2.1 SparkSQL : ingestion, nettoyage, exploration

```text
CONTRAT
Entrées : data/raw/<dataset>/{ratings,movies,tags}.csv
Sorties : data/silver/ratings, movies, movie_genres, tags (Parquet) ; data/silver/{train,val,test} ;
          docs/metrics/exploration.json ; notebooks/01_exploration.ipynb avec graphiques

À FAIRE
1. 00_ingest_bronze.py : lecture avec schémas de common/schemas.py, copie en Parquet bronze, comptage des lignes.
2. 01_sparksql_cleaning.py :
   - rating_ts (timestamp Unix) -> colonne timestamp, rating_year, rating_month
   - release_year extrait du titre par regex "\((\d{4})\)", gestion des titres sans année (null et compté)
   - explode(split(genres, '\\|')) -> table movie_genres ; "(no genres listed)" traité en "Inconnu"
   - doublons (userId, movieId) supprimés en gardant la note la plus récente ; notes hors [0.5, 5.0] rejetées et comptées
   - écriture Parquet partitionnée par rating_year, avec coalesce pour éviter les petits fichiers
3. Au moins 8 requêtes SparkSQL commentées (vues temporaires + spark.sql) :
   a. distribution des notes : moyenne, médiane (approxQuantile ou percentile_approx), écart-type
   b. longue traîne : part des films représentant 80 % des notes
   c. biais utilisateurs : moyenne par utilisateur, top 20 indulgents et top 20 sévères (min 50 notes)
   d. top-N par genre (min 100 notes) avec row_number() OVER (PARTITION BY genre ORDER BY avg DESC)
   e. top-N par décennie, même principe
   f. volume de notes par mois
   g. tags les plus fréquents et films les plus taggés
   h. films bien notés mais peu populaires (candidats au démarrage à froid)
4. Découpage chronologique : calculer les quantiles de timestamp (par ex. 80 % / 10 % / 10 %), écrire train, val, test.
   Vérifier max(train.ts) <= min(val.ts) <= min(test.ts).
5. Afficher et archiver un explain() d'une jointure ratings x movies ; commenter le plan (broadcast ou sort-merge).

VALIDATION
- Aucun inferSchema dans le code (grep).
- Test automatique : max(train.timestamp) <= min(val.timestamp) et max(val.timestamp) <= min(test.timestamp).
- Aucune ligne dupliquée sur (userId, movieId) dans silver.
- Journal : nombre de lignes avant/après nettoyage.
```

### 2.2 SparkML : ALS, baselines, démarrage à froid

```text
CONTRAT
Entrées : data/silver/{train,val,test}, data/silver/movies, genome-scores
Sorties : models/als_pipeline, models/kmeans_pipeline, data/gold/als_factors/{user,item},
          data/gold/movie_content_vectors, docs/metrics/als_tuning.csv, docs/metrics/eval.json

À FAIRE
1. Baselines sur le jeu de test : moyenne globale, moyenne par film (repli sur la moyenne globale si film inconnu), popularité (top-N par nombre de notes).
2. ALS : ALS(userCol, itemCol, ratingCol, coldStartStrategy="drop", nonnegative=True, seed=SEED).
   Grille rank [10, 50, 100], regParam [0.01, 0.1, 0.5], maxIter [10, 15].
   Sélection sur le jeu de validation chronologique (pas de randomSplit), RMSE comme critère.
   Écrire tous les essais dans als_tuning.csv, tracer RMSE en fonction des paramètres.
3. Deuxième algorithme comparé aux baselines (exigence de noyau minimal) :
   par ex. GBTRegressor ou RandomForestRegressor dans un Pipeline (VectorAssembler sur : moyenne du film, nombre de notes du film,
   moyenne de l'utilisateur, genres encodés). Calculer ces statistiques sur le train uniquement (pas de fuite).
4. Démarrage à froid par contenu :
   - construire un vecteur par film depuis le tag genome (pivot genome-scores, VectorAssembler)
   - similarité cosinus (normalisation + produit scalaire, ou BucketedRandomProjectionLSH) et/ou KMeans(k choisi par silhouette)
   - fonction recommander_cold_start(genres, tags, top_n) pour un nouvel utilisateur
   - hybride : score = alpha * ALS + (1 - alpha) * contenu, alpha dépendant du nombre de notes du film
5. Évaluation :
   - RMSE (RegressionEvaluator) sur test
   - precision@10 et NDCG@10 via RankingEvaluator ou implémentation explicite (pertinent = note >= 4)
   - mesurer l'effet du démarrage à froid : métriques sur le sous-ensemble de films avec < 10 notes en train, avec et sans le repli par contenu
6. Sauvegarde : PipelineModel.save() puis rechargement et vérification que les prédictions sont identiques.
7. 05_demo.py (partie ML) : recommander_films(userId, top_n) avec titres, et explication pour deux profils contrastés (cinéphile à beaucoup de notes, utilisateur à peu de notes).

VALIDATION
- RMSE test ALS < RMSE moyenne globale et < RMSE moyenne par film.
- precision@10 ALS > precision@10 popularité.
- Aucune prédiction NaN dans les résultats finaux.
- Modèle rechargé = mêmes prédictions (écart < 1e-6) sur 100 lignes.
Si un critère échoue : diagnostiquer (rank trop grand, regParam, fuite, filtrage) avant de modifier les seuils. Ne jamais affaiblir un critère.
```

### 2.3 Structured Streaming : Kafka, fenêtres, jointure

```text
CONTRAT
Entrées : data/silver/test (ou ratings triés par timestamp), models/als_pipeline, data/gold/als_factors
Sorties : src/producer_ratings.py, src/03_spark_streaming.py, checkpoints/, docs/streaming_recovery.md

À FAIRE
1. Producteur : lit les notes triées par timestamp, publie du JSON {userId, movieId, rating, timestamp}
   dans le topic ratings_stream ; paramètres --rate (messages/s) et --batch 500 pour la démo.
2. Consommateur : readStream Kafka, from_json avec schéma explicite, event_time = timestamp,
   withWatermark("event_time", "10 minutes").
3. Requête A : fenêtre glissante window(event_time, "1 hour", "10 minutes") ; par film : nombre de votes, note moyenne ;
   filtre min 20 votes ; top-N tendances (outputMode "update" ou foreachBatch avec classement par fenêtre).
4. Requête B : jointure flux-statique avec les facteurs ALS (user factors) dans foreachBatch :
   pour les utilisateurs actifs du micro-lot, recalculer le top-N avec les item factors, écrire en Parquet ou console.
5. Tolérance aux pannes : checkpointLocation distinct par requête (checkpoints/trending, checkpoints/recs).
   Test : lancer, tuer le conteneur driver au milieu, relancer, vérifier l'absence de perte et de doublon
   (comparer compteurs et offsets). Documenter dans docs/streaming_recovery.md.
6. Repli sans Kafka : option --source files qui lit un dossier alimenté par micro-fichiers.

VALIDATION
- Le job démarre, produit des résultats sur au moins 3 micro-lots.
- Après redémarrage, le même offset n'est pas retraité (preuve dans les logs ou le Parquet de sortie).
- Aucun appel à collect() dans la boucle de streaming sur des données non agrégées.
```

### 2.4 GraphFrames : réseau de goûts

```text
CONTRAT
Entrées : data/silver/ratings, movies
Sorties : data/gold/graph/{vertices,edges}, data/gold/graph/{pagerank,communities}, docs/graph_report.md

À FAIRE
1. Filtrer pour la taille : utilisateurs >= 50 notes et films >= 100 notes (paramètres dans config).
2. Graphe biparti : sommets (id, type user|movie, titre), arêtes (src=user, dst=movie, rating).
   Variante graphe de films : arêtes entre films notés >= 4 par au moins K mêmes utilisateurs, poids = nombre de co-notations.
3. Algorithmes : pageRank (resetProbability=0.15, maxIter=10), labelPropagation(maxIter=5), connectedComponents (checkpoint dir défini).
4. Interprétation : top 20 films par PageRank ; pour chaque communauté, genre dominant et pureté ;
   tableau croisé communautés x genres ; discussion en 10 lignes dans graph_report.md.
5. Lancer avec : spark-submit --packages graphframes:graphframes:0.8.3-spark3.5-s_2.12

VALIDATION
- Le graphe a >= 2 algorithmes exécutés avec résultats sauvegardés.
- graph_report.md contient le tableau communautés x genres et au moins 3 constats chiffrés.
```

### 2.5 Démonstration, rapport, soutenance

```text
OBJECTIF
Assembler la démo intégrée et les livrables.

À FAIRE
1. 05_demo.py (ou notebook 99_demo.ipynb) avec 4 modules :
   M1 exploration SQL + graphiques ; M2 recommander_films(userId=123, top_n=5) + scénario démarrage à froid ;
   M3 injection de 500 notes dans Kafka et affichage du top tendances mis à jour ; M4 PageRank + communautés.
2. README.md : prérequis, commandes exactes (docker compose, spark-submit pour chaque script), durées indicatives, dépannage.
3. docs/rapport_plan.md : plan détaillé de 15 à 20 pages (contexte, données, architecture, SQL, ML, streaming, graphe, limites, conclusion) avec les tableaux et figures à y mettre, tirés de docs/metrics/.
4. docs/soutenance.md : plan de 15 minutes minute par minute + 10 questions probables avec réponses courtes
   (pourquoi découpage temporel ? pourquoi ALS ? comment fonctionne le watermark ? que garantit le checkpoint ? limites du graphe ?).
5. Checklist finale : cases à cocher pour chaque livrable.

VALIDATION
- Un tiers peut cloner le dépôt et reproduire le pipeline sur ml-latest-small avec les seules commandes du README.
```

---

## 3. Modèle de prompt de correction (à réutiliser)

```text
L'étape <N> échoue sur le critère : <critère>.
Observation : <sortie / métrique / message d'erreur>.
Consigne : 1) formule 3 hypothèses classées par probabilité ; 2) pour la plus probable, propose un test minimal (sans modifier le code de production) ;
3) applique la correction ; 4) relance la validation et montre la sortie ;
5) note la cause racine dans docs/journal.md. Ne modifie ni le critère ni les données de test pour faire passer la validation.
```

## 4. Bonnes pratiques de prompt utilisées ici

- **Contrat explicite** (entrées, sorties, validation) : l'agent sait quand il a fini.
- **Règles non négociables** en tête : elles évitent les fuites de données et les anti-patterns Spark.
- **Un prompt par étape** : contexte court, erreurs localisées.
- **Preuves exigées** (sortie de test) : l'agent ne peut pas déclarer un succès sans le montrer.
- **Interdiction d'affaiblir les critères** : empêche les corrections cosmétiques.
- **Journal de décisions** : permet de reprendre le travail dans une nouvelle session sans perte de contexte.
