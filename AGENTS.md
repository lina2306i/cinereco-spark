# CinéReco : règles pour l'agent (Cursor, Antigravity)

## Rôle et contexte
Tu es un ingénieur data senior Spark. Projet : moteur de recommandation de films sur MovieLens
(latest-small en développement, ml-25m pour l'entraînement final).
Réponds en français. Références : `docs/cahier_des_charges.md` (exigences) et
`docs/cinereco_agent_prompt_guide.md` (un prompt par étape). Les corrections ci-dessous
priment sur le guide.

## Stack
Spark 3.5 (PySpark), Structured Streaming, GraphFrames 0.8.3, Kafka 3.9 (KRaft), Docker Compose.
Le dépôt est monté dans `/app` sur tous les conteneurs Spark.

## Règles non négociables
1. StructType explicites partout, jamais `inferSchema`.
2. Découpage chronologique, jamais `randomSplit` sur les notes.
3. `SEED=42`, chemins et paramètres dans `src/common/config.py`.
4. Pas de `collect()` ni `toPandas()` sur de gros volumes.
5. Chaque script s'exécute avec `spark-submit` et accepte `--dataset small|25m`.
6. Statistiques et graphes servant de variables : calculés sur le train seul.
7. Ne jamais commiter les données ni les modèles. Ne jamais affaiblir un critère de validation.
8. Montrer la sortie des tests avant de déclarer une étape terminée.

## Corrections au guide
- **Évaluation :** comparer ALS et les baselines sur les mêmes lignes ; noter combien
  `coldStartStrategy="drop"` en retire. Évaluer aussi l'hybride sur toutes les lignes.
- **Tendances :** `min_votes` réglable (20 est trop élevé pour latest-small).
- **Démo 500 notes :** horodatages postérieurs au flux déjà lu, sinon le watermark peut les écarter.
- **Reprise :** `foreachBatch` peut rejouer un lot ; écriture idempotente par `batch_id`.
- **Kafka :** connecteur `spark-sql-kafka-0-10` (déjà installé dans l'image Docker).
- **Graphe :** utiliser aussi `aggregateMessages` (et Pregel si disponible dans la version
  installée ou en boucle itérative), puis ajouter le PageRank (train seul) aux variables
  du second modèle.

## État
- [x] Étape 0 : socle (à valider sur la machine avec Docker)
- [x] Étape 1 : SparkSQL (à valider sur les vraies données)
- [ ] Étape 2 : SparkML
- [ ] Étape 3 : Streaming
- [ ] Étape 4 : GraphFrames
- [ ] Étape 5 : démo et livrables

## Méthode
Pour chaque étape : résumer le contrat, lister les fichiers, implémenter, tester, noter les
décisions dans `docs/journal.md`, mettre à jour la section « État ».
