Projet 2 : CinéReco (Moteur de recommandation de films)

# Cahier des Charges & Feuille de Route Opérationnelle## Projet Capstone Apache Spark : CinéReco (Moteur de Recommandation de Films)

---## 1. Description Générale & Architecture### 1.1 Objectif du Projet
L'objectif de ce projet est de concevoir, implémenter et évaluer un moteur de recommandation de films complet et à grande échelle. L'architecture s'appuie sur le framework **Apache Spark** et couvre le traitement par lots (Batch), le traitement en temps réel (Structured Streaming), l'apprentissage automatique (SparkML) et l'analyse de réseaux (GraphX/GraphFrames).### 1.2 Jeux de Données (MovieLens)* **Développement & Prototypage Local :** `MovieLens Small` / `100K` (`ratings.csv`, `movies.csv`, `tags.csv`).* **Production & Entraînement Final :** `MovieLens 25M` (`ml-25m.zip` : 25 millions de notes, 62 000 films, 162 000 utilisateurs, tag genome).### 1.3 Architecture des Données en Couches (Medallion Architecture)1. **Couche Bronze (Brute) :** Ingestion des fichiers CSV originaux avec un schéma explicite.2. **Couche Silver (Nettoyée) :** Traitement des types de données, suppression des incohérences, découpage chronologique et stockage en **Parquet partitionné**.3. **Couche Gold (Analytique) :** Tables d'agrégats, facteurs latents ALS, caractéristiques du Tag Genome et graphes de propriétés.4. **Couche Streaming / ML :** Modèles sauvegardés (`PipelineModel`), points de contrôle (`checkpoints`) et recommandations mises à jour en temps réel.

---## 2. Enchaînement des Étapes de Réalisation
[Étape 1: SparkSQL & Préparation]
│
▼
[Étape 2: SparkML - ALS & Cold Start]
│
▼
[Étape 3: Spark Streaming - Temps Réel]
│
▼
[Étape 4: GraphX - Analyse de Graphe]
│
▼
[Étape 5: Démonstration & Livrables]

---

### Étape 1 : Ingestion, Nettoyage et Exploration (SparkSQL)
- **Ingestion avec Schéma Explicite :** Utilisation de `StructType` et `StructField` pour charger les données sans inférence automatique du schéma.
- **Nettoyage des Données :**
  - Conversion des horodatages Unix en type Date/Time.
  - Extraction de l'année de sortie à partir du titre des films.
  - Éclatement des genres (`explode`).
- **Analyses SQL (Requêtes minimales attendues) :**
  1. Distribution globale des notes (moyenne, médiane, écart-type).
  2. Analyse de la longue traîne (popularité des films vs films peu notés).
  3. Biais des utilisateurs (identification des utilisateurs indulgents ou sévères).
  4. Top-N des films par genre et par décennie via des fonctions de fenêtre (`Window.partitionBy`).
  5. Évolution temporelle du volume d'évaluations.
- **Découpage Temporel :** Séparation des données en ensembles Entraînement / Validation / Test en utilisant les horodatages (afin de prévenir toute fuite d'information).
- **Sauvegarde :** Stockage du jeu Silver au format **Parquet partitionné**.

---

### Étape 2 : Moteur de Recommandation (SparkML)
- **Filtrage Collaboratif (ALS) :**
  - Implémentation de `pyspark.ml.recommendation.ALS`.
  - Optimisation des hyperparamètres (`rank`, `regParam`, `maxIter`) avec `CrossValidator` ou `TrainValidationSplit`.
  - Gestion des valeurs non définies grâce à `coldStartStrategy="drop"`.
- **Traitement du Démarrage à Froid (Cold-Start Strategy) :**
  - Pour les films peu ou pas notés : Exploitation des vecteurs du **Tag Genome**.
  - Calcul de similarités (Similarité Cosinus ou clustering **K-Means**) pour recommander par proximité de contenu.
- **Évaluation R rigoureuse :**
  - Évaluation sur les notes via **RMSE** (Root Mean Squared Error).
  - Évaluation du classement via des métriques comme `precision@k` et `NDCG@k` par rapport à une baseline basée sur la simple popularité.
- **Exportation :** Sauvegarde du modèle entraîné (`PipelineModel.save()`).

---

### Étape 3 : Traitement en Temps Réel (Spark Streaming)
- **Simulation de Flux :** Rejouer l'arrivée de nouvelles évaluations horodatées (source fichiers par micro-lots ou via Apache Kafka).
- **Calculs sur Fenêtres Glissantes :**
  - Calcul en temps réel des films "tendances du moment" sur des fenêtres temporelles glissantes avec **Watermark**.
- **Jointure Flux-Statique :**
  - Enrichissement du flux continu avec les facteurs latents du modèle ALS préalablement sauvegardé afin de mettre à jour les recommandations des utilisateurs actifs.
- **Tolérance aux Pannes :** Configuration explicite du répertoire de `checkpoint` pour garantir une reprise sans perte ni doublon.

---

### Étape 4 : Analyse de Réseau (GraphX / GraphFrames)
- **Construction du Graphe :**
  - Création d'un graphe biparti (Utilisateurs $\leftrightarrow$ Films) pondéré par la note attribuée.
  - Alternative : Graphe de films reliés par co-évaluation.
- **Algorithmes Appliqués :**
  - **PageRank :** Identification des films centraux ou les plus influents du réseau.
  - **Label Propagation / Connected Components :** Détection automatique de communautés de goûts.
- **Interprétation :** Comparaison des communautés détectées par le graphe avec les genres officiels des films.

---

## 3. Scénario de Démonstration Intégrée (Demo Pipeline)

La démonstration finale doit prouver le bon fonctionnement de la chaîne de traitement de bout en bout :

1. **Module 1 : Exploration & Analytics (SparkSQL)**
  - Exécution des requêtes SQL principales et affichage des visualisations (distribution des notes, top films par décennie).
2. **Module 2 : Recommandation Batch & Cold-Start (SparkML)**
  - Appel d'une fonction interactive : `recommander_films(userId=123, top_n=5)`.
  - Simulation d'un scénario Cold-Start : Sélection de genres/tags par un nouvel utilisateur $\rightarrow$ Génération immédiate de recommandations basées sur le contenu.
3. **Module 3 : Console Streaming (Spark Structured Streaming)**
  - Injection en direct d'un micro-lot de 500 nouvelles notes.
  - Affichage en temps réel de la mise à jour du classement "Top Tendances" et réajustement des recommandations.
4. **Module 4 : Cartographie du Réseau (GraphX)**
  - Restitution des résultats du PageRank et affichage des communautés de films identifiées.

---

## 4. Checklist des Livrables Attendus

- [ ] **Dépôt Git :** Code source structuré avec un fichier `README.md` détaillé pour reproduire tout le pipeline.
- [ ] **Rapport Final (15 à 20 pages) :** Documentation de la démarche, justification des choix techniques, analyse des métriques (RMSE, Precision@K) et interprétation des résultats du graphe.
- [ ] **Sauvegarde des Modèles :** Répertoire contenant les objets `PipelineModel` (ALS, K-Means).
- [ ] **Application Streaming :** Script opérationnel démontrant la tolérance aux pannes (checkpointing).
- [ ] **Soutenance Orale :** Présentation de 15 minutes suivie de 5 minutes de questions avec démonstration en direct.



---------------
---

### Prochaines étapes suggérées pour vous lancer :

1. **Création du dépôt Git :**
Créez votre dépôt et collez le contenu ci-dessus dans le fichier `README.md` à la racine pour avoir votre feuille de route sous la main.

* githup repo link : https://github.com/lina2306i/cinereco-spark.git

2. **Structure des dossiers recommandée :**
```text
cinereco-spark/
├── README.md
├── data/                  # Fichiers bruts (non commités sur Git)
│   ├── raw/
│   └── silver/            # Fichiers Parquet nettoyés
├── models/                # Sauvegarde des objets PipelineModel
├── notebooks/             # Exploration & prototypage
└── src/
    ├── 01_sparksql_cleaning.py
    ├── 02_sparkml_als_coldstart.py
    ├── 03_spark_streaming.py
    └── 04_graphx_analysis.py

```


3. **Première action de code :**
Téléchargez le petit jeu de données **MovieLens Small** (`100k` ou `latest-small`) pour commencer l'**Étape 1 (SparkSQL)** : définir les schémas explicites (`StructType`), nettoyer les colonnes et générer vos premiers fichiers au format Parquet.



N'hésitez pas à faire appel à moi dès que vous souhaitez écrire les premiers scripts PySpark ou bloquer sur une problématique spécifique !





------------------------------------------------------------------------------------------------
------------------------------------------------------------------------------------------------


------------------------
cahier de charge :: 
------------------------



PROJET CAPSTONE SPARK · CAHIER DES CHARGES

- 2 / 19 -

1. Présentation générale
1.1 Contexte et finalités
Ce projet a pour but de mettre en application, sur des données réelles et
volumineuses, l'ensemble des compétences acquises : analyse structurée avec
SparkSQL, apprentissage automatique avec SparkML, traitement de flux avec Spark
Streaming et analyse de graphes avec GraphX.
Chaque équipe choisit l'un des cinq projets décrits dans ce document. Chaque
projet part d'un problème concret, s'appuie sur un jeu de données public dont le
lien est fourni, et se décline en objectifs précis pour chacune des quatre
composantes de Spark. L'objectif n'est pas seulement de faire fonctionner des
algorithmes, mais de construire une chaîne de traitement complète, justifiée,
mesurée et reproductible, de l'ingestion de la donnée brute jusqu'à la restitution
des résultats.
1.2 Compétences visées
Composante Compétences évaluées
SparkSQL

DataFrames et Datasets, schémas explicites, jointures, fonctions de
fenêtre, agrégations avancées, formats colonnaires (Parquet),
partitionnement, lecture des plans d'exécution (explain), optimisation.

SparkML

Pipelines, transformers et estimators, ingénierie de variables, gestion du
déséquilibre de classes, sélection de modèle (CrossValidator,
TrainValidationSplit), métriques adaptées, sauvegarde et rechargement des
modèles.

Spark Streaming

Structured Streaming : sources et sinks, fenêtres temporelles, watermark,
agrégations avec état, checkpoint, tolérance aux pannes, application d'un
modèle sur un flux.

GraphX

Graphe de propriétés (sommets et arêtes), opérateurs structurels,
aggregateMessages, Pregel, algorithmes standards (PageRank, composantes
connexes, comptage de triangles, propagation d'étiquettes) et exploitation
de leurs résultats dans un modèle.

Transversal Architecture de données, qualité et nettoyage, reproductibilité, travail en

équipe avec Git, communication des résultats.

1.3 Exigence commune : le noyau minimal
Quel que soit le projet, le rendu doit démontrer l'usage effectif des quatre
composantes. Le noyau minimal exigé est le suivant :
■ SparkSQL : ingestion avec schéma explicite, nettoyage, au moins huit
requêtes analytiques commentées, stockage en Parquet partitionné.
■ SparkML : au moins un Pipeline complet, deux algorithmes comparés à une
baseline simple, une validation adaptée au problème (découpage temporel si
les données sont horodatées) et un modèle sauvegardé.
■ Spark Streaming : une application Structured Streaming avec fenêtres
temporelles, watermark et checkpoint, qui consomme un flux réel ou rejoué.
■ GraphX : un graphe construit à partir des données du projet, au moins deux
algorithmes appliqués et l'interprétation de leurs résultats.

PROJET CAPSTONE SPARK · CAHIER DES CHARGES

- 3 / 19 -

2. Cadre technique et méthodologique commun
2.1 Environnement
■ Apache Spark 3.x ou 4.x, en mode local pour la mise au point puis sur
cluster (Docker Compose, cluster pédagogique ou plateforme cloud) pour les
volumes complets.
■ Langages : PySpark pour SparkSQL, SparkML et Structured Streaming. La
partie graphe se code avec GraphFrames en Python.
■ Apache Kafka (ou une source fichiers rejouée) pour alimenter les
applications de streaming.
■ Git pour le code ; un README permettant à un tiers de reproduire l'ensemble
du pipeline.
2.2 Architecture de référence en couches
Couche Contenu Format et stockage
Brute (bronze) Données telles que reçues, sans
transformation, avec schéma explicite.

CSV, JSON ou Parquet d'origine ;
copie immuable

Nettoyée
(silver)

Types corrigés, valeurs aberrantes traitées,
doublons supprimés, jointures de référence.

Parquet partitionné (par date,
par zone, etc.)

Analytique
(gold)

Agrégats, tables de variables (features),
graphes prêts à l'emploi.

Parquet ; tables temporaires ou
persistantes

Modèles ML PipelineModel sauvegardés, paramètres et
métriques de chaque expérience.

Répertoires de modèles Spark ;
fichier de suivi des expériences

Temps réel Applications Structured Streaming, états et

points de reprise.

Kafka, Parquet, console ;
répertoire de checkpoint

2.3 Bonnes pratiques attendues
■ Définir les schémas explicitement plutôt que de se reposer sur l'inférence
automatique.
■ Contrôler le partitionnement (nombre de partitions, repartition ou
coalesce, éviter les petits fichiers) et utiliser cache ou persist de façon
justifiée.
■ Éviter collect et toPandas sur de gros volumes.
■ Découper les données en entraînement, validation et test selon la
chronologie lorsque les enregistrements sont horodatés, afin d'éviter toute
fuite d'information du futur vers le passé.
■ Fixer les graines aléatoires, versionner le code et consigner





----------------------------------------------



CinéReco : un moteur de recommandation de films

Thème Systèmes de recommandation, plateformes de contenu
Volume 25 millions de notes, 1 million d'applications de tags, 62 000 films, 162

000 utilisateurs

Contexte
Les plateformes de vidéo à la demande doivent aider chaque utilisateur à trouver,
parmi des dizaines de milliers de titres, ceux qui lui plairont. Le jeu de données
MovieLens, collecté et maintenu par le groupe de recherche GroupLens de
l'université du Minnesota, est une référence pour évaluer les algorithmes de
recommandation.
Problème à résoudre
Dans ce scénario, une plateforme constate que ses utilisateurs abandonnent la
navigation lorsqu'ils ne trouvent pas de contenu pertinent en quelques minutes.
Vous devez concevoir un moteur de recommandation qui (1) prédit les notes qu'un
utilisateur donnerait à des films qu'il n'a pas vus, (2) propose une liste
personnalisée de N films, (3) gère le démarrage à froid pour les films peu ou pas
notés et (4) réagit en continu aux nouvelles notes.
Données
Jeu de données Description, format et volume Lien

MovieLens 25M

Archive ml-25m.zip (environ 250
Mo) : notes, films, tags et «
tag genome » (15 millions de
scores de pertinence sur 1 129
tags). Fichiers CSV : ratings,
movies, tags, genome-scores,
genome-tags, links.

https://grouplens.org/datasets/movielens/25m/

Autres versions
MovieLens

Versions réduites (latest-small,
100K, 1M) pour le développement
local.

https://grouplens.org/datasets/movielens/

■ Mettre au point le code sur une version réduite, puis lancer l'entraînement
final sur la version 25M.
■ La version 25M ne contient pas de données démographiques : les utilisateurs
ne sont connus que par leur identifiant.
Objectifs
Objectif général. Livrer un moteur de recommandation évalué rigoureusement, avec
un mode batch (entraînement) et un mode flux (tendances et recommandations mises
à jour).
SPARKSQL
■ Explorer les données : distribution des notes, longue traîne de popularité,
biais des utilisateurs (indulgents ou sévères), évolution dans le temps.

PROJET CAPSTONE SPARK · CAHIER DES CHARGES

- 8 / 19 -

■ Extraire l'année depuis le titre, éclater les genres, calculer les meilleurs
films par genre et par décennie avec des fonctions de fenêtre, et exploiter
les tags.
■ Construire les jeux d'entraînement, de validation et de test par découpage
chronologique.
SPARKML
■ Entraîner un modèle de filtrage collaboratif ALS, régler rank, regParam et
maxIter par validation, et gérer correctement les utilisateurs et films
absents de l'entraînement (stratégie de démarrage à froid).
■ Évaluer par RMSE sur les notes, puis par des métriques de classement
(precision@k, NDCG@k) face à une baseline de popularité.
■ Traiter le démarrage à froid avec une approche par contenu : vecteurs du tag
genome, similarité cosinus ou clustering K-Means ; proposer une combinaison
hybride.
SPARK STREAMING
■ Simuler l'arrivée de nouvelles notes en rejouant les données horodatées.
■ Calculer par fenêtre glissante les films « tendance » (top-N) et la note
moyenne glissante avec un nombre minimal de votes.
■ Joindre le flux aux facteurs latents du modèle ALS (jointure flux-statique)
pour produire des recommandations actualisées pour les utilisateurs actifs.
GRAPHX
■ Construire un graphe biparti utilisateurs–films pondéré par la note, ou un
graphe de films reliés par co-notation.
■ Appliquer PageRank, composantes connexes et propagation d'étiquettes pour
détecter des communautés de goûts ; comparer ces communautés aux genres
officiels.
Livrables spécifiques
■ Rapport d'exploration (SQL) avec visualisations et enseignements pour le
métier.
■ Modèle ALS sauvegardé, tableau des réglages testés et courbe des métriques.
■ Fonction de démonstration recommande(utilisateur, N) accompagnée d'une
explication des résultats pour deux profils contrastés.
■ Application de streaming des tendances et des recommandations actualisées.
■ Étude comparative des communautés détectées par GraphX et des genres.
Critères de réussite
■ Le RMSE sur le jeu de test est inférieur à celui des baselines (moyenne
globale, moyenne par film).
■ La precision@10 dépasse celle d'une recommandation par simple popularité.
■ Le démarrage à froid est traité et son effet est mesuré.
Points de vigilance
■ Un découpage aléatoire des notes surestime la performance : privilégier un
découpage temporel.

PROJET CAPSTONE SPARK · CAHIER DES CHARGES

- 9 / 19 -

■ Les modèles de type ALS peuvent produire des valeurs non définies pour les
éléments inconnus à l'entraînement.
■ La génération de recommandations pour tous les utilisateurs est coûteuse en
mémoire : travailler sur des sous-ensembles lors de la mise au point.
■ Attention au biais de popularité, qui favorise toujours les mêmes films.