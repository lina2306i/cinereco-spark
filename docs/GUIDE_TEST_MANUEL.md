# Guide de test manuel CinéReco (Windows, PowerShell)

Règle : une étape à la fois. Si une commande échoue, arrêtez-vous et gardez la sortie complète.

## 0. Préparation
1. Installer Docker Desktop (backend WSL2) et Git.
2. Mémoire : créer `%UserProfile%\.wslconfig` avec les deux lignes ci-dessous (machine de 16 Go),
   puis lancer `wsl --shutdown` et redémarrer Docker Desktop.
   ```
   [wsl2]
   memory=10GB
   ```
3. Décompresser le projet, puis :
   ```powershell
   cd "D:\Projects 26-27\CineReco\cinereco-spark"
   docker compose up -d --build
   docker compose ps
   docker compose exec spark-master spark-submit --version
   ```
- [ ] 5 services « running » (spark-master, 2 workers, jupyter, kafka)
- [ ] Spark 3.5.x
- [ ] http://localhost:8080 montre 2 workers « ALIVE »

## 1. SparkSQL
```powershell
docker compose exec spark-master python3 scripts/download_data.py small
docker compose exec spark-master spark-submit src/00_ingest_bronze.py --dataset small
docker compose exec spark-master spark-submit src/01_sparksql_cleaning.py --dataset small
docker compose exec spark-master python3 -m pytest tests/test_silver.py -q -p no:cacheprovider
```
- [ ] Bronze : environ 100 836 notes, 9 742 films, 3 683 tags
- [ ] `docs/metrics/exploration_small.json` : les 8 requêtes renvoient des lignes
- [ ] Découpage proche de 80 / 10 / 10 %
- [ ] `data/silver/small/ratings/` contient des dossiers `rating_year=...`
- [ ] `docs/metrics/explain_join_small.txt` : repérer BroadcastHashJoin ou SortMergeJoin
- [ ] 3 tests verts
- [ ] Notebook http://localhost:8888 (jeton `cinereco`) : les graphiques s'affichent, puis arrêter le noyau

## 2. SparkML
```powershell
docker compose exec spark-master spark-submit src/02_sparkml_als_coldstart.py --dataset small --quick
docker compose exec spark-master spark-submit src/05_demo.py --dataset small
docker compose exec spark-master python3 -m pytest tests/test_ml.py -q -p no:cacheprovider
```
Puis relancer la première commande **sans `--quick`** (18 essais, plus long).
- [ ] `docs/metrics/eval_small.json` : lire `rmse_memes_lignes`, `lignes_retirees_par_als`,
      `classement_test`, `demarrage_a_froid`, `criteres`
- [ ] `als_tuning_small.csv` et `.png` produits
- [ ] Modèles dans `models/small/`, `ecart_rechargement` < 0,000001
- [ ] La démo affiche deux profils et un nouvel utilisateur

Un test rouge dans `test_ml.py` peut être un vrai résultat. Ne pas modifier le critère.

## 3. Streaming (Kafka)
Toujours repartir d'un Kafka vide avant un nouveau test :
```powershell
docker compose rm -sfv kafka
docker compose up -d kafka
```
Terminal 1 (reste ouvert) :
```powershell
docker compose exec spark-master spark-submit src/03_spark_streaming.py --reset
```
Terminal 2 :
```powershell
docker compose exec spark-master spark-submit src/producer_ratings.py --restart --batch 500
docker compose exec spark-master spark-submit scripts/check_stream.py
docker compose exec spark-master spark-submit src/03_spark_streaming.py --show
docker compose exec spark-master spark-submit src/producer_ratings.py --batch 500
```
- [ ] Des lots `[tendances]` et `[recos]` s'affichent
- [ ] `envoyées=500 traitées=500 uniques=500` (attendre la fin des lots)
- [ ] Après le second envoi, `--show` change
- [ ] Test de panne : suivre `docs/streaming_recovery.md` (après avoir vidé Kafka) et coller la preuve

Pour arrêter le streaming et libérer les cœurs : `docker compose restart spark-master`.

## 4. Graphe
```powershell
docker compose exec spark-master spark-submit src/04_graph_analysis.py --dataset small
docker compose exec spark-master python3 -m pytest tests/test_graph.py -q -p no:cacheprovider
```
- [ ] `docs/graph_report.md` : top 20 PageRank plausible, plusieurs communautés, tableau x genres
- [ ] `composantes` = `composantes_pregel` dans `graph_small.json` (sinon augmenter les itérations et comprendre pourquoi)
- [ ] RMSE avec et sans PageRank noté

## 5. Volume 25M (après que tout passe sur small)
Remplacer `small` par `25m`. Prévoir beaucoup de disque, de mémoire et de temps ; non testé.

## Erreurs fréquentes
| Symptôme | Piste |
|---|---|
| `Initial job has not accepted any resources` | Un autre job ou notebook occupe les cœurs |
| `OutOfMemoryError` ou exécuteur perdu | Augmenter la mémoire WSL2, réduire la grille |
| `UnknownTopicOrPartition` ou offsets incohérents | Vider Kafka et relancer avec `--reset` |
| `Path does not exist` | Une étape précédente n'a pas été exécutée |

## Git (après chaque étape validée)
```powershell
git init
git add .
git status        # vérifier : aucune donnée ni modèle
git commit -m "Etape 1 validee"
```

## Écarts connus avec le cahier des charges (à traiter)
- Réglage ALS par boucle sur validation chronologique, pas `CrossValidator` ni `TrainValidationSplit` : à justifier ou adapter.
- Déséquilibre de classes et comptage de triangles non traités.
- Pas de tables d'agrégats dans la couche Gold.
- `05_demo.py` ne couvre que le ML : modules 1, 3 et 4 non intégrés, pas de `userId=123`, cold start par genres sans tags.
- Visualisations et enseignements métier incomplets ; explication des deux profils absente.
- Rapport (15 à 20 pages) et soutenance non faits.

## Preuves à garder pour le rapport
Captures de l'UI Spark, `eval_small.json`, courbe ALS, preuve de reprise, `graph_report.md`.
