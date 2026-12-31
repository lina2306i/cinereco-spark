# Test de reprise

Pré-requis : étapes 1 et 2 exécutées.

Terminal 1 :
```bash
docker compose exec spark-master spark-submit src/03_spark_streaming.py --reset --per-trigger 20
```
Terminal 2 (envoi lent, environ 100 s) :
```bash
docker compose exec spark-master spark-submit src/producer_ratings.py --restart --batch 1000 --rate 10
```
Avec 20 messages par lot, le streaming est plus lent que le producteur. Attendre la fin de
l'envoi, puis tuer le conteneur pendant que des lots continuent de s'afficher :
```bash
docker compose kill spark-master
docker compose up -d
docker compose exec spark-master spark-submit src/03_spark_streaming.py --per-trigger 20
```
Quand les lots s'arrêtent, dans un autre terminal :
```bash
docker compose exec spark-master spark-submit scripts/check_stream.py
```
Attendu : `OK : ni perte ni doublon`.

## Limites
- Les facteurs ALS sont fixes : une nouvelle note ne les réentraîne pas, elle retire le film des propositions.
- Les utilisateurs inconnus du modèle ne reçoivent pas de recommandation ALS.
- Kafka n'a pas de volume : après `docker compose down`, relancer le streaming avec `--reset`.
- Sur des données historiques, les fenêtres d'une heure sont peu remplies (`--window`, `--min-votes`).

## Preuve (à remplir)
Sortie de `check_stream.py` :
