# Évaluation accélérée des détecteurs

24 h de trafic simulé (temps d'événement) passées dans le code de production des détecteurs, dans une base séparée.
Ne couvre pas Kafka, le nettoyage ni l'exécution en continu : ils sont vérifiés en direct.

1. Générer le trafic et la vérité terrain (`data/eval/`) :
```powershell
docker compose run --rm --no-deps --user root -v ./evaluation:/evaluation:ro archiver python /evaluation/generate_traffic.py
```
2. Créer la base de test (une seule fois) :
```powershell
docker exec timescaledb psql -U darkfleet -d postgres -c "CREATE DATABASE darkfleet_eval"
```
```powershell
foreach($f in '01-schema','03-vessels','04-gaps','05-encounters','06-anomalies'){ docker exec timescaledb psql -q -U darkfleet -d darkfleet_eval -f /docker-entrypoint-initdb.d/$f.sql }
```
3. Calculer les taux (environ 4 min quand toute la pile tourne) :
```powershell
$env:DB_PASSWORD = (Select-String -Path .env -Pattern '^DB_PASSWORD=(.+)$').Matches[0].Groups[1].Value; docker compose --profile tools run --rm --no-deps -e DB_PASSWORD -e DB_NAME=darkfleet_eval -v ./evaluation:/evaluation:ro -v ./data:/data:ro spark-tools /evaluation/score_detectors.py; Remove-Item Env:DB_PASSWORD
```
Le script vide sa base : il refuse toute base dont le nom ne finit pas par `_eval`.
Autre tirage : ajouter `-e EVAL_SEED=7` à l'étape 1.

## Trajectoires anormales et positions falsifiées

Même commande que l'étape 3 avec `/evaluation/score_anomalies.py`. Pour davantage d'anomalies, ajouter `-e EVAL_ODD_RATE=0.12` à l'étape 1.

Réentraîner le modèle sur le trafic réel déjà en base, puis le charger :
```powershell
$env:DB_PASSWORD = (Select-String -Path .env -Pattern '^DB_PASSWORD=(.+)$').Matches[0].Groups[1].Value; docker compose --profile tools run --rm --no-deps --user root -e DB_PASSWORD -e TRAIN_SOURCE=db -e MODEL_OUT=/models/forest.joblib -v ./spark/models:/models spark-tools ml/train_forest.py; Remove-Item Env:DB_PASSWORD
```
```powershell
docker compose restart spark-detect
```

## Détections pendant le test de charge

Compare les sauts de position enregistrés en continu au calcul hors ligne sur les mêmes positions. Attendu : 0 en trop, 0 manquant.
```powershell
$env:DB_PASSWORD = (Select-String -Path .env -Pattern '^DB_PASSWORD=(.+)$').Matches[0].Groups[1].Value; docker compose --profile tools run --rm --no-deps -e DB_PASSWORD -e DB_NAME=darkfleet_replay -v ./evaluation:/evaluation:ro spark-tools /evaluation/check_replay.py; Remove-Item Env:DB_PASSWORD
```
