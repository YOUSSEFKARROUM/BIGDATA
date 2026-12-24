# Dark Fleet, golfe de Finlande

Projet du module Big Data (TP 8), ENSA Béni Mellal, 5e année, décembre 2026.
Réalisé par Youssef Ait Karroum, Chafiq Boulghallat et Saad-eddine El Jarida. Encadrante : Imane Chakour.

Détection temps réel des navires « sombres » (balise AIS coupée, rencontres en mer, trajectoires anormales)
dans le golfe de Finlande, sur le trafic AIS réel. Kafka + Spark Structured Streaming + TimescaleDB + carte web.

![Tableau de bord](rapport/figures/tableau_de_bord.png)

Le rapport et la vidéo de présentation sont remis séparément. Journal de bord : [rapport/journal.md](rapport/journal.md).

## Architecture

```
Digitraffic ───MQTT──────► live-producer ─┐
                                         ├─► Kafka ais.raw (6 partitions, clé MMSI) ─┬─► archiver ─► Parquet (data/raw)
simulateur (source=sim) ─────────────────┘   Kafka ais.static (compacté)            │
                                                                                     ▼
                                    Spark Structured Streaming : spark-clean (micro-lots de 10 s)
                                    contrôle qualité → valeurs sentinelles → pavillon, H3, port le plus proche
                                         │                                  │
                                         ▼                                  ▼
                              TimescaleDB/PostGIS                    Kafka ais.clean ──► spark-detect : état par navire
                              positions, etl_quality,             coupures de balise (minuteur 15 min)
                              vessels, gaps,  ◄─────────────────────  rencontres en mer (jointure flux-flux, H3)
                              encounters,                              positions impossibles (règle)
                              anomaly_events                           trajectoires (Isolation Forest)
                                         │
                                         ▼
                    API FastAPI ─► carte web (port 8000)      Grafana (supervision)
```

## Démarrage

Prérequis : Docker Desktop, une connexion Internet, et de préférence 16 Go de mémoire (la machine utilisée pour le projet).

1. Copier `.env.example` en `.env`, puis y choisir trois mots de passe locaux. Le flux réel ne demande aucune clé.
   ```powershell
   Copy-Item .env.example .env
   ```
2. Toute la pile :
   ```powershell
   docker compose up -d --build
   ```
3. Le trafic réel (Digitraffic) :
   ```powershell
   docker compose --profile live up -d live-producer
   ```
   et, pour des scénarios connus (vérité terrain), le simulateur, marqué `source = sim` :
   ```powershell
   docker compose --profile sim up -d simulator
   ```

Après un arrêt de Docker, Spark peut repartir avant Kafka et la base, et ne plus rien traiter. Relancer dans cet ordre :
```powershell
docker compose --profile live up -d
```
```powershell
docker restart spark-worker spark-clean spark-detect
```

## Données

Source: [Fintraffic / digitraffic.fi](https://www.digitraffic.fi/en/), license [CC 4.0 BY](https://creativecommons.org/licenses/by/4.0/).
Données filtrées sur la zone `59.0,22.5,60.8,30.3`, nettoyées et enrichies par ce projet. Classe A seulement ;
les navires de pêche sont retirés par le fournisseur. Les verdicts sont des signaux statistiques, pas des accusations.
Trait de côte : GSHHG (LGPL), découpé une fois par `web/scripts/build_coast.py` ; la carte ne charge rien d'Internet.

## Interfaces (accessibles seulement depuis cette machine)

| Interface | Adresse |
|---|---|
| **Tableau de bord** (carte en direct, signaux, trajets rejouables) | http://localhost:8000 |
| Grafana (carte et supervision) | http://localhost:3000 |
| Kafka UI (topics, lag) | http://localhost:8080 |
| Spark master | http://localhost:8081 |
| Spark : ingestion (spark-clean) | http://localhost:4040 |
| Spark : détecteurs (spark-detect) | http://localhost:4041 |
| PostgreSQL | `localhost:5432`, base `darkfleet` |

Grafana ne relit pas toujours un tableau de bord modifié sous Windows : `docker restart grafana`.

## Tests

Producer, archiver, simulateur, replay (81 tests) :
```powershell
docker compose run --rm --no-deps --user root -v ./tests:/app/tests -v ./pytest.ini:/app/pytest.ini archiver sh -c "pip install -q pytest; cd /app && python -m pytest -q -p no:cacheprovider"
```

API du tableau de bord (30 tests) :
```powershell
docker run --rm -v "${PWD}/api:/app" -w /app -e PYTHONPATH=/app -e PYTHONDONTWRITEBYTECODE=1 python:3.12-slim sh -c "pip install -q -r requirements.txt pytest httpx && python -m pytest -q -p no:cacheprovider tests"
```

Page web (17 tests) :
```powershell
npm --prefix web ci; npm --prefix web test
```

Règles Spark (environ 4 min ; les tests SQL sont ignorés sans mot de passe) :
```powershell
docker compose --profile tools run --rm --no-deps spark-tools -m pytest -q
```

SQL du registre et des détecteurs contre la vraie base (transactions annulées) :
```powershell
$pw = (Select-String -Path .env -Pattern '^DB_PASSWORD=(.+)$').Matches[0].Groups[1].Value; docker compose --profile tools run --rm --no-deps -e DB_PASSWORD=$pw spark-tools -m pytest -q tests/test_registry_sql.py tests/test_gap_sql.py tests/test_encounter_sql.py tests/test_anomaly_sql.py
```

Taux de détection sur 24 h de trafic simulé : voir [evaluation/README.md](evaluation/README.md).

## Test de charge

Rejoue le trafic réel archivé de x1 à x50 et mesure toute la chaîne (environ 10 min). Le direct est mis en
pause pour l'affichage, sans perte : les messages attendent dans Kafka. Fermer les programmes lourds avant.
```powershell
$env:PYTHONUTF8 = "1"; python evaluation/load_test.py --label apres
```
Puis tracer les courbes dans `rapport/figures/` :
```powershell
$env:PYTHONUTF8 = "1"; python evaluation/plot_load.py avant apres --saturation saturation
```
Résultats : délai de nettoyage d'environ 11 s jusqu'à 704 positions/s ; une rafale de 80 000 positions est
absorbée à 492 positions/s par le détecteur le plus lent, soit environ 20 fois le trafic réel.
Vérification des détections : [evaluation/README.md](evaluation/README.md).

## Choix techniques

| Choix | Raison |
|---|---|
| Kafka en mode KRaft | Plus de Zookeeper : un conteneur en moins, démarrage plus simple |
| Clé de message = MMSI | Ordre garanti par navire (indispensable pour détecter les coupures) |
| Une tâche Spark par navire, triée par date, avant d'écrire dans `ais.clean` | La clé ne suffit pas : plusieurs tâches publiant en parallèle perdent l'ordre |
| `ais.static` compacté | Kafka ne garde que la dernière fiche de chaque navire |
| Offsets validés après écriture Parquet | Garantie « au moins une fois » : aucune perte |
| Cercle de fausses positions cherché par RANSAC dans l'API | Résiste aux positions qui ne sont pas sur le cercle ; calculé seulement quand on ouvre un signal |
| Champ `source` (live, replay, sim) | Données réelles et synthétiques jamais confondues |
| Nettoyage dans Spark, une règle = une expression nommée | Rejets comptés par règle et par micro-lot (`etl_quality`) |
| Table tampon + `INSERT … ON CONFLICT DO NOTHING` | Écriture idempotente : un lot retraité après une panne ne crée pas de doublon |
| Cellules H3 (résolutions 7 et 9) | Agrégation spatiale et recherche de voisins en O(n) (jours 4 à 7) |
| Expressions Spark construites une seule fois | −3 s par micro-lot (voir journal) |
| TimescaleDB (hypertable + compression) | Séries temporelles et requêtes géographiques (PostGIS) en SQL |
| Compte Grafana en lecture seule | Le tableau de bord ne peut pas modifier les données |
| Registre des navires : comparaison avec la fiche connue, en SQL dans la transaction | Changements d'identité détectés sans état Spark à maintenir ; idempotent |
| Valeur absente = « inconnue », jamais « effacée » | Les navires de classe B envoient nom et type dans deux messages séparés |
| Détecteurs dans une application Spark séparée (`spark-detect`) | Un détecteur peut être modifié et relancé sans interrompre l'ingestion |
| État par navire + minuteur en temps d'événement (`applyInPandasWithState`, RocksDB) | Détecte un silence, donc l'*absence* de message, ce qu'une simple agrégation ne sait pas faire |
| Logique d'état en Python pur (`gaps.step`) | Testée sans Spark, en quelques millisecondes |
| Rencontres par jointure flux-flux sur cellules H3 voisines | On ne compare que les navires proches, au lieu de toutes les paires |
| Qualification de chaque coupure selon la couverture (voisins entendus, coupures simultanées) | Une panne de réception n'est pas une flotte qui éteint ses balises |
