# Journal de bord (sert à la section « Problèmes rencontrés » du rapport)

## J1 (2026-12-21) : ingestion

| Problème | Cause | Solution |
|---|---|---|
| `docker` ne répond pas | Docker Desktop n'était pas lancé | Démarrage de Docker Desktop avant `docker compose up` |
| Téléchargement de Kafka UI échoué | Délai TLS dépassé vers ghcr.io (réseau) | Nouvelle tentative, l'image est passée |
| `ModuleNotFoundError: darkfleet` dans le test de fumée | Script lancé hors de `/app`, package absent du chemin Python | `PYTHONPATH=/app` dans l'image Docker |

**Relecture critique de fin de jalon : défauts trouvés et corrigés**

1. **Boucle de redémarrage avec une clé invalide** : le producer plantait, Docker le relançait sans fin, ce qui sollicitait aisstream en continu. Correction : exception dédiée `SubscriptionRejected`, code de sortie 2 et `restart: on-failure:3`.
2. **« Message poison » dans l'archiver** : un seul enregistrement mal typé faisait échouer la conversion Arrow à chaque redémarrage, ce qui bloquait tout l'archivage. Correction : on écarte la ligne fautive, on la journalise et on continue.
3. **File d'envoi Kafka pleine** : la deuxième tentative pouvait lever une exception non gérée. Correction : le message est compté comme perdu (`dropped_buffer_full`) et le service continue.
4. **Échecs de livraison Kafka invisibles** : ils n'apparaissaient que dans les logs. Ils sont maintenant comptés dans les statistiques.
5. **Trop de petits fichiers Parquet** (un par minute) : flush toutes les 5 min ou tous les 20 000 enregistrements.
6. **Données de test mélangées aux vraies** : la pile et `data/raw` sont réinitialisés après le test de fumée.

Tests : 33 tests unitaires et un test de bout en bout réussi (122 messages : 120 publiés, 2 rejetés comme prévu, archivés en Parquet puis relus).

## J2 (2026-12-21) : nettoyage, enrichissement, stockage, carte

**Livré** : job Spark Structured Streaming (`ais.raw` → règles qualité → pavillon, cellules H3, port le plus proche → TimescaleDB + topic `ais.clean`), cluster Spark (master + worker), TimescaleDB/PostGIS, Grafana (carte live et supervision), simulateur de trafic (`source = sim`).

| Problème | Cause | Solution |
|---|---|---|
| Pas de clé aisstream pour tester | Clé non encore créée | Simulateur de trafic au format aisstream, données marquées `source = sim` |
| `No module named 'pyspark'` dans l'image Spark | Notre `PYTHONPATH` écrasait celui de Spark | `PYTHONPATH` complet : code + `pyspark` + `py4j` de Spark |
| `SparkContext should be created first` à l'import | `pandas_udf("string")` analyse le type texte via une session Spark | Type explicite `StringType()` |
| Test de distance au port en échec | Le **test** était faux : le point était au sud de Tanger Med (commentaire « au nord ») et M'diq en est plus proche | Test de la formule elle-même (0,5° = 30 NM) + test du port le plus proche |
| Panneaux Grafana vides | Le navigateur était masqué : Grafana ne dessine pas les panneaux hors écran | Vérification de l'API de la source de données, puis affichage du navigateur |
| Fond de carte « API KEY REQUIRED » | Le fond CARTO par défaut de Grafana exige une clé | Fond OpenStreetMap |
| Modification du tableau de bord non prise en compte | Changement de fichier non détecté sur un montage Windows | Redémarrage de Grafana |

**Relecture critique de fin de jalon : défauts trouvés et corrigés**

1. **Micro-lots plus longs que le déclencheur** (12 à 13 s pour 10 s) : les lots s'enchaînaient et la latence augmentait. Le chronométrage par étape a montré ~3,3 s par lot passés à **reconstruire les expressions Spark** (centaines d'appels Python → JVM pour 16 ports et 90 pavillons). Correction : expressions construites une seule fois (`lru_cache`) et `withColumns` (une seule projection). Résultat : lots de **6 à 7 s**, latence de bout en bout **5,5 s en médiane et 7 s au p95** (contre 14 à 20 s).
2. **Téléportation dans le simulateur** : un cargo en fin de trajet revenait au départ avec le même MMSI, un saut que les détecteurs des jours 4 et 9 auraient pris pour une coupure ou du spoofing. Correction : un nouveau navire (nouveau MMSI) entre dans la zone. Un test de non-régression simule 6 h et vérifie qu'aucun navire ne dépasse 40 nœuds.
3. **Simulateur sans tests** : 4 tests ajoutés (zone, téléportation, format aisstream, injection des défauts).
4. **Mot de passe Grafana en dur dans le SQL** : déplacé dans `.env`, transmis à `psql` par variable.
5. **Doublons non comptés dans le lot** : le compteur `duplicates` = valides − insérés couvre maintenant les doublons du lot et ceux déjà en base.
6. **Secrets trop largement partagés** : chaque conteneur ne reçoit que ses propres variables (le producer n'a plus le mot de passe de la base). Tous les ports sont limités à `127.0.0.1`.
7. **Clé primaire fragile sur `etl_quality`** : `(batch_id, ts)` n'empêchait pas les doublons au retraitement, et les numéros de lot repartent de 0 si le checkpoint est effacé. Remplacée par un identifiant auto-incrémenté.

**Limites connues, assumées**
- `ais.clean` peut contenir un doublon si un lot est retraité après une panne (garantie « au moins une fois »). Les détecteurs devront ignorer une position dont l'horodatage n'est pas plus récent que la précédente. La base, elle, reste sans doublon grâce à `ON CONFLICT`.
- Coût fixe d'environ 6 s par micro-lot, quel que soit le volume (47 messages en 6 s, 410 en 9,4 s) : le débit augmente bien avec le volume. À mesurer au jour 10.

Tests : 37 tests côté producer, 24 tests Spark, vérification de bout en bout (3 458 positions, 60 navires, taux de rejet de 1 %, conforme aux 2 % de défauts injectés dont une partie, valeurs manquantes, est corrigée et non rejetée).
## J3 (2026-12-21) : registre des navires et cohérence d'identité

**Livré** : deuxième requête de streaming dans l'application Spark (`ais.static` → registre `vessels`) ; classement des navires en catégories (codes UIT-R M.1371) ; contrôles de cohérence (MID hors plage UIT, dimensions absurdes, numéro IMO invalide) ; historique des **changements d'identité** (même MMSI, autre nom, type, indicatif ou IMO), indicateur classique de la « flotte fantôme » ; navires fantômes dans le simulateur ; carte avec les navires suspects en rouge.

| Problème | Cause | Solution |
|---|---|---|
| Fixture `spark` introuvable dans le nouveau fichier de tests | Fixture définie dans `test_cleaning.py` | `conftest.py` partagé |
| Base déjà initialisée : `03-vessels.sql` non exécuté | Les scripts d'initialisation ne tournent qu'à la création du volume | Script idempotent (`IF NOT EXISTS`) appliqué à la main une fois, et exécuté automatiquement sur une base neuve |

**Relecture critique de fin de jalon : défauts trouvés et corrigés**

1. **Comptage par catégorie trompeur** : il comptait les fiches des 24 dernières heures (180 navires, dont deux flottes disparues) au lieu des navires présents. Corrigé : navires vus dans les 30 dernières minutes.
2. **Fausses alertes « navire sans fiche statique »** : un navire tout juste arrivé n'a pas encore diffusé sa fiche (toutes les 6 min). Corrigé : seuls les navires présents depuis plus de 15 min sont comptés.
3. **Logique SQL du registre non testée** : c'est le cœur de la détection. `merge()` est séparé de l'écriture Spark et couvert par 5 tests d'intégration contre PostgreSQL, chacun dans une transaction annulée (changement compté une fois même si plusieurs champs changent, valeur absente de classe B qui n'efface rien, message en retard ignoré, retraitement idempotent).

**Limites connues, assumées**
- Si un navire diffuse plusieurs fiches dans le même micro-lot de 30 s, seule la plus récente est comparée : les identités intermédiaires ne sont pas comptées. C'est négligeable en temps réel (une fiche toutes les 6 min), mais cela sous-estimera les changements lors du replay accéléré (jour 10).
- **Constat pour le jour 4** : redémarrer le simulateur (ou perdre le flux aisstream) fait « disparaître » d'un coup tous les navires. Le détecteur de coupures devra reconnaître une disparition simultanée et massive comme une **panne de réception**, pas comme 60 navires sombres. C'est le rôle de la carte de couverture prévue dans le plan.

Tests : 39 côté producer, 50 côté Spark (dont 5 d'intégration SQL). De bout en bout : 2 navires fantômes simulés → 2 changements d'identité détectés (nom et indicatif), affichés dans Grafana.
## J4 (2026-12-21) : coupures de balise (détecteur [2])

**Livré** : une deuxième application Spark (`spark-detect`, `jobs/detect.py`) lit `ais.clean` et maintient **un état par navire** (`applyInPandasWithState`, état stocké dans RocksDB, checkpoint). Un **minuteur en temps d'événement** se déclenche quand un navire se tait plus de 15 min. Seuls comptent les navires en route (> 1 nœud), hors mouillage, à plus de 2 NM d'un port et à plus de 5 NM du bord de la zone suivie. Chaque coupure est écrite dans `gaps` : « en_cours » à la disparition, « terminee » à la réapparition, avec durée, distance parcourue en silence et vitesse implicite.

**Le point clé : distinguer un navire sombre d'une panne de réception.** Chaque coupure est qualifiée en SQL (PostGIS), en tenant compte de la couverture du récepteur :

| Verdict | Règle |
|---|---|
| `panne_reception` | ≥ 3 navires (et ≥ 25 % des navires actifs) se taisent à ±3 min les uns des autres dans un rayon de 40 NM |
| `couverture_inconnue` | aucun autre navire entendu à moins de 20 NM pendant le silence : peut-être hors de portée, on ne conclut pas |
| `suspecte` | les voisins continuent d'être entendus, seul ce navire se tait |

La qualification est recalculée pour les coupures voisines dans le temps : une panne dont les disparitions arrivent sur deux micro-lots est reconnue au second.

**Vérité terrain** : le simulateur coupe la balise de cargos en route pendant 20 à 45 min et journalise chaque coupure. Les voies de transit commencent et finissent désormais hors de la zone, comme dans la réalité.

**Mesure** (simulateur, 60 navires, 0,6 coupure par cargo et par heure, 7 coupures arrivées à maturité) :

| | Résultat |
|---|---|
| Coupures simulées classées `suspecte` | 5 / 7 |
| Masquées par une panne simultanée | 2 / 7 (début < 2 min après le redémarrage du simulateur) |
| Faux positifs (`suspecte` sans coupure simulée) | 0 |
| Disparition massive au redémarrage du simulateur (45 navires) | 45 / 45 classées `panne_reception` |
| Historique rejoué au démarrage du détecteur (redémarrages des jours 2 et 3) | 89 / 89 classées `panne_reception` |
| Durée mesurée / réelle | 22 / 22, 28 / 28, 23 / 23 min ; vitesse implicite = vitesse avant la coupure |
| Délai de détection | ≈ 18 min après la dernière position (15 min de seuil + 2 min de retard toléré + déclencheur de 30 s) |

| Problème | Cause | Solution |
|---|---|---|
| `function make_interval(mins => double precision) does not exist` | Seuil en minutes passé comme flottant ; les tests SQL passaient un entier | `%(gap)s * interval '1 minute'` ; le test utilise maintenant un flottant |
| `spark-clean` redémarrait en boucle sans aucun log (code 0) | En déplaçant `read_topic` et `run_until_stopped` vers `runtime.py`, j'ai supprimé `if __name__ == "__main__": main()` | Ligne rétablie, plus `tests/test_jobs.py`, qui vérifie le point d'entrée de chaque application |
| Les cargos du simulateur « disparaissaient » en pleine mer en fin de trajet | Dernier point des voies à 29 NM du bord | Voies prolongées hors de la zone, et règle du bord (5 NM) dans le détecteur |

**Relecture critique de fin de jalon : défauts trouvés et corrigés**

1. **Carte des coupures illisible** : les marqueurs étaient minuscules et verts. La taille et la couleur n'étaient pas sous la clé `style` de la couche Geomap, et Grafana les ignorait. Corrigé : triangles rouges pour les suspectes, gris pour les pannes.
2. **Tableau noyé** sous les pannes de l'ancienne flotte, dont les minutes de silence croissaient sans fin. Corrigé : les suspectes s'affichent en premier, et un navire jamais revenu passe « sans_retour » après 6 h.
3. **Deux bugs qu'un test aurait dû attraper** (le flottant, le point d'entrée) : les deux tests de régression sont ajoutés.

**Limites connues, assumées**
- **Masquage** : une vraie coupure qui commence au même moment et au même endroit qu'une panne de réception est classée comme panne (2 cas sur 7 ici). C'est le prix d'une règle qui privilégie peu de fausses alertes. Piste d'amélioration : à la réapparition, signaler un navire qui revient bien après les autres membres de la « panne ».
- **Un seul watermark pour toutes les sources** : un replay (jour 10) avec des horodatages anciens serait ignoré comme « en retard ». Il faudra un topic, une application ou un décalage des horodatages dédiés au replay.
- **Échantillon** : 7 coupures ne suffisent pas à calculer des taux fiables. Le test de charge et le replay (jour 10) donneront une mesure sur plusieurs centaines de coupures.
- **Latence** : avec trois requêtes de streaming sur 4 cœurs, la latence de bout en bout en régime stable est de 7 à 9 s en médiane et de 10 à 13 s au p95. La mesure de 3,3 s du jour 3 avait été faite juste après un redémarrage, pas en régime stable. C'est négligeable face au seuil de 15 min ; à optimiser au jour 10 si nécessaire.

Tests : 42 côté producer, 76 côté Spark (dont 11 d'intégration SQL et 17 sur la logique d'état).
## J6-J7 (2026-12-21 et 22) : rencontres en mer (détecteur [3])

**Livré** : deuxième requête dans `spark-detect`. Une **jointure flux-flux** compare les positions lentes (≤ 3 nœuds, à plus de 3 NM d'un port) entre elles : deux navires à moins de 0,5 NM, à ±3 min. La clé H3 (cellule de résolution 7 et ses 6 voisines) évite de comparer toutes les paires. Le SQL regroupe ensuite les observations en épisodes et les qualifie :

| Verdict | Règle |
|---|---|
| `transbordement_sombre` | rencontre pendant laquelle, ou autour de laquelle, l'un des deux coupe sa balise (croisement avec le détecteur [2]) |
| `transbordement_suspect` | au moins 30 min côte à côte en mer |
| `peche_en_paire` | deux navires de pêche (croisement avec le registre du jour 3) : normal |
| `rencontre_breve` | moins de 30 min |

Le détecteur de coupures surveille désormais aussi les navires immobiles à plus de 10 NM d'un port : sans cela, un pétrolier qui coupe sa balise pendant un transfert était ignoré.

**Mesure hors ligne** (`evaluation/`) : 2 tirages de 24 h simulées, 60 navires et 8 paires de pétroliers, passés dans le code de production des détecteurs.

| | Tirage 42 | Tirage 7 | Total |
|---|---|---|---|
| Rencontres, balises allumées → `transbordement_suspect` | 41 / 41 | 39 / 39 | 80 / 80 |
| Rencontres, une balise coupée → `transbordement_sombre` | 37 / 37 | 39 / 39 | 76 / 76 |
| Fausses alertes de rencontre | 0 | 0 | 0 |
| Écart de durée, médiane / max | 1,5 / 3,3 min | 1,5 / 3,0 min | |
| Coupures en transit → `suspecte` | 70 / 74 | 49 / 54 | 119 / 128 |
| Coupures suspectes sans cause simulée | 0 | 0 | 0 |

Les 9 coupures manquées ont toutes été vérifiées : hors de la zone ou à moins de 5 NM de son bord, où le détecteur s'abstient volontairement. Dans la zone surveillée : 119 / 119.

**À lire avec prudence** : le simulateur et le détecteur ont été conçus avec les mêmes hypothèses. Ces taux montrent que le code fait ce qui est spécifié ; ils ne prédisent pas la performance sur du trafic réel. L'évaluation ne contient pas de cas limites (rencontres de 25 à 35 min, navire en panne à la dérive, remorquage) et ne passe ni par Kafka, ni par le nettoyage, ni par le mode continu.

**Vérification en direct** (2026-12-22, toute la chaîne Kafka → Spark → base) : 3 rendez-vous simulés vers 13 h 03 UTC, 3 verdicts corrects. SIM TANKER 062A/B, balises allumées : `transbordement_suspect` dès que l'épisode a atteint 30 min. SIM TANKER 060A/B et 061A/B, balise de B coupée : `transbordement_sombre`. Les deux coupures correspondantes sont aussi classées `suspecte`. Échantillon trop petit pour en tirer un taux ; le plan prévoyait 5 cas vérifiés à la main, 3 l'ont été.

| Problème | Cause | Solution |
|---|---|---|
| Docker Desktop ne démarrait plus après un arrêt brutal du PC | Sockets vides laissés dans `%LOCALAPPDATA%\Docker\run`, impossibles à supprimer | Dossier `run` renommé ; volumes intacts. Ne pas utiliser « Reset to factory defaults », qui efface les volumes |
| Longue `INTERNAL_ERROR` dans les logs à chaque lot, sans effet | Spark lit `a.mmsi < b.mmsi` comme une contrainte de watermark | Condition écrite `sign(b.mmsi - a.mmsi) = 1` |

**Relecture critique de fin de jalon : défauts trouvés et corrigés**

1. **Rencontres fusionnées** : dans un lot de rattrapage couvrant des heures, deux rencontres de la même paire formaient un seul épisode. Corrigé : découpage en sessions (10 min sans observation).
2. **Doublon après clôture** : un lot retraité après la clôture d'un épisode en créait un second. Corrigé : la fusion se fait sur le recouvrement temporel, même pour un épisode clos.
3. **Fausse alerte au mouillage** : deux navires ancrés près de Gibraltar, 24 min côte à côte, allaient devenir « suspects ». Vu sur Grafana, pas dans l'évaluation. Corrigé : les navires au mouillage à moins de 10 NM d'un port sont écartés.
4. **Vérité terrain faussée** : deux paires simulées pouvaient partager un point de rendez-vous. Corrigé : un lieu par paire.
5. **Clôture coûteuse** : elle parcourait 2 jours de positions toutes les 30 s. Corrigé : 1 heure, 2,7 ms.

**Limites connues, assumées**
- **Seuil de 30 min** : raccourci pour la démonstration (`ENCOUNTER_MIN_MINUTES`). Global Fishing Watch retient 2 h ; il faudra y revenir sur données réelles.
- **Mémoire** : avec la pile complète, il restait 0,3 Go de RAM libre sur la machine de 16 Go et les lots de `spark-detect` prenaient 30 à 60 s au lieu de 10 à 20 s. Fermer les navigateurs et `kafka-ui` avant la démonstration.
- **Durée d'une rencontre sombre** : elle s'arrête à la dernière position commune (0 et 3 min affichées en direct pour des transferts de 38 et 59 min). C'est la durée observée, pas celle du transfert.
- **Balise coupée avant l'approche** : si l'un des deux navires est déjà silencieux en arrivant, la rencontre est invisible ; seule la coupure est signalée.

Tests : 46 côté producer, 96 côté Spark (dont 18 d'intégration SQL).
## J8-9 (2026-12-22) : golfe de Finlande, positions impossibles, Isolation Forest

**Changement de source et de zone.** aisstream.io n'accepte plus de comptes et ferme le 31 décembre 2026. Le projet passe de Gibraltar (données simulées) au golfe de Finlande, avec le trafic **réel** de Digitraffic : MQTT, sans clé, licence CC BY 4.0 (« Source: Fintraffic / digitraffic.fi, license CC 4.0 BY »). Seuls le producer, la liste des ports et la zone ont changé : Kafka a isolé le reste de la chaîne. Limites de la source : classe A seulement, navires de pêche retirés.

**Livré** : règle des sauts de position (plus de 60 nœuds et au moins 1 NM), Isolation Forest sur 7 caractéristiques de fenêtres de 30 min, verdicts (`mmsi_partage`, `brouillage_gps_probable`, `positions_incoherentes`, `trajectoire_anormale`…), panneaux Grafana.

**Modèle** : 303 fenêtres réelles de 70 navires (environ 70 min de trafic). Seuil : quantile 97 % des scores hors échantillon, validation croisée par navire.

**Mesure hors ligne**, 2 tirages simulés de 24 h jamais utilisés pour régler (graines 46 et 47) :

| | Tirage 46 | Tirage 47 | Total |
|---|---|---|---|
| Cercles → `trajectoire_anormale` | 18 / 18 | 14 / 16 | 32 / 34 |
| Zigzags → `trajectoire_anormale` | 23 / 24 | 16 / 16 | 39 / 40 |
| Positions falsifiées (clone, décalage, figée), tous verdicts | 47 / 48 | 42 / 42 | 89 / 90 |
| Rencontres, balises allumées / coupée | 8 / 8 et 8 / 8 | 8 / 8 et 8 / 8 | 32 / 32 |
| Coupures en transit → `suspecte` | 64 / 65 | 62 / 70 | 126 / 135 |
| Trajectoires signalées sans anomalie simulée | 55 | 49 | 104 en 3 259 h-navire, toutes des navires de pêche |

Sur le tirage 47, 8 coupures ne sont pas signalées : 6 hors de la zone ou à moins de 5 NM du bord (abstention voulue), 1 classée `couverture_inconnue`, 1 vraiment manquée. Celle du tirage 46 n'a pas été examinée.

**À lire avec prudence**
- Les anomalies sont simulées par nous : ces taux montrent que le code fait ce qui est spécifié, pas sa performance sur de vraies fraudes.
- Le quantile a été choisi en regardant un tirage simulé (graine 7), puis vérifié sur d'autres.
- Un seuil à 97 % signale par construction environ 3 % des fenêtres ordinaires ; il faut 2 fenêtres pour une alerte, sinon `a_surveiller`.
- La pêche ressemble à une trajectoire anormale. Digitraffic retire ces navires, donc le direct n'en souffre pas, mais une autre source en souffrirait.
- 70 min d'un seul après-midi, c'est peu : réentraîner après plusieurs jours.

**Défauts révélés par le trafic réel et corrigés** (aucun n'apparaissait en simulation)

| Fausse alerte | Cause | Correction |
|---|---|---|
| Pilotes à quai, remorqueurs au travail | Navires de service côte à côte, c'est leur travail | Verdict `navire_de_service` |
| Cargos ancrés à 500-900 m | Zone d'attente, pas un transfert | Verdict `navires_voisins` au-delà de 300 m |
| Bacs du port de Kasnäs | Port absent de la liste | Port ajouté |
| 5 coupures commencées juste avant 16 h 16 | Notre connexion Internet est tombée 10 min | Le silence ne compte que pendant que le flux arrive |
| ECON LEPTON, ALARA : 28 min de silence au même endroit | Zone d'ombre radio entre Kronstadt et Saint-Pétersbourg | Réception des autres navires en route mesurée à 5 NM (0,28 et 0,07) |
| CS PRIDE, TAYMEN | Navires à l'arrêt au large | Verdict plus faible `silence_a_l_arret` |

**Autres défauts corrigés**
1. **Seuil aveugle** : avec le quantile 99,5 % sur 303 fenêtres, le seuil dépendait d'un seul navire et 60 des 63 cercles et zigzags passaient inaperçus. Quantile 97 %, et l'entraînement refuse un seuil qui repose sur moins de 5 fenêtres.
2. **Simulateur irréaliste** : les pétroliers « bord à bord » étaient à 180 m ou plus. Mesuré sur de vrais navires : 19 à 38 m. Simulateur corrigé.
3. **Conteneurs de test joints par erreur** : `docker compose run spark-master` répond aussi au nom `spark-master`, et `spark-detect` s'est connecté au mauvais. Service séparé `spark-tools`.
4. **Plantage d'un lot** quand un navire produisait un saut et une fenêtre en même temps (valeurs vides converties en NaN).

**Cas réels à montrer** (des signaux, pas des accusations)
- **RATNIK**, remorqueur près de Vyborg : positions sautant de plusieurs milles à des vitesses impossibles, à plusieurs reprises.
- **MAINA et AURUM**, deux cargos à 35 m l'un de l'autre pendant plus d'une heure, à 17 NM de tout port de notre liste, l'un « ancré », l'autre « amarré ». Compatible avec un transfert en mer ; peut être tout à fait légal.

**Limites connues** : lots de 30 à 130 s quand la machine est chargée (déclencheur : 30 s), à traiter au J10. Une coupure Internet coupe un épisode de rencontre en deux.

Tests : 64 côté producer, 145 côté Spark.

## J10 (2026-12-22) : replay et test de charge

**Livré** : `replay_producer.py` rejoue le trafic réel archivé (Parquet) à vitesse réglable, sur des topics, une base et des checkpoints séparés. `evaluation/load_test.py` enchaîne la mesure et rend ensuite les jobs au direct. `evaluation/plot_load.py` trace les courbes, `evaluation/check_replay.py` vérifie les détections.

**Mesure** : environ 93 000 messages en 5 min (75 s par palier), les mêmes avant et après. Délai médian entre l'envoi d'une position et la fin de son traitement :

| Vitesse | Positions/s | Nettoyage | Coupures | Rencontres | Anomalies |
|---|---|---|---|---|---|
| x10 | 160 | 15 → 11 s | 73 → 38 s | 134 → 54 s | 63 → 46 s |
| x25 | 400 | 14 → 10 s | 81 → 48 s | 134 → 54 s | 63 → 40 s |
| x50 | 704 | 16 → 11 s | 95 → 56 s | 120 → 61 s | 59 → 36 s |

Le palier x1 (30 → 15 s pour le nettoyage) est faussé par le démarrage de Spark : ne pas le comparer aux autres. Tableau complet et courbes : `rapport/figures/`.

**Saturation** : rafale de 79 649 positions en 15 à 20 s (x400), tout est absorbé sans perte. Débit pendant l'absorption : nettoyage 1 344 positions/s, anomalies 838, coupures 611, **rencontres 492** (le maillon le plus lent). Le trafic réel de la zone est d'environ 20 positions/s, soit une marge d'environ 20 fois.

**Ce qui a accéléré la chaîne**
1. Conversions pandas (`to_dict`, `asdict`) : 9 à 13 ms par navire et par lot, plus que la détection. Remplacées par une lecture par colonnes : 4 à 5 fois plus rapide (100 navires : 0,63 → 0,12 s pour les anomalies, 0,50 → 0,13 s pour les coupures).
2. Nettoyage : 2 tâches au lieu de 6 pour des lots d'une centaine de messages.

**Défauts trouvés et corrigés**

| Défaut | Comment il a été vu | Correction |
|---|---|---|
| **Ordre perdu dans `ais.clean`** : 48,8 % des positions en retard sur une plus récente du même navire à x400, 19,3 % sur le topic du direct. RATNIK : 74 sauts enregistrés au lieu de 24 | Comparaison des détections du replay au calcul hors ligne | Une seule tâche Spark par navire, triée par date. Après correction : 26 sauts sur 26 à x400, 27 sur 27 à x50, 65 sur 65 en direct |
| **Archiveur muet** : toutes les positions rejetées depuis le passage à la Finlande (champ `valid` absent) | Préparation du replay | Champ retiré, alerte au-delà de 5 % de rejets, positions relues depuis Kafka et réarchivées |
| Import oublié dans le code optimisé, invisible pour les tests | Micro-mesure avant la mise en service | Test des fonctions à état sur plusieurs lots |

**La leçon sur l'ordre** : la clé MMSI garantit l'ordre *dans une partition Kafka*, pas celui *d'écriture par Spark*. La déduplication sur (navire, date) dispersait les positions d'un navire entre plusieurs tâches qui publient en parallèle. Aucun test de débit ne l'aurait montré : la chaîne était rapide, mais fausse.

**À lire avec prudence**
- Une seule mesure par version, sur un portable partagé avec d'autres programmes : retenir les ordres de grandeur.
- Une seule machine : la montée en charge par ajout de workers n'est pas démontrée.
- Seuls les sauts ont été comparés un à un au calcul hors ligne ; coupures, rencontres et trajectoires, seulement en nombre par verdict.
- Le délai des détecteurs reste de 35 à 60 s, avec un déclencheur de 30 s. C'est suffisant pour des événements qui durent 15 à 30 min.
- Avec trois suites de tests en parallèle, un test Spark a échoué une fois, puis réussi seul et avec son groupe : surcharge probable, cause exacte non établie.

Tests : 81 côté producer, 151 côté Spark.

## J11 (2026-12-22) : tableau de bord final

**Section 1 livrée : la liste des signaux** (http://localhost:8000). Style « carte marine », magenta réservé aux mises en garde. Onglets : tous, coupures, rencontres, positions. Une API FastAPI en lecture seule (compte PostgreSQL `grafana`) sert aussi la page ; un seul conteneur, environ 55 Mo. Structure des onglets reprise de 21st.dev (`@olewandowski1/activity-4`).

**Choix**
- Seuls les verdicts retenus par les détecteurs sont montrés ; les cas faibles restent dans Grafana.
- La période se compte depuis la dernière position reçue : la page reste lisible quand la collecte est arrêtée.

**Défauts trouvés et corrigés**

| Défaut | Comment il a été vu | Correction |
|---|---|---|
| Collecte arrêtée environ 2 h (Docker fermé) : la page annonçait « balise muette depuis 2 h 35 » pour un navire écouté 40 min | Même navire affiché 21 min, puis 2 h 35, après la reprise | Durée limitée au temps où le flux arrivait ; la page écrit alors « pendant nos 40 min d'écoute » |
| Au redémarrage de Docker, Spark est reparti avant Kafka et la base, et ne traitait plus rien | Aucune nouvelle position en base | `docker compose --profile live up -d`, puis redémarrage de `spark-worker`, `spark-clean` et `spark-detect` |

**À lire avec prudence** : l'arrêt laisse un trou d'environ 2 h dans les données. Les tests de l'API simulent les lignes SQL ; les requêtes ont été vérifiées à la main sur la vraie base.

**Section 2 livrée : la carte.** Navires en direct, trajets rejouables, fond de carte local (aucun appel à Internet), cadre gradué. Structure du composant de carte reprise de 21st.dev (`@mapcn`).

**Section 3 livrée : l'explication.** Chaque fiche donne le fait, les mesures avec leur seuil, et ce qu'il ne faut pas en conclure.

**Découverte** : les fausses positions de RATNIK dessinent un cercle de 5,4 km de rayon, centré sur 60,476° N, 27,955° E. Même cercle sur trois périodes de la journée ; aucun autre sur 399 navires testés. Un tour en 4 min environ, soit 270 nœuds. C'est la forme connue d'un leurrage GPS ; l'origine reste inconnue.

| Défaut | Comment il a été vu | Correction |
|---|---|---|
| Le code de fond de MapLibre n'était pas embarqué dans la version de production | Vérification du paquet construit | Adresse du worker donnée explicitement |
| Noms de ports et de navires superposés | Captures à 375, 768 et 1280 px | Placement qui évite les autres étiquettes |
| Rayon du cercle non revérifié après ajustement | Relecture | Bornes contrôlées une seconde fois |
| **Rejeu du trajet figé 8 secondes** : la page entière était redessinée à chaque image | Première prise de la vidéo : le trajet ne bougeait pas | Instant du rejeu lu seulement par le trajet et le curseur ; un test compte les redessins |

Tests : 30 pour l'API, 17 pour la page.

## J12-13 (2026-12-22) : rapport et vidéo

**Rapport** : PDF construit par `rapport/source/build_report.py`, dans l'identité du tableau de bord.
**Vidéo** : 13 min, vraie application filmée pendant l'usage, voix de synthèse Windows (hors ligne), sous-titres.

**À lire avec prudence** : les chiffres du rapport sont ceux du 22 décembre à 22 h 54 UTC ; la carte, elle, continue d'avancer. La répartition du travail reste à compléter.
