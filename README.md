# CloudOpt

**Plateforme Big Data de surveillance prédictive et d'optimisation des ressources cloud.**

[![quality](https://github.com/Mohamed-Saifeddine/CloudOpt/actions/workflows/quality.yml/badge.svg)](https://github.com/Mohamed-Saifeddine/CloudOpt/actions/workflows/quality.yml)

CloudOpt traite le **Alibaba Cluster Trace 2018** : 4 034 machines d'un datacenter de production,
une mesure toutes les 10 secondes pendant 8 jours, soit **247 millions de lignes**. La plateforme
transforme ces mesures brutes en informations utiles à la décision :

- un **lakehouse Bronze → Silver → Gold** (Delta Lake sur MinIO), dont chaque couche est contrôlée ;
- une **porte qualité** (Great Expectations et contrats de données) qui bloque le pipeline en cas
  d'erreur critique ;
- des **tableaux de bord de capacité** (Grafana, Superset et un site web interactif) ;
- un **modèle prédictif** qui annonce, **cinq minutes à l'avance**, qu'une machine va atteindre 80 %
  de CPU (Spark MLlib, suivi et registre MLflow) ;
- un **service temps réel** qui applique ce modèle au flux des mesures (Kafka et Spark Structured
  Streaming) et publie des alertes ;
- une **orchestration** Airflow et une **intégration continue** GitHub Actions.

Projet du module *Processus décisionnel BigData*, EMSI, année universitaire 2026-2027.

![Site CloudOpt, page Temps réel](reports/screenshots/web_live_light.png)

---

## Sommaire

1. [Contexte et objectifs](#1-contexte-et-objectifs)
2. [Les données](#2-les-données)
3. [Résultats](#3-résultats)
4. [Architecture](#4-architecture)
5. [Technologies](#5-technologies)
6. [Les couches de données](#6-les-couches-de-données)
7. [Le modèle de prédiction](#7-le-modèle-de-prédiction)
8. [Le temps réel](#8-le-temps-réel)
9. [L'orchestration](#9-lorchestration)
10. [La visualisation](#10-la-visualisation)
11. [Structure du dépôt](#11-structure-du-dépôt)
12. [Installation et démarrage](#12-installation-et-démarrage)
13. [Exécuter le pipeline](#13-exécuter-le-pipeline)
14. [Interfaces](#14-interfaces)
15. [Tests et intégration continue](#15-tests-et-intégration-continue)
16. [Dépannage](#16-dépannage)
17. [Documentation](#17-documentation)

---

## 1. Contexte et objectifs

Dans un datacenter, une machine saturée en CPU ralentit tous les services qu'elle héberge. Quand la
surcharge est constatée, il est déjà trop tard pour déplacer la charge. Le projet répond à deux
questions de décision :

| Question | Réponse apportée par CloudOpt |
|---|---|
| **Capacité** : où et quand le parc est-il sous tension ? | agrégats horaires, profil journalier, classement des machines et des domaines de panne, dans Grafana, Superset et le site |
| **Anticipation** : quelle machine va saturer dans les prochaines minutes ? | un modèle qui calcule, toutes les 10 s et pour chaque machine, la probabilité que le CPU atteigne 80 % dans les 5 minutes, avec une alerte par épisode |

Les contraintes du projet :

- traiter le jeu complet (247 M lignes) sur un seul poste, dans Docker avec 12 Go de mémoire ;
- ne jamais imputer ni supprimer de donnée sans le tracer : chaque couche recompte la précédente ;
- éviter toute fuite d'information du futur vers le modèle ;
- montrer que le modèle fonctionne en temps réel, avec exactement les mêmes calculs qu'à
  l'entraînement.

---

## 2. Les données

Source : [Alibaba Cluster Trace v2018](https://github.com/alibaba/clusterdata/tree/master/cluster-trace-v2018).
Deux tables sont utilisées. Le téléchargement vérifie les sommes SHA-256 publiées par Alibaba.

**`machine_usage`** (9 Go de CSV, 246 934 820 lignes) : une mesure par machine toutes les 10 secondes.

| Colonne | Contenu |
|---|---|
| `machine_id` | identifiant anonymisé (`m_1455`) |
| `time_stamp` | secondes depuis le début de la trace (0 à 691 200, soit 8 jours) |
| `cpu_util_percent`, `mem_util_percent` | utilisation CPU et mémoire, en % |
| `mem_gps`, `mkpi` | bande passante mémoire et indicateur de cache (souvent absents les jours 6 et 7) |
| `net_in`, `net_out` | trafic réseau normalisé |
| `disk_io_percent` | utilisation disque, en % (valeurs invalides -1 et 101 présentes) |

**`machine_meta`** (17 592 événements, 4 034 machines) : domaines de panne (`failure_domain_1`,
`failure_domain_2`), nombre de cœurs, taille mémoire et statut de chaque machine.

Le trace ne contient aucune donnée personnelle : les machines sont anonymisées et les temps sont
relatifs. Les dates affichées par les tableaux de bord partent donc du 1970-01-01 (jour 0).

---

## 3. Résultats

| | Valeur |
|---|---|
| Lignes ingérées (Bronze) | 246 934 820 |
| Lignes Silver | 246 934 814 (6 lignes retirées : CPU hors de 0-100 ou absent) |
| Valeurs de disque invalides mises à NULL et signalées | 297 568 |
| Porte qualité Silver | réussie : 44 règles, 0 échec critique, 1 avertissement documenté |
| Table de features Gold | 246 934 814 lignes, 39 features, cible à 5 minutes |
| Modèle en production | GBT (200 itérations), tour r2, alias MLflow `champion` (version 2) |
| F1 / PR-AUC sur le jour de test (jamais vu) | **0,793 / 0,877**, contre 0,708 / 0,535 pour la meilleure règle (CPU ≥ 70 %) |
| Seuil d'exploitation | 0,938 : 1,99 fausse alerte par machine-heure en validation, contre 4,35 au seuil F1 |
| Streaming : parité avec le batch | exacte, écart 0 sur 373 287 lignes |
| Streaming : latence Kafka → résultat | environ 7 s ; un micro-batch de 10 s est traité en 3 à 5 s |
| Run Airflow complet (Silver → PostgreSQL) | réussi en 1 h 03 |

Le rapport complet (architecture, chaque phase, problèmes rencontrés et corrections, résultats et
captures) est dans [`output/pdf/cloudopt_rapport_complet.pdf`](output/pdf/cloudopt_rapport_complet.pdf).

---

## 4. Architecture

```mermaid
flowchart LR
    subgraph Batch["Batch, orchestré par Airflow"]
        RAW[Trace Alibaba<br/>CSV 2018] --> BRONZE[Bronze<br/>Delta brut]
        BRONZE --> SILVER[Silver<br/>nettoyé, typé]
        SILVER --> QUALITY{Porte qualité<br/>Great Expectations}
        QUALITY --> GOLD[Gold<br/>agrégats + features]
        GOLD --> PG[(PostgreSQL<br/>schéma gold)]
        GOLD --> ML[MLlib + MLflow<br/>modèle champion]
    end
    subgraph Live["Temps réel"]
        REPLAY[Machines<br/>rejeu de la trace] --> KAFKA[[Kafka<br/>machine-usage]]
        KAFKA --> SPARK[Spark Structured Streaming<br/>features Gold + modèle]
        SPARK --> LIVE[(PostgreSQL<br/>schéma live)]
        SPARK --> ALERTS[[Kafka<br/>overload-alerts]]
    end
    ML -. alias champion .-> SPARK
    PG --> VIZ[Grafana · Superset · site CloudOpt]
    LIVE --> VIZ
```

C'est une **architecture Lambda** : une couche batch pour l'historique et l'entraînement, une couche
temps réel pour la prédiction. Les deux partagent le même modèle et le même code de features.

| Principe | Mise en œuvre |
|---|---|
| Lakehouse | tables Delta Lake sur MinIO (S3) : transactions, historique des versions, relecture d'une version passée |
| Un seul moteur | la même image Spark sert au notebook, au batch, aux tâches Airflow et au streaming |
| Parité entraînement / production | le streaming appelle la fonction qui construit Gold : les features vues en production sont celles de l'entraînement |
| Pas de fuite du futur | découpage par jour (train 0-5, validation 6, test 7) ; les colonnes `future_*` et `will_*` sont interdites comme features |
| Traçabilité | chaque écriture Delta note les versions lues ; chaque étape écrit un rapport JSON dans `reports/` |
| Mémoire maîtrisée | traitement par jour et par lots de machines, sans cache, avec un résultat identique à un seul passage (testé) |

---

## 5. Technologies

| Domaine | Outils |
|---|---|
| Traitement | PySpark 4.2, Delta Lake 4.5, Spark Structured Streaming |
| Stockage | MinIO (compatible S3), PostgreSQL 17 |
| Qualité des données | Great Expectations 1.25, contrats YAML |
| Machine learning | Spark MLlib (régression logistique, forêt aléatoire, GBT), MLflow 3.18 |
| Flux | Apache Kafka 4.4 (KRaft), Kafka UI, Kafka Connect + Debezium |
| Orchestration | Apache Airflow 3.4 (DockerOperator) |
| Visualisation | Grafana 13, Superset 6, site React 19 + FastAPI |
| Infrastructure | Docker Compose (18 services, profils `batch`, `stream`, `viz`) |
| Qualité du code | pytest, ruff, GitHub Actions |

Les versions exactes et les raisons de chaque choix sont dans [`docs/infrastructure.md`](docs/infrastructure.md).

---

## 6. Les couches de données

### Bronze : la donnée brute, tracée

`src/pipelines/bronze_ingest.py` écrit les CSV en Delta **sans rien filtrer ni corriger**, et ajoute
des colonnes de lignage : `_ingested_at`, `_source`, `_source_file`, `_ingest_run_id` et
`_corrupt_record` (la ligne brute quand elle ne respecte pas le schéma).

### Silver : la donnée nettoyée

`src/pipelines/03_build_silver.py` lit une version figée de Bronze et applique les règles fixées
pendant l'exploration :

- **Retrait** des seules lignes inexploitables : sans machine, sans horodatage, ou avec un CPU ou
  une mémoire absents ou hors de 0-100 %. Il y en a 6 sur 247 M.
- **Aucune imputation** : un disque invalide passe à NULL avec l'indicateur `disk_io_was_invalid` ;
  `mem_gps_is_missing` et `mkpi_is_missing` signalent les valeurs absentes.
- **Continuité temporelle** : `gap_seconds`, `is_regular_interval`, `continuity_break` et
  `continuity_segment_id`, pour que les fenêtres de calcul ne traversent pas une coupure.
- **Contrôle** : le script s'arrête si Bronze moins les lignes retirées ne donne pas Silver.

### Porte qualité

`src/pipelines/03b_check_silver_quality.py` valide Silver avec Great Expectations, sans le modifier.

| Niveau | Règles | Effet d'un échec |
|---|---|---|
| Critique | colonnes du contrat ; identifiants et mesures non NULL ; CPU, mémoire et disque entre 0 et 100 ; couple (machine, temps) unique ; temps dans la trace | code de sortie 1 : Gold n'est pas construit, le DAG Airflow s'arrête |
| Avertissement | règles générées depuis les contrats `contracts/*.yaml` | signalé dans le rapport et les Data Docs |

Pour les 247 M lignes, Spark calcule un profil exact (le nombre de violations de chaque règle, jour
par jour) que Great Expectations valide : faire passer toutes les lignes dans Great Expectations
tuait la JVM. Le seul avertissement concerne 127 événements de statut postérieurs à la fin de la
trace, réels et conservés.

### Gold : les tables de décision et de features

`src/pipelines/04_build_gold.py` produit trois tables Delta, puis vérifie que chaque ligne Silver
est comptée.

| Table | Grain | Usage |
|---|---|---|
| `fact_usage_hourly` | machine × heure (733 196 lignes) | moyennes, maxima, p95 exacts, taux de surcharge, couverture ; chargée dans PostgreSQL |
| `usage_cube` | 7 grains : global, domaine, heure du jour, domaine × heure, jour, machine, machine × heure | tableaux de bord ; chargée dans PostgreSQL |
| `overload_features` | une ligne par mesure (246 934 814) | entraînement et évaluation du modèle |

Les **39 features** de `overload_features` sont calculées par machine et par segment de continuité,
en ne regardant que le passé :

| Groupe | Features |
|---|---|
| CPU instantané et retards | `cpu_util_percent`, `cpu_lag_10s`, `cpu_lag_1m`, `cpu_lag_5m`, `cpu_delta_5m` |
| CPU sur fenêtres glissantes | moyenne, maximum et écart type sur 1, 5, 10 et 30 minutes |
| Mémoire, réseau, disque | valeurs instantanées ; mémoire moyenne et maximum sur 5 et 30 min ; réseau et disque sur 5 min |
| Qualité de l'historique | `history_coverage_rate`, indicateurs de valeurs absentes ou invalides, ruptures de continuité |
| Machine | nombre de cœurs, mémoire, domaines de panne, statut |

La **cible** `will_cpu_overload_next_5m` vaut 1 si le CPU atteint 80 % dans les 5 minutes suivantes.
Une ligne n'est **éligible** que si son historique de 30 minutes et ses 5 minutes de futur sont
couverts à au moins 90 %.

`src/pipelines/04b_load_gold_postgres.py` copie les tables analytiques dans PostgreSQL : écriture
dans une table de travail, échange en une transaction, puis recomptage.

---

## 7. Le modèle de prédiction

**Protocole** (détails dans [`docs/ml.md`](docs/ml.md)) :

1. Les modèles sont ajustés sur un **échantillon aléatoire du train** (jours 0 à 5) : 0,5 % pour la
   baseline, 2 % (3,1 M lignes) pour le tour r2.
2. Le **déséquilibre** (environ 3 % de surcharges) est corrigé par des poids de classe. Le
   pré-traitement (médiane, encodage one-hot) est ajusté sur le train seulement.
3. Le **seuil** de chaque modèle est choisi sur la validation entière (jour 6, 32 M lignes), au
   meilleur F1.
4. Le **test** (jour 7) n'est lu qu'une fois, au seuil figé, pour le modèle retenu et la meilleure
   règle.
5. **Promotion** : `05c_promote_champion.py` ne donne l'alias `champion` à un nouveau modèle que s'il
   bat le champion actuel en validation. L'ancien reste accessible sous `previous_champion`.

**Candidats comparés sur la validation** (jour 6) :

| Candidat | F1 | PR-AUC | Fausses alertes / machine-heure |
|---|---:|---:|---:|
| **GBT lent, 200 itérations (r2, champion)** | **0,536** | **0,541** | 4,35 |
| GBT profond (r2) | 0,530 | 0,535 | 4,02 |
| GBT (baseline) | 0,528 | 0,530 | 4,40 |
| Forêt aléatoire profonde (r2) | 0,521 | 0,519 | 5,15 |
| Régression logistique (r2) | 0,452 | 0,384 | 7,49 |
| Règle CPU ≥ 70 % | 0,415 | 0,187 | 4,97 |
| Règle CPU max 5 min ≥ 75 % | 0,390 | 0,186 | 13,87 |

**Évaluation finale sur le test** (jour 7) : F1 0,793 et PR-AUC 0,877 pour le champion, contre 0,708
et 0,535 pour la règle CPU ≥ 70 %. Le jour 7 compte 7,8 % de surcharges contre 2,4 % le jour 6 : à
seuil égal, la précision y est plus haute. On compare donc le modèle et la règle sur le même jour.

**Seuil d'exploitation** : le seuil 0,90 maximise le F1 mais laisse 4,35 fausses alertes par
machine-heure. `05d_operating_threshold.py` choisit, sur la validation, le seuil le plus bas qui tient
un budget de 2 fausses alertes : **0,938**. Le F1 ne bouge presque pas (0,534) et les fausses alertes
sont divisées par deux.

Les features les plus utiles au champion sont le maximum de CPU sur 30 minutes (32 %) et sur
10 minutes (19 %), puis l'écart type du CPU sur 30 minutes.

---

## 8. Le temps réel

```
06b rejeu (machines) → Kafka cloudopt.machine-usage → 06c Spark Structured Streaming
      → PostgreSQL live.predictions, live.alerts, live.stream_batches, live.kafka_progress
      → Kafka cloudopt.overload-alerts
```

- **Rejeu** : la trace étant historique, `06b_replay_to_kafka.py` renvoie le jour de test dans Kafka,
  dans l'ordre du temps et à une vitesse réglable. Chaque message a pour clé sa machine, ce qui garde
  les mesures d'une machine dans l'ordre, dans une même partition.
- **Traitement** : toutes les 10 s, `06c_stream_predict.py` lit les nouvelles mesures, ajoute les
  30 dernières minutes de chaque machine (un état conservé sur disque entre deux batches), calcule les
  features avec le code de Gold, applique le modèle `champion` chargé depuis MLflow et écrit les
  résultats.
- **Préchauffage** : une machine dont l'historique est couvert à moins de 90 % est notée mais jamais
  alertée, comme à l'entraînement.
- **Une alerte par épisode** : une alerte ne s'ouvre que si la dernière prédiction positive de la
  machine date de plus de 5 minutes.
- **Reprise sans doublon** : les positions Kafka sont dans le checkpoint de Spark, et un batch rejoué
  après une panne supprime d'abord ses propres lignes.
- **Contrôle** : `06d_evaluate_stream.py` compare le streaming au batch (parité exacte), mesure la
  précision et le rappel face au futur réel, et la latence.

Pourquoi Spark plutôt que Flink ou Kafka Streams : le modèle est un modèle MLlib et les features sont
du code Spark. Avec Spark Structured Streaming, le même code sert au batch et au flux, sans
réécriture, et une latence de quelques secondes suffit largement pour une prévision à 5 minutes.

---

## 9. L'orchestration

Le DAG `cloudopt_pipeline` (`airflow/dags/cloudopt_pipeline.py`) enchaîne les étapes :

```
bronze_ingest → build_silver → check_silver_quality → build_gold → load_gold_postgres
  → prepare_training_sample → train_compare_models → evaluate_test → promote_champion
```

- Chaque tâche est un **DockerOperator** qui lance un conteneur de l'image Spark avec le dépôt monté :
  c'est le même code qu'à la main, sans installer Spark dans Airflow.
- **Une tâche à la fois** : chaque job Spark prend 6 Go sur les 12 de Docker.
- **Porte qualité** : si `check_silver_quality` échoue, rien en aval ne s'exécute.
- **Étapes activables** au déclenchement (`run_bronze`, `run_silver`, `run_quality`, `run_gold`,
  `run_load_postgres`, `run_ml`, `run_promotion`) : une étape désactivée est marquée « skipped » et
  la suite continue.
- **Reprises** : les scripts sont idempotents (`04 --resume`, candidats déjà entraînés sautés,
  `05b --if-needed`), avec une nouvelle tentative automatique.

---

## 10. La visualisation

| Outil | Contenu |
|---|---|
| **Site CloudOpt** (http://localhost:8090) | **Accueil** ; **Analyse Gold** interactive (filtres, filtrage croisé entre tous les visuels, carte de chaleur jour × heure, détail d'une machine) ; **Temps réel** (chaîne animée, débit, retard de Spark, latence, précision et rappel glissants, suivi d'une machine) ; **Modèle** (explorateur du seuil avec curseur) ; **Pipeline** ; thème clair ou sombre |
| Grafana « CloudOpt Gold » | charge et surcharge heure par heure, profil journalier, domaines de panne, détail d'une machine |
| Grafana « CloudOpt Live » | prédictions, alertes, latence et performance en direct |
| Superset `cloudopt-gold` | 16 graphiques analytiques sur les tables Gold |

| Analyse Gold interactive | Explorateur du seuil d'alerte |
|---|---|
| ![Analyse Gold](reports/screenshots/web_gold_interactive_light.png) | ![Modèle](reports/screenshots/web_model_threshold_light.png) |

| Grafana Live | Superset |
|---|---|
| ![Grafana Live](reports/screenshots/grafana_live.png) | ![Superset](reports/screenshots/superset_gold.png) |

---

## 11. Structure du dépôt

```
cloudopt/
├── src/
│   ├── cloudopt/            # logique métier : bronze, silver, quality, gold, streaming, postgres, spark
│   ├── ml/                  # features, entraînement, évaluation, tours, histogrammes de scores
│   └── pipelines/           # un script exécutable par étape (bronze_ingest, 03 à 06d)
├── airflow/dags/            # DAG cloudopt_pipeline
├── webapp/                  # site CloudOpt : api/ (FastAPI) et frontend/ (React + Vite)
├── config/modeling.yaml     # cible, features autorisées et interdites, modèles, tours, MLflow
├── contracts/               # contrats de données YAML (Silver, Gold)
├── gx/                      # suites et checkpoints Great Expectations
├── docker/                  # configuration des services (Spark, PostgreSQL, Grafana, Superset…)
├── notebooks/               # exploration des données
├── tests/                   # tests pytest sur données synthétiques
├── scripts/                 # téléchargement du trace, MinIO, contrôles, captures
├── reports/                 # rapports JSON de chaque étape, captures, générateur du PDF
├── docs/                    # documentation détaillée par sujet
├── output/pdf/              # rapport complet du projet
├── docker-compose.yml
└── Dockerfile               # image Spark : Java 21, PySpark, Delta, S3A, JDBC, Kafka
```

---

## 12. Installation et démarrage

### Prérequis

- **Docker Desktop avec 12 Go de mémoire et au moins 4 processeurs** (Settings → Resources).
- Environ 60 Go d'espace disque pour le trace et le lakehouse.
- Python 3.12 et Java 21 pour lancer les tests en local (facultatif).

### Configuration

```bash
git clone https://github.com/Mohamed-Saifeddine/CloudOpt.git
cd CloudOpt
cp .env.example .env
```

Changer ensuite les mots de passe dans `.env`. Les variables principales :

| Variable | Rôle |
|---|---|
| `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` | compte MinIO, aussi utilisé par Spark (S3A) |
| `POSTGRES_ADMIN_PASSWORD`, `*_DB_PASSWORD` | un compte PostgreSQL par service |
| `NOTEBOOK_SPARK_MASTER`, `NOTEBOOK_SPARK_DRIVER_MEMORY` | ressources de Spark (`local[4]` et `6g` avec Docker à 12 Go) |
| `AIRFLOW_ADMIN_*`, `GRAFANA_ADMIN_*`, `SUPERSET_ADMIN_*` | comptes des interfaces |
| `*_PORT` | ports publiés sur la machine (voir [Interfaces](#14-interfaces)) |

### Lancer la plateforme

```bash
docker compose up -d                                  # cœur : MinIO, PostgreSQL, MLflow, JupyterLab + Spark
docker compose --profile viz up -d                    # + Grafana, Superset, site CloudOpt
docker compose --profile stream up -d kafka kafka-ui  # + Kafka pour le temps réel
docker compose --profile batch up -d airflow-apiserver airflow-scheduler airflow-dag-processor
./scripts/check_services.sh                           # chaque interface répond-elle ?
```

Le premier lancement construit les images locales (10 à 15 minutes).

### Récupérer les données

```bash
python scripts/download_alibaba_trace.py --extract    # 1,7 Go compressés, sommes SHA-256 vérifiées
```

---

## 13. Exécuter le pipeline

Chaque étape se lance dans le conteneur `notebook` (préfixe `docker compose exec notebook`) et écrit
un rapport dans `reports/`. Durées mesurées avec Spark `local[4]` et 6 Go.

| # | Étape | Commande | Durée |
|---|---|---|---|
| 1 | Bronze | `python src/pipelines/bronze_ingest.py` | lecture des 9 Go de CSV |
| 2 | Silver | `python src/pipelines/03_build_silver.py` | ~5 min |
| 3 | Qualité | `python src/pipelines/03b_check_silver_quality.py` | ~2 min |
| 4 | Gold | `python src/pipelines/04_build_gold.py` (`--resume` après un arrêt) | ~55 min |
| 5 | PostgreSQL | `python src/pipelines/04b_load_gold_postgres.py` | < 1 min |
| 6 | Échantillon | `python src/pipelines/05a_prepare_training_sample.py --round r2` | ~1 min |
| 7 | Entraînement | `python src/pipelines/05_train_compare_models.py --round r2` | ~2 h |
| 8 | Test | `python src/pipelines/05b_evaluate_test.py --round r2` | quelques minutes |
| 9 | Promotion | `python src/pipelines/05c_promote_champion.py --round r2` | secondes |
| 10 | Seuil | `python src/pipelines/05d_operating_threshold.py --max-false-alerts 2` | quelques minutes |

Les étapes longues se lancent détachées, avec leur journal dans un fichier :

```bash
docker compose exec -d notebook sh -c "python src/pipelines/04_build_gold.py > reports/validation/04_gold_build.log 2>&1"
tail -f reports/validation/04_gold_build.log
```

**Avec Airflow**, le DAG fait la même chose, étape par étape :

```bash
docker compose exec airflow-scheduler airflow dags unpause cloudopt_pipeline
docker compose exec airflow-scheduler airflow dags trigger cloudopt_pipeline --conf '{"run_ml": false}'
```

**Démonstration temps réel** :

```bash
docker compose exec notebook python src/pipelines/06a_prepare_replay.py --machines 300
docker compose exec -d notebook sh -c "python src/pipelines/06c_stream_predict.py --reset > reports/streaming/06c_stream.log 2>&1"
docker compose exec notebook python src/pipelines/06b_replay_to_kafka.py --speed 10 --minutes 60
docker compose exec notebook python src/pipelines/06d_evaluate_stream.py
```

Pendant le rejeu, la page **Temps réel** du site, **Grafana Live** et **Kafka UI** montrent le
traitement en direct.

---

## 14. Interfaces

| Interface | URL | Contenu |
|---|---|---|
| **Site CloudOpt** | http://localhost:8090 | présentation, analyse interactive, temps réel, modèle, pipeline |
| Grafana | http://localhost:3000 | tableaux de bord « CloudOpt Gold » et « CloudOpt Live » |
| Superset | http://localhost:8088 | tableau de bord `cloudopt-gold` |
| MLflow | http://localhost:5001 | expériences, runs, registre `cloudopt-cpu-overload` |
| Airflow | http://localhost:8080 | DAG `cloudopt_pipeline` |
| Kafka UI | http://localhost:8085 | topics `cloudopt.machine-usage` et `cloudopt.overload-alerts` |
| MinIO | http://localhost:9101 | buckets `cloudopt-bronze`, `-silver`, `-gold`, `-mlflow` |
| JupyterLab | http://localhost:8888 | notebooks et terminal Spark |
| PostgreSQL | localhost:5433 | base `cloudopt`, schémas `gold` et `live` |

Les identifiants sont ceux du fichier `.env`.

---

## 15. Tests et intégration continue

```bash
python -m pytest -q                       # tests Spark sur données synthétiques
python scripts/validate_contracts.py      # contrats de données et configuration ML
```

Les tests vérifient notamment :

- que Bronze garde toutes les lignes et que Silver ne retire que les lignes invalides ;
- que les agrégats ignorent les NULL au lieu de les compter comme 0 ;
- qu'un traitement par jour ou par lot de machines donne exactement le résultat d'un seul passage ;
- l'absence de fuite de la cible et le découpage temporel ;
- les métriques du modèle, calculées depuis l'histogramme des scores, face à un calcul direct ;
- l'égalité entre les features du streaming et celles de Gold, et la reprise du streaming après une
  panne ;
- l'import et l'ordre des tâches du DAG Airflow.

Le workflow [`.github/workflows/quality.yml`](.github/workflows/quality.yml) tourne à chaque push et
à chaque pull request sur `main`, en trois jobs :

| Job | Contenu |
|---|---|
| `static` | compilation, ruff, contrats, notebooks, suites Great Expectations, tableaux de bord Grafana, `docker compose config` |
| `tests` | suite pytest complète (PySpark 4.2, Java 21, Great Expectations) |
| `airflow-dag` | import du DAG avec Airflow 3.4.1, ordre et règles des tâches |

---

## 16. Dépannage

| Symptôme | Cause probable | Solution |
|---|---|---|
| Job Spark tué, « Answer from Java side is empty » | mémoire de Docker insuffisante, ou deux jobs lancés en même temps | Docker à 12 Go ; un seul job Spark à la fois |
| `OutOfMemoryError` pendant Gold | trop de données traitées d'un coup | relancer avec `--resume` ; augmenter `--feature-machine-batches` |
| Job « bloqué » pendant des heures | le Mac s'est mis en veille, Docker est en pause | `caffeinate -dims` pendant les exécutions longues |
| MLflow injoignable sur le port 5000 | AirPlay occupe ce port sur macOS | MLflow est publié sur le port 5001 |
| Le streaming ne démarre pas | Kafka n'est pas lancé | `docker compose --profile stream up -d kafka` |
| Page Temps réel « flux à l'arrêt » | aucun micro-batch récent | relancer `06c` puis le rejeu `06b` (section 13) |
| Le DAG Airflow ne trouve pas le dépôt | chemin du dépôt sur la machine inconnu | lancer `docker compose` depuis la racine du dépôt, ou définir `CLOUDOPT_HOST_PROJECT_DIR` |

---

## 17. Documentation

| Document | Sujet |
|---|---|
| [`docs/infrastructure.md`](docs/infrastructure.md) | services Docker, ports, versions, choix d'images |
| [`docs/bronze.md`](docs/bronze.md) | téléchargement du trace et ingestion Bronze |
| [`docs/silver_quality.md`](docs/silver_quality.md) | règles de nettoyage et porte qualité |
| [`docs/gold.md`](docs/gold.md) | tables Gold, features, chargement PostgreSQL |
| [`docs/visualisation.md`](docs/visualisation.md) | Grafana et Superset |
| [`docs/ml.md`](docs/ml.md) | protocole, candidats, métriques, tours, promotion, seuil d'exploitation |
| [`docs/streaming.md`](docs/streaming.md) | Kafka, Spark Structured Streaming, alertes |
| [`docs/airflow.md`](docs/airflow.md) | DAG et choix d'orchestration |
| [`docs/ci.md`](docs/ci.md) | intégration continue |
| [`docs/webapp.md`](docs/webapp.md) | site CloudOpt |
| [`docs/adr/`](docs/adr) | décisions d'architecture |
| [`output/pdf/cloudopt_rapport_complet.pdf`](output/pdf/cloudopt_rapport_complet.pdf) | rapport complet du projet |
