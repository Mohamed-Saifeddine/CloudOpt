# CloudOpt

**Plateforme Big Data de surveillance prédictive et d'optimisation des ressources cloud.**

[![quality](https://github.com/Mohamed-Saifeddine/CloudOpt/actions/workflows/quality.yml/badge.svg)](https://github.com/Mohamed-Saifeddine/CloudOpt/actions/workflows/quality.yml)

CloudOpt traite le **Alibaba Cluster Trace 2018** : 4 034 machines d'un datacenter de production,
une mesure toutes les 10 secondes pendant 8 jours, soit **247 millions de lignes**. À partir de ces
données, la plateforme :

- nettoie et valide les données dans un lakehouse **Bronze → Silver → Gold** (Delta Lake sur MinIO) ;
- contrôle la qualité avec **Great Expectations** et des contrats de données : une erreur critique
  bloque la suite du pipeline ;
- agrège la charge CPU et mémoire pour l'analyse de capacité (**Grafana**, **Superset**, site web) ;
- **prévoit, cinq minutes à l'avance, qu'une machine va atteindre 80 % de CPU** (Spark MLlib, suivi
  et registre **MLflow**) ;
- applique ce modèle **en temps réel** sur le flux des mesures (**Kafka** + **Spark Structured
  Streaming**) et publie des alertes ;
- orchestre le batch avec **Airflow** et vérifie chaque push avec **GitHub Actions**.

Projet du module **Processus décisionnel BigData**, réalisé à l'**EMSI** (École Marocaine des Sciences
de l'Ingénieur), année universitaire 2026-2027, sous l'encadrement du Prof. M. Mdarbi.

---

## Sommaire

- [Résultats](#résultats)
- [Architecture](#architecture)
- [Technologies](#technologies)
- [Structure du dépôt](#structure-du-dépôt)
- [Démarrage rapide](#démarrage-rapide)
- [Le pipeline pas à pas](#le-pipeline-pas-à-pas)
- [Interfaces](#interfaces)
- [Tests et intégration continue](#tests-et-intégration-continue)
- [Documentation](#documentation)
- [Équipe](#équipe)

---

## Résultats

| | Valeur |
|---|---|
| Lignes ingérées (Bronze) | 246 934 820 |
| Lignes Silver (lignes invalides retirées) | 246 934 814 (6) |
| Porte qualité Silver | réussie, 0 échec critique |
| Table de features Gold | 246 934 814 lignes, 39 features, cible à 5 minutes |
| Modèle en production | GBT, tour r2, alias MLflow `champion` (version 2) |
| F1 / PR-AUC sur le jour de test (jamais vu) | **0,793 / 0,877**, contre 0,708 / 0,535 pour la meilleure règle (CPU ≥ 70 %) |
| Seuil d'exploitation | 0,938 : 1,99 fausse alerte par machine-heure en validation (contre 4,35 au seuil F1) |
| Streaming : parité avec le batch | exacte (écart 0 sur 373 287 lignes) |
| Streaming : latence Kafka → résultat | environ 7 s, micro-batch de 10 s traité en 3 à 5 s |

Le rapport complet (architecture, chaque phase, problèmes rencontrés et corrections, résultats,
captures) est dans [`output/pdf/cloudopt_rapport_complet.pdf`](output/pdf/cloudopt_rapport_complet.pdf).

---

## Architecture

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

- **Stockage** : MinIO (compatible S3) porte le lakehouse Delta (`cloudopt-bronze`, `-silver`,
  `-gold`) et les artefacts MLflow. PostgreSQL porte les métadonnées des outils et les tables servies
  aux tableaux de bord (schémas `gold` et `live`).
- **Un seul moteur** : la même image Spark sert au notebook, au batch, aux tâches Airflow et au
  streaming. Le streaming réutilise la fonction qui construit Gold : les features vues en production
  sont exactement celles de l'entraînement.
- **Découpage temporel** : entraînement sur les jours 0 à 5, choix du modèle et du seuil sur le jour 6,
  évaluation unique sur le jour 7. Les colonnes du futur sont interdites comme features
  (`config/modeling.yaml`).

---

## Technologies

| Domaine | Outils |
|---|---|
| Traitement | PySpark 4.2, Delta Lake 4.5, Spark Structured Streaming |
| Stockage | MinIO (S3), PostgreSQL 17 |
| Qualité | Great Expectations 1.25, contrats YAML |
| Machine learning | Spark MLlib (régression logistique, forêt aléatoire, GBT), MLflow 3.18 |
| Flux | Apache Kafka 4.4 (KRaft), Kafka UI, Kafka Connect + Debezium |
| Orchestration | Apache Airflow 3.4 (DockerOperator) |
| Visualisation | Grafana 13, Superset 6, site React 19 + FastAPI |
| Infrastructure | Docker Compose (18 services, profils `batch`, `stream`, `viz`) |
| Qualité du code | pytest, ruff, GitHub Actions |

Les versions exactes et leurs raisons sont dans [`docs/infrastructure.md`](docs/infrastructure.md).

---

## Structure du dépôt

```
cloudopt/
├── src/
│   ├── cloudopt/            # logique métier : bronze, silver, quality, gold, streaming, postgres, spark
│   ├── ml/                  # préparation des features, entraînement, évaluation, tours, histogrammes
│   └── pipelines/           # scripts exécutables, un par étape (02 à 06d)
├── airflow/dags/            # DAG cloudopt_pipeline
├── webapp/                  # site CloudOpt : api/ (FastAPI) et frontend/ (React + Vite)
├── config/modeling.yaml     # cible, features autorisées et interdites, modèles, tours, MLflow
├── contracts/               # contrats de données YAML (Silver, Gold)
├── gx/                      # suites et checkpoints Great Expectations
├── docker/                  # configuration des services (Spark, PostgreSQL, Grafana, Superset…)
├── notebooks/               # exploration des données (phase 0)
├── tests/                   # tests pytest sur données synthétiques
├── scripts/                 # téléchargement du trace, MinIO, contrôles, captures
├── reports/                 # rapports JSON produits par chaque étape, captures, générateur du PDF
├── docs/                    # documentation détaillée par phase
├── docker-compose.yml
└── Dockerfile               # image Spark : Java 21, PySpark, Delta, S3A, JDBC, Kafka
```

---

## Démarrage rapide

### Prérequis

- **Docker Desktop avec 12 Go de mémoire** et au moins 4 processeurs (Settings → Resources).
  Spark tourne en `local[4]` avec 6 Go.
- Environ 60 Go de disque libre pour le trace et le lakehouse.
- Python 3.12 pour lancer les tests en local (facultatif).

### 1. Configuration

```bash
git clone https://github.com/Mohamed-Saifeddine/CloudOpt.git
cd CloudOpt
cp .env.example .env        # puis changer les mots de passe
```

### 2. Lancer la plateforme

```bash
docker compose up -d                       # cœur : MinIO, PostgreSQL, MLflow, JupyterLab + Spark
docker compose --profile viz up -d         # + Grafana, Superset, site CloudOpt
docker compose --profile stream up -d kafka kafka-ui   # + Kafka pour le temps réel
docker compose --profile batch up -d airflow-apiserver airflow-scheduler airflow-dag-processor
```

Le premier lancement construit les images locales (10 à 15 minutes).
`./scripts/check_services.sh` vérifie que chaque interface répond.

### 3. Récupérer les données

```bash
python scripts/download_alibaba_trace.py --extract    # 1,7 Go, sommes SHA-256 vérifiées
```

---

## Le pipeline pas à pas

Chaque étape se lance dans le conteneur `notebook` et écrit un rapport JSON dans `reports/`. Les
étapes longues se lancent détachées, avec leur journal dans un fichier. Pendant les exécutions
longues, garder le Mac éveillé (`caffeinate -dims`) : la veille met Docker en pause.

| Étape | Commande | Résultat |
|---|---|---|
| Bronze | `python src/pipelines/bronze_ingest.py` | Delta brut avec lignage d'ingestion |
| Silver | `python src/pipelines/03_build_silver.py` | données nettoyées et typées, continuité temporelle |
| Qualité | `python src/pipelines/03b_check_silver_quality.py` | Great Expectations, Data Docs ; code 1 si règle critique cassée |
| Gold | `python src/pipelines/04_build_gold.py` | `fact_usage_hourly`, `usage_cube`, `overload_features` (`--resume` après un arrêt) |
| PostgreSQL | `python src/pipelines/04b_load_gold_postgres.py` | tables `gold.*` pour les tableaux de bord |
| Échantillon | `python src/pipelines/05a_prepare_training_sample.py --round r2` | 2 % du train |
| Entraînement | `python src/pipelines/05_train_compare_models.py --round r2` | 3 règles et 4 modèles comparés sur la validation |
| Test | `python src/pipelines/05b_evaluate_test.py --round r2` | évaluation unique sur le jour 7, enregistrement MLflow |
| Promotion | `python src/pipelines/05c_promote_champion.py --round r2` | `champion` déplacé seulement si meilleur en validation |
| Seuil | `python src/pipelines/05d_operating_threshold.py --max-false-alerts 2` | seuil d'exploitation |

Préfixer chaque commande par `docker compose exec notebook`. Exemple pour une étape longue :

```bash
docker compose exec -d notebook sh -c "python src/pipelines/04_build_gold.py > reports/validation/04_gold_build.log 2>&1"
tail -f reports/validation/04_gold_build.log
```

### Orchestration avec Airflow

Le DAG `cloudopt_pipeline` enchaîne les mêmes scripts, une tâche à la fois, dans des conteneurs de
l'image Spark. Chaque étape peut être désactivée au déclenchement.

```bash
docker compose exec airflow-scheduler airflow dags unpause cloudopt_pipeline
docker compose exec airflow-scheduler airflow dags trigger cloudopt_pipeline --conf '{"run_ml": false}'
```

### Temps réel

```bash
docker compose exec notebook python src/pipelines/06a_prepare_replay.py --machines 300
docker compose exec -d notebook sh -c "python src/pipelines/06c_stream_predict.py --reset > reports/streaming/06c_stream.log 2>&1"
docker compose exec notebook python src/pipelines/06b_replay_to_kafka.py --speed 10 --minutes 60
docker compose exec notebook python src/pipelines/06d_evaluate_stream.py
```

`06b` rejoue le jour de test dans Kafka. `06c` lit le flux toutes les 10 s, calcule les features,
applique le modèle `champion` et écrit prédictions et alertes. `06d` vérifie la parité avec le
batch, la précision et le rappel face au futur réel, et la latence. Pendant le rejeu, la page
**Temps réel** du site et le tableau de bord **Grafana Live** montrent le traitement en direct.

---

## Interfaces

| Interface | URL | Contenu |
|---|---|---|
| **Site CloudOpt** | http://localhost:8090 | accueil, analyse Gold interactive, temps réel, modèle (explorateur du seuil), pipeline ; thème clair ou sombre |
| Grafana | http://localhost:3000 | tableaux de bord « CloudOpt Gold » et « CloudOpt Live » |
| Superset | http://localhost:8088 | tableau de bord `cloudopt-gold` |
| MLflow | http://localhost:5001 | expériences, runs, registre `cloudopt-cpu-overload` |
| Airflow | http://localhost:8080 | DAG `cloudopt_pipeline` |
| Kafka UI | http://localhost:8085 | topics `cloudopt.machine-usage` et `cloudopt.overload-alerts` |
| MinIO | http://localhost:9101 | buckets du lakehouse |
| JupyterLab | http://localhost:8888 | notebooks et terminal Spark |

Les identifiants sont ceux du fichier `.env`.

---

## Tests et intégration continue

```bash
python -m pytest -q                       # tests Spark sur données synthétiques
python scripts/validate_contracts.py      # contrats et configuration ML
```

Le workflow [`.github/workflows/quality.yml`](.github/workflows/quality.yml) tourne à chaque push et à
chaque pull request sur `main`, avec trois jobs :

- **static** : compilation, ruff, contrats, notebooks, suites GX, tableaux de bord Grafana,
  `docker compose config` ;
- **tests** : la suite pytest complète (Spark 4.2, Java 21, Great Expectations) ;
- **airflow-dag** : import du DAG avec Airflow 3.4.1, ordre et règles des tâches.

Les tests couvrent entre autres l'absence de fuite de la cible, le découpage temporel, l'égalité
entre un traitement par tranches et un seul passage, et l'égalité entre les features du streaming et
celles de Gold.

---

## Documentation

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

---

## Équipe

| | |
|---|---|
| Réalisé par | Mohamed Saifeddine · Mouad Bakkouch · Ahmed Yassine Moustaghfire |
| Encadré par | Prof. M. Mdarbi |
| Module | Processus décisionnel BigData |
| Établissement | EMSI, École Marocaine des Sciences de l'Ingénieur |
| Année universitaire | 2026-2027 |

Données : [Alibaba Cluster Trace 2018](https://github.com/alibaba/clusterdata/tree/master/cluster-trace-v2018).
