# Phase 6 : prédiction de surcharge en temps réel (Kafka + Spark Structured Streaming)

```
Silver machine_usage (jour 7)
   -> 06a extrait N machines (Parquet)
   -> 06b rejoue la trace dans Kafka  (topic cloudopt.machine-usage, clé machine_id, JSON)
   -> 06c Spark Structured Streaming, micro-batch toutes les 10 s :
        features Gold (même code que le batch) + modèle MLflow @champion
        -> PostgreSQL live.predictions, live.alerts, live.stream_batches  -> Grafana « CloudOpt Live »
        -> Kafka cloudopt.overload-alerts
   -> 06d contrôle après rejeu : parité streaming = batch, précision/rappel réels, latence
```

## Pourquoi ce découpage

- **Rejeu** : la trace Alibaba est historique. `06b` la renvoie dans Kafka dans l'ordre du temps,
  à une vitesse choisie (`--speed 30` : 30 secondes de trace par seconde réelle). Le jour 7 est
  rejoué par défaut : c'est le jour de test, que le modèle n'a jamais vu.
- **Une partition par machine** : chaque message a pour clé `machine_id`, donc les mesures d'une
  machine restent ordonnées dans une même partition Kafka.
- **Parité entraînement / service** : les features ne sont pas réécrites pour le streaming. Chaque
  micro-batch est complété par les 30 dernières minutes de chaque machine (l'« historique »
  gardé entre deux batches), puis passé à `cloudopt.gold.build_overload_features`, la fonction qui
  a construit Gold. Une mesure notée en streaming reçoit donc exactement les features de la même
  ligne dans Gold, dès que ses 30 minutes d'historique sont arrivées (vérifié par
  `tests/test_streaming.py` et par `06d` sur les données réelles).
- **Préchauffage** : une machine dont moins de 90 % des mesures des 30 dernières minutes sont
  arrivées est notée mais jamais alertée (`has_sufficient_history`), comme à l'entraînement où ces
  lignes n'étaient pas éligibles. Au début d'un rejeu, cela dure environ 27 minutes de trace.
- **Alertes** : le modèle prédit toutes les 10 s ; une alerte n'est ouverte que si la dernière
  prédiction positive de la machine date de plus de 5 minutes. Une alerte = un épisode.
- **Exactement une fois par batch** : les offsets Kafka sont dans le checkpoint Spark ; un batch
  rejoué après une panne supprime d'abord ses propres lignes (`batch_id`) avant de réécrire.
  L'historique est stocké en Parquet (deux emplacements alternés), il survit à un redémarrage.

## Fichiers

| Fichier | Rôle |
|---|---|
| `src/cloudopt/streaming.py` | schéma JSON, parsing, déduplication, historique, features, alertes (fonctions pures, testées) |
| `src/pipelines/06a_prepare_replay.py` | extrait le jour et les machines à rejouer depuis Silver |
| `src/pipelines/06b_replay_to_kafka.py` | producteur Kafka (confluent-kafka, sans Spark) |
| `src/pipelines/06c_stream_predict.py` | job Structured Streaming : features, scoring @champion, écritures |
| `src/pipelines/06d_evaluate_stream.py` | contrôle après rejeu (parité, qualité, latence) |
| `docker/grafana/provisioning/dashboards/json/cloudopt_live.json` | tableau de bord Grafana « CloudOpt Live » |
| `tests/test_streaming.py` | features streamées = features Gold, alertes par épisode, messages invalides |

## Tables PostgreSQL (base `cloudopt`, schéma `live`)

| Table | Une ligne par | Colonnes principales |
|---|---|---|
| `live.predictions` | mesure notée | `machine_id`, `event_ts` (temps de trace), CPU, mémoire, `cpu_max_5m`, `cpu_mean_30m`, `history_coverage_rate`, `overload_probability`, `predicted_overload`, `threshold`, `model_version`, `batch_id`, `kafka_ts`, `scored_at` |
| `live.alerts` | alerte ouverte | idem, pour la mesure qui ouvre l'épisode |
| `live.stream_batches` | micro-batch | volumes, alertes, machines, durée de traitement, latence moyenne et max Kafka -> PostgreSQL |
| `live.kafka_progress` | micro-batch | progression de Spark : offsets écrits dans Kafka et lus, retard, débits (site web, page Temps réel) |
| `live.stream_evaluation` | contrôle `06d` | précision, rappel, F1, précision des alertes, parité, latence |

## Commandes

Pile : cœur + `stream` + `viz` (Kafka, Grafana). L'image Spark doit contenir le connecteur
Kafka (`Dockerfile`, `SPARK_PACKAGES`) : la reconstruire une fois.

```bash
docker compose build notebook && docker compose up -d notebook
docker compose --profile stream up -d kafka kafka-ui
docker compose --profile viz up -d grafana
mkdir -p reports/streaming

# 1. Tranche à rejouer : 300 machines du jour 7
docker compose exec notebook python src/pipelines/06a_prepare_replay.py --machines 300

# 2. Job de streaming (détaché), puis le rejeu
docker compose exec -d notebook sh -c "CLOUDOPT_SPARK_DRIVER_MEMORY=3g python src/pipelines/06c_stream_predict.py --reset --idle-stop-seconds 120 > reports/streaming/06c_stream.log 2>&1"
docker compose exec notebook python src/pipelines/06b_replay_to_kafka.py --speed 30 --minutes 240

# 3. Contrôle
docker compose exec notebook python src/pipelines/06d_evaluate_stream.py
```

Grafana : <http://localhost:3000/d/cloudopt-live> (rafraîchi toutes les 10 s, temps de trace :
le jour 7 est le 1970-01-08). Kafka UI : <http://localhost:8085>, topics
`cloudopt.machine-usage` et `cloudopt.overload-alerts`.

`06c` reprend où il s'est arrêté (checkpoint) ; `--reset` repart de zéro (checkpoint, historique
et tables `live.*`). `--max-batches N` et `--idle-stop-seconds S` l'arrêtent proprement.
