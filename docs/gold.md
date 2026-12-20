# Couche Gold (phase 4)

```
Bronze -> Silver -> Qualité (GX) -> Gold (Delta) -> PostgreSQL (Superset, Grafana)
                                         \-> overload_features -> MLlib + MLflow (phase 5)
```

Gold se construit uniquement depuis Silver validé par `03b_check_silver_quality.py`.
Aucune valeur n'est imputée : les agrégats ignorent les NULL, et la table de features garde
toutes les lignes avec leurs NULL et leurs indicateurs. L'imputation se fera dans le pipeline
MLlib, ajustée sur le train seulement.

## 1. Construire Gold : `src/pipelines/04_build_gold.py`

```bash
docker compose exec notebook python src/pipelines/04_build_gold.py
```

| Table Delta | Grain | Partition |
|---|---|---|
| `s3a://cloudopt-gold/fact_usage_hourly` | machine x heure de trace | `trace_day` |
| `s3a://cloudopt-gold/usage_cube` | 7 grains (voir plus bas) | `grain` |
| `s3a://cloudopt-gold/overload_features` | une ligne par ligne Silver | `dataset_split`, `trace_day` |

Options utiles :

- `--steps fact,cube,features` : ne reconstruire qu'une partie.
- `--days 6,7` : ne remplacer que ces jours dans `fact_usage_hourly` et `overload_features`
  (`replaceWhere`). Sans `--days`, les tables sont réécrites en entier.
- `--feature-machine-batches 8` et `--cube-machine-batches 16` (valeurs par défaut) : plus de lots, moins de mémoire.
- `--resume` : après un arrêt, ne reconstruit que les jours de `fact_usage_hourly` et
  d'`overload_features` dont le nombre de lignes ne correspond pas à Silver, et le cube s'il est
  incomplet.

Le job est long : lancez-le détaché, avec le journal dans un fichier, pour que la fermeture du
terminal ne l'arrête pas :

```bash
docker compose exec -d notebook sh -c "python src/pipelines/04_build_gold.py --resume > reports/validation/04_gold_build.log 2>&1"
tail -f reports/validation/04_gold_build.log
```

### Mémoire

Docker n'a que 7,75 Gio pour tous les services et Spark tourne en `local[2]` avec 2 Go. Le job
ne met rien en cache et travaille par tranches dont le résultat est identique à un seul passage
(vérifié par les tests) :

- `fact_usage_hourly` : un jour de trace à la fois (une heure ne chevauche jamais deux jours) ;
- `overload_features` : un jour à la fois, plus 30 min avant et 5 min après pour les fenêtres,
  et par lots de machines (les fenêtres sont par machine) ;
- `usage_cube` : un grain à la fois ; les grains par machine par lots de machines.

### Contrôles

Le rapport `reports/validation/04_gold_build.json` est relu depuis Delta. Le script s'arrête
avec le code 1 si Gold ne rend pas compte de chaque ligne Silver :

- la somme de `measure_count` de `fact_usage_hourly` égale les lignes Silver de chaque jour ;
- chaque grain du cube compte toutes les lignes Silver ;
- `overload_features` a exactement une ligne par ligne Silver, jour par jour.

Les versions Silver lues sont figées au début du job et écrites dans chaque commit Delta
(`userMetadata`).

## 2. Tables analytiques

Métriques communes (`cloudopt.gold.usage_metrics`) :

| Colonne | Calcul |
|---|---|
| `measure_count` | nombre de mesures |
| `cpu_avg`, `cpu_max`, `cpu_p95` (idem `mem_*`, `disk_*`) | moyenne, max, 95e centile exact (rang le plus proche, ceil(0,95 n)) ; NULL ignorés |
| `disk_valid_count`, `disk_valid_pct` | mesures disque non NULL |
| `valid_measure_pct` | % de mesures où CPU, mémoire et disque sont tous présents |
| `cpu_overload_count`, `cpu_overload_rate_pct` | mesures avec CPU >= 80 % |
| `mem_overload_rate_pct` | % de mesures avec mémoire >= 80 % |
| `net_in_avg`, `net_out_avg` | moyennes réseau |

`fact_usage_hourly` ajoute `machine_id`, `trace_day`, `hour_of_day` (0-23), `hour_start_s`,
`hour_ts`, `failure_domain_1`, `failure_domain_2`, `expected_measure_count` (360, une mesure
toutes les 10 s), `coverage_pct` et `continuity_break_count`.

`hour_ts` est un horodatage pour Grafana. La trace n'a que des temps relatifs : `hour_ts` part
du 1970-01-01 00:00 UTC (seconde 0 de la trace) et couvre huit jours. Dans Grafana, choisir la
plage `1970-01-01` à `1970-01-09`.

`usage_cube` : une seule table, colonne `grain`, et les dimensions non utilisées à NULL.

| `grain` | Dimensions |
|---|---|
| `all` | aucune |
| `failure_domain_1` | domaine de panne |
| `hour_of_day` | heure du jour |
| `failure_domain_1_hour` | domaine de panne x heure du jour |
| `trace_day` | jour de trace |
| `machine` | machine (avec ses deux domaines de panne) |
| `machine_hour` | machine x heure du jour |

Les centiles de chaque grain sont calculés sur les mesures brutes du groupe, jamais à partir
des centiles horaires. Ils sont lus dans un histogramme (groupe, valeur) -> nombre, et non avec
`percentile_approx` : celui-ci garde un objet par groupe sur le tas de la JVM et provoquait des
`OutOfMemoryError` avec 2 Go. L'histogramme est un agrégat ordinaire, que Spark peut déborder sur
disque ; CPU, mémoire et disque étant des pourcentages entiers, il a au plus 101 valeurs par
groupe et par métrique. `machine_count` donne le nombre de machines du groupe.

## 3. Features ML : `overload_features`

Mêmes features que l'exploration (`notebooks/04_feature_engineering_and_target.ipynb`) : retards
exacts de 10 s, 1 min et 5 min, moyennes, max et écarts types sur 1, 5, 10 et 30 min, par machine
et segment de continuité. Cible : `will_cpu_overload_next_5m` = 1 si le CPU atteint 80 % dans les
cinq minutes qui suivent, NULL si aucune mesure ne suit dans le segment.

Différence avec l'exploration : plus aucune ligne n'est filtrée. Les colonnes suivantes disent
quelles lignes sont utilisables :

| Colonne | Sens |
|---|---|
| `has_sufficient_history` | au moins 90 % des mesures attendues sur les 30 dernières minutes |
| `has_sufficient_future` | au moins 90 % des mesures attendues sur les 5 minutes suivantes |
| `meta_is_missing` | la machine n'a pas de ligne `machine_meta` |
| `is_model_eligible` | les deux couvertures, cible non NULL, `machine_meta` présente, split connu |
| `disk_io_was_invalid`, `mem_gps_is_missing`, `mkpi_is_missing` | indicateurs Silver, conservés |

Split temporel, colonne `dataset_split` (nom attendu par `config/modeling.yaml`) :
`train` pour les jours 0 à 5, `validation` pour le jour 6, `test` pour le jour 7, `excluded` sinon.

Le contrat est dans `contracts/gold_overload_features.yaml`.

## 4. Charger PostgreSQL : `src/pipelines/04b_load_gold_postgres.py`

```bash
docker compose exec notebook python src/pipelines/04b_load_gold_postgres.py
```

Copie `fact_usage_hourly` et `usage_cube` dans la base `cloudopt`, schéma `gold`, par JDBC.
Chaque table est écrite dans une table de travail puis échangée avec l'ancienne dans une seule
transaction : Superset et Grafana ne voient jamais une table à moitié chargée. Les index sont
créés, puis le nombre de lignes PostgreSQL est comparé à celui de Delta
(`reports/validation/04b_gold_postgres.json`).

`overload_features` (environ 247 M lignes) reste dans Delta : elle alimente MLlib.

Le pilote JDBC PostgreSQL est intégré à l'image Spark (`Dockerfile`, `SPARK_PACKAGES`), et
`docker-compose.yml` passe `CLOUDOPT_DB_URL`, `CLOUDOPT_DB_USER` et `CLOUDOPT_DB_PASSWORD`
au conteneur `notebook`.

Exemple de requête Grafana (série temporelle) :

```sql
SELECT hour_ts AS time, failure_domain_1::text AS metric, avg(cpu_p95) AS value
FROM gold.fact_usage_hourly
WHERE $__timeFilter(hour_ts)
GROUP BY 1, 2
ORDER BY 1
```

## 5. Tests

```bash
docker compose exec notebook python -m pytest tests/test_gold_build.py -q
```

Ils vérifient que les NULL sont ignorés et non comptés comme 0, que chaque grain du cube compte
toutes les lignes, que la cible ne regarde que les cinq minutes suivantes, le split par jour, et
que les tranches par jour et par lot de machines donnent exactement les lignes d'un seul passage.
