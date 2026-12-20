# Couches Silver et qualité (phase 3)

Ordre du pipeline médaillon :

```
Bronze (brut, Delta)  ->  Silver (nettoyage PySpark, Delta)  ->  Qualité (Great Expectations, lecture seule)  ->  Gold
```

## 1. Silver : `src/pipelines/03_build_silver.py`

```bash
docker compose exec notebook python src/pipelines/03_build_silver.py
```

| Lit (Bronze) | Écrit (Silver) |
|---|---|
| `s3a://cloudopt-bronze/machine_meta` | `s3a://cloudopt-silver/machine_meta` |
| `s3a://cloudopt-bronze/machine_usage` | `s3a://cloudopt-silver/machine_usage` (partitionnée par `trace_day`) |

Les règles de nettoyage sont celles de l'exploration, sans changement (`src/cloudopt/silver.py`) :

- `machine_meta` : une ligne par machine (les attributs ne varient pas) ; `failure_domain_2` manquant devient `unknown`.
- `machine_usage` : sont retirées les lignes sans `machine_id`, sans horodatage, ou dont le CPU ou la mémoire
  est NULL ou hors de 0-100 (6 lignes sur 246 934 820 lors de l'exploration).
- Pas d'imputation. Un disque hors de 0-100 (-1, 101…) passe à NULL et `disk_io_was_invalid` vaut vrai ;
  `mem_gps_is_missing` et `mkpi_is_missing` signalent les valeurs absentes. L'imputation éventuelle se fera
  dans le pipeline MLlib, ajustée sur le train seulement.
- Colonnes de continuité : `gap_seconds`, `is_regular_interval`, `continuity_break`, `continuity_segment_id`.

`machine_usage` est construite par lots de machines (8 par défaut, `--machine-batches N` ou
`CLOUDOPT_SILVER_MACHINE_BATCHES`) pour tenir dans la mémoire du conteneur. Les fenêtres temporelles sont
calculées par machine : le résultat est identique à un seul passage. Le premier lot remplace la table, les
suivants sont ajoutés.

Le script lit une version Delta figée de Bronze, et le rapport `reports/validation/03_silver_build.json`
ne contient aucun chiffre codé en dur : lignes Bronze, lignes retirées par règle, lignes Silver relues
dans Delta. Le script s'arrête si `Bronze - retirées != Silver`. Les versions Bronze lues sont aussi
écrites dans le commit Delta (`userMetadata`).

## 2. Qualité : `src/pipelines/03b_check_silver_quality.py`

```bash
docker compose exec notebook python src/pipelines/03b_check_silver_quality.py
docker compose exec notebook python src/pipelines/03b_check_silver_quality.py --include-bronze
```

Cette couche ne modifie aucune donnée. Elle valide Silver avec Great Expectations (`src/cloudopt/quality.py`),
une suite et un checkpoint par table.

Règles **critiques** (un échec arrête le pipeline, code de sortie 1, Gold ne doit pas être construit) :

| Table | Règle |
|---|---|
| `machine_usage` | colonnes = celles du contrat ; au moins une ligne |
| | `machine_id`, `event_time_s`, `cpu_util_percent`, `mem_util_percent` non NULL |
| | CPU et mémoire entre 0 et 100 ; disque entre 0 et 100 (NULL autorisé) |
| | couple `(machine_id, event_time_s)` unique |
| | `event_time_s` entre 0 et 691 200 |
| `machine_meta` | colonnes = celles du contrat ; au moins une ligne |
| | `machine_id` non NULL et unique |
| | `meta_first_seen_s` et `meta_last_seen_s` entre 0 et 691 200, `meta_first_seen_s <= meta_last_seen_s` |

`machine_usage` (247 M lignes) n'est pas passée ligne à ligne dans GX, ce qui tue la JVM du notebook
(2 Go). Spark compte, jour par jour (`trace_day`), les lignes qui enfreignent chaque règle ainsi que les clés
en double : c'est un profil exact, puisque toutes les lignes sont lues. GX valide ensuite ce profil (une ligne
par jour), en exigeant que chaque compteur vaille 0. Pour `machine_meta` (4 034 lignes), GX lit directement
les données. `meta_last_seen_s` au-delà de 691 200 s n'est qu'un avertissement : 127 événements de statut, sur
109 machines, arrivent jusqu'à 696 633 s, et ce sont de vraies données.

Règles **d'avertissement** : générées depuis `contracts/silver_*.yaml` (colonnes non NULL, minimum, maximum,
valeurs permises) quand elles ne sont pas déjà critiques. Elles apparaissent dans les Data Docs et le rapport,
sans arrêter le pipeline.

`--include-bronze` ajoute un contrôle léger de Bronze (colonnes, `_corrupt_record`, NULL, plages brutes), en
avertissement seulement, sur un échantillon de 1 % de machine_usage (`--bronze-sample`) : il mesure les anomalies que Silver nettoie.

Sorties :

- Data Docs : `gx/uncommitted/data_docs/local_site/index.html` (à ouvrir dans le navigateur, preuve pour le rapport) ;
- résumé JSON : `reports/validation/03b_silver_quality.json` (`passed`, version Delta validée de chaque table,
  règles en échec).

Les suites sont réécrites depuis le code à chaque exécution : le code reste la seule source de vérité.
