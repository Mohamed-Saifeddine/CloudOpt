# Phase 5 : modèles de prédiction de surcharge CPU

```
Gold overload_features (Delta) -> 05a échantillon train -> 05 règles + 3 modèles (validation)
                                                        -> 05b meilleur modèle (test, une fois) -> MLflow Registry
```

Cible : `will_cpu_overload_next_5m`, le CPU atteint 80 % dans les cinq minutes. Seules les
lignes `is_model_eligible` servent. Split temporel de Gold : train = jours 0 à 5,
validation = jour 6, test = jour 7. Les features et les interdits (aucune colonne `future_*`,
`will_*`, ni la cible) sont dans `config/modeling.yaml`, vérifiés à chaque chargement.

## Les candidats

Tous sont évalués sur les mêmes lignes et avec les mêmes métriques.

| Candidat (run MLflow) | Type | Détail |
|---|---|---|
| `regle-cpu-actuel` | règle | `cpu_util_percent >= 70` |
| `regle-cpu-max-5min` | règle | `cpu_max_5m >= 75` |
| `regle-cpu-tendance` | règle | `cpu_util_percent >= 60` et `cpu_delta_5m >= 10` |
| `regression-logistique` | MLlib | features standardisées, régularisation L2 |
| `foret-aleatoire` | MLlib | 60 arbres, profondeur 10 |
| `arbres-boostes-gbt` | MLlib | 60 itérations, profondeur 6 |

Les règles sont la référence à battre. Les hyperparamètres sont dans `training.models`.

**Déséquilibre** : environ 3 % des lignes du train sont des surcharges. Chaque ligne reçoit un
poids inverse à la fréquence de sa classe (`class_weight`, colonne `weightCol` de MLlib), de
sorte que les deux classes pèsent autant.

**Préparation** (ajustée sur le train seulement) : médiane pour les NULL numériques, indicateurs
booléens absents = 0, encodage one-hot des catégories (une catégorie inconnue a sa propre case).

## Protocole

1. **Échantillon** (`05a`) : les modèles sont ajustés sur 0,5 % des lignes éligibles du train
   (environ 780 000 lignes, 24 000 surcharges), tirées au hasard avec une graine fixe. Spark n'a
   que 2 Go : les 156 M lignes ne tiennent pas. Les quatre candidats lisent le même échantillon,
   écrit une fois dans `s3a://cloudopt-gold/ml_train_sample`.
2. **Validation** (`05`) : le jour 6 est noté en entier. Pour chaque modèle, le seuil de
   probabilité est choisi sur la validation (meilleur F1, grille de 0,05 à 0,99). Les règles
   n'ont rien à régler.
3. **Choix** : le modèle retenu est le meilleur F1 de validation (puis PR-AUC). La meilleure règle
   de validation est la référence.
4. **Test** (`05b`) : ces deux candidats seuls sont notés sur le jour 7, au seuil figé sur la
   validation. Le script refuse de recommencer pour la même comparaison. Le modèle est ensuite
   enregistré dans MLflow : `cloudopt-cpu-overload`, alias `@champion`.

## Métriques

| Métrique | Sens |
|---|---|
| PR-AUC | précision moyenne sur tous les seuils ; adaptée aux classes rares (le hasard vaut le taux de surcharges, ~2,4 % le jour 6) |
| Précision | part des alertes qui précèdent vraiment une surcharge |
| Rappel | part des surcharges annoncées |
| F1 | moyenne harmonique des deux ; sert au choix du seuil et du modèle |
| Fausses alertes / machine-heure | fausses alertes divisées par les heures-machine observées (lignes x 10 s / 3600). Une prédiction toutes les 10 s : une machine en fausse alerte permanente en compte 360 par heure |

Mémoire : les 30 M lignes d'un jour ne sont jamais collectées ni mises en cache. Une seule
agrégation range les scores en 1000 cases par classe ; toutes les métriques en sont tirées
(`src/ml/score_histogram.py`). Les seuils de la grille tombent sur les bords des cases : précision,
rappel, F1 et fausses alertes sont exacts ; PR-AUC et ROC-AUC traitent les scores arrondis à
0,001 comme des ex aequo.

À noter : le jour 7 a 7,8 % de surcharges, contre 2,4 % le jour 6 et 3,1 % en train. La
précision du test sera mécaniquement plus haute qu'en validation à seuil égal ; comparez
modèle et règle sur le même jour plutôt que la validation au test.

## Commandes

Depuis la racine du dépôt, la pile démarrée (`docker compose up -d`). Les deux étapes longues
se lancent détachées, avec le journal dans un fichier.

```bash
mkdir -p reports/ml
docker compose exec notebook python -m pytest tests/test_ml_training.py -q
docker compose exec notebook python src/pipelines/05a_prepare_training_sample.py
docker compose exec -d notebook sh -c "python src/pipelines/05_train_compare_models.py > reports/ml/05_train.log 2>&1"
tail -f reports/ml/05_train.log
docker compose exec -d notebook sh -c "python src/pipelines/05b_evaluate_test.py > reports/ml/05b_test.log 2>&1"
tail -f reports/ml/05b_test.log
```

`05` reprend là où il s'est arrêté : un candidat déjà dans `reports/ml/05_validation_results.json`
est sauté. `--candidates rules,gbt` n'en lance qu'une partie, `--force` les refait.
`--eval-fraction 0.25` note un quart de la validation pour aller plus vite.
En cas de `OutOfMemoryError` à l'ajustement, refaire `05a` avec `--fraction 0.0025`.

Rapports : `reports/ml/05a_train_sample.json`, `05_validation_results.json`, `05_comparison.md`,
`05b_test_evaluation.json`, `05b_test_evaluation.md`. Modèles ajustés : `models/phase5/<modèle>`.

## Voir la comparaison dans MLflow

Ouvrir <http://localhost:5001>, expérience **cloudopt-cpu-overload**.

1. Dans la liste des runs, filtrer la comparaison du jour :
   `tags.comparison_id = '<id de reports/ml/05a_train_sample.json>'`.
2. **Columns** : ajouter `val_pr_auc`, `val_precision`, `val_recall`, `val_f1`,
   `val_false_alerts_per_machine_hour`, `val_threshold`, puis `test_f1` et `test_pr_auc`
   (remplis pour le modèle retenu et la règle de référence seulement). Trier par `val_f1`.
3. Cocher les six runs, puis **Compare** : tableau des paramètres et métriques côte à côte, et
   graphiques (choisir `val_f1` ou `val_pr_auc` en abscisse ou en barres).
4. Dans un run de modèle, onglet **Model metrics** : `val_f1_by_threshold`,
   `val_precision_by_threshold`, `val_recall_by_threshold` montrent l'effet du seuil (pas = seuil
   x 100), `val_pr_curve_precision` la courbe précision-rappel (pas = rappel x 1000).
5. Onglet **Artifacts** : `validation/threshold_sweep.json`, `model/feature_importances.json`.
6. **Models** (menu du haut) : `cloudopt-cpu-overload`, version `@champion`, avec son seuil en tag.

## Tours suivants (`--round`)

La première comparaison est la **baseline** : échantillon `ml_train_sample`, rapports dans
`reports/ml`, modèles dans `models/phase5`, alias `@champion`. Un tour nommé, défini dans
`training.rounds` de `config/modeling.yaml`, ne la touche jamais :

| | baseline | tour `r2` |
|---|---|---|
| Échantillon | `s3a://cloudopt-gold/ml_train_sample` | `s3a://cloudopt-gold/ml_train_sample_r2` |
| Rapports | `reports/ml/` | `reports/ml/r2/` |
| Modèles | `models/phase5/<modèle>` | `models/phase5/r2/<modèle>` |
| Runs MLflow | `gbt`, tag `round=baseline` | `gbt-profond-r2`, tag `round=r2` |
| Registry | `@champion` | `@r2` (`--promote` pour le passer `@champion`) |

`r2` : 2 % du train (environ 3,1 M lignes), régression logistique moins régularisée, forêt de
100 arbres de profondeur 14, et deux GBT (profondeur 8 x 100 itérations, profondeur 6 x 200
itérations à pas 0,05). Prévu pour Spark `local[4]` et 6 Go.

```bash
docker compose exec notebook python src/pipelines/05a_prepare_training_sample.py --round r2
docker compose exec -d notebook sh -c "python src/pipelines/05_train_compare_models.py --round r2 > reports/ml/r2/05_train.log 2>&1"
docker compose exec -d notebook sh -c "python src/pipelines/05b_evaluate_test.py --round r2 > reports/ml/r2/05b_test.log 2>&1"
```

Promotion : `05c_promote_champion.py --round r2` compare, dans le registre, la version `@r2` et
la version `@champion` sur le F1 de validation (puis la PR-AUC) ; tous les tours sont validés sur
le même jour 6 entier, la comparaison est donc juste. `@champion` ne bouge que si `@r2` est
strictement meilleur ; l'ancien champion garde l'alias `@previous_champion`. Rapport :
`reports/ml/05c_promotion.json`. `05b --if-needed` sort sans erreur si le test a déjà été évalué
(reprises Airflow).

```bash
docker compose exec notebook python src/pipelines/05c_promote_champion.py --round r2
```

## Seuil d'exploitation (`05d`)

Le seuil du champion (`threshold`, 0,90) maximise le F1 sur la validation, mais laisse environ
4 fausses alertes par machine-heure. `05d_operating_threshold.py --max-false-alerts 2` choisit, sur
la validation seulement, le seuil le plus bas qui tient ce budget (donc le meilleur rappel sous ce
budget), puis lit le test une fois à ce seuil figé. Résultat pour le champion v2 :

| Jour | Seuil | Précision | Rappel | F1 | Fausses alertes / machine-heure |
|---|---:|---:|---:|---:|---:|
| validation | 0,900 (F1 max) | 0,524 | 0,548 | 0,536 | 4,35 |
| validation | 0,938 (budget 2) | 0,663 | 0,447 | 0,534 | 1,99 |
| test | 0,900 (F1 max) | 0,776 | 0,811 | 0,793 | 6,61 |
| test | 0,938 (budget 2) | 0,860 | 0,751 | 0,802 | 3,46 |

Le F1 ne bouge presque pas, et les fausses alertes sont divisées par deux. Le seuil est rangé sur
la version du modèle (tag `operating_threshold`) ; le streaming l'utilise avec
`06c_stream_predict.py --threshold-tag operating_threshold`. Le jour 7 a trois fois plus de
surcharges que le jour 6 : le budget, tenu sur la validation, y donne 3,5 fausses alertes.

```bash
docker compose exec notebook python src/pipelines/05d_operating_threshold.py --max-false-alerts 2
```

Dans MLflow, filtrer `tags.round = 'r2'`, ou comparer les deux tours avec
`tags.round IN ('baseline', 'r2')`.
