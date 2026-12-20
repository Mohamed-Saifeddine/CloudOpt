# Phase 5 : comparaison sur la validation (jour 6), tour `r2`, comparaison `20261220-160316-c95dba`

Classement par f1 au seuil choisi sur la validation. Le test (jour 7) n'a pas été lu.

| Candidat | Type | Seuil | PR-AUC | Précision | Rappel | F1 | Fausses alertes / machine-heure |
|---|---|---:|---:|---:|---:|---:|---:|
| gbt-lent-r2 | modèle | 0.90 | 0.5405 | 0.5243 | 0.5484 | 0.5361 | 4.35 |
| gbt-profond-r2 | modèle | 0.90 | 0.5346 | 0.5337 | 0.5269 | 0.5303 | 4.02 |
| foret-aleatoire-profonde-r2 | modèle | 0.85 | 0.5192 | 0.4874 | 0.5604 | 0.5214 | 5.15 |
| regression-logistique-r2 | modèle | 0.85 | 0.3841 | 0.3877 | 0.5429 | 0.4523 | 7.49 |
| regle-cpu-actuel-r2 | règle | 0.50 | 0.1867 | 0.4196 | 0.4110 | 0.4152 | 4.97 |
| regle-cpu-max-5min-r2 | règle | 0.50 | 0.1864 | 0.2830 | 0.6266 | 0.3899 | 13.87 |
| regle-cpu-tendance-r2 | règle | 0.50 | 0.0487 | 0.1403 | 0.2107 | 0.1685 | 11.28 |
