# Phase 5 : comparaison sur la validation (jour 6), comparaison `20261220-152426-15a650`

Classement par f1 au seuil choisi sur la validation. Le test (jour 7) n'a pas été lu.

| Candidat | Type | Seuil | PR-AUC | Précision | Rappel | F1 | Fausses alertes / machine-heure |
|---|---|---:|---:|---:|---:|---:|---:|
| arbres-boostes-gbt | modèle | 0.90 | 0.5301 | 0.5175 | 0.5396 | 0.5283 | 4.40 |
| foret-aleatoire | modèle | 0.85 | 0.5095 | 0.5132 | 0.5266 | 0.5198 | 4.37 |
| regression-logistique | modèle | 0.85 | 0.3819 | 0.3882 | 0.5380 | 0.4510 | 7.41 |
| regle-cpu-actuel | règle | 0.50 | 0.1867 | 0.4196 | 0.4110 | 0.4152 | 4.97 |
| regle-cpu-max-5min | règle | 0.50 | 0.1864 | 0.2830 | 0.6266 | 0.3899 | 13.87 |
| regle-cpu-tendance | règle | 0.50 | 0.0487 | 0.1403 | 0.2107 | 0.1685 | 11.28 |
