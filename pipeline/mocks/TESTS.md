# RSMS — Documentation des tests

> Dernière mise à jour : avril 2026

## Vue d'ensemble

Le répertoire `mocks/` contient une suite de tests **pytest** pour valider la qualité des données à chaque couche du pipeline medallion RSMS (bronze → silver → gold → audit).

Les tests sont organisés en deux catégories :

| Catégorie | Données | Fichiers | Exécution |
| --- | --- | --- | --- |
| **Real data** | Tables Unity Catalog (`fe_med_prd`) | `test_real_bronze/silver/gold/audit.py` | Requiert un cluster Databricks |
| **Mock / Sample** | DataFrames en mémoire (3-5 lignes) | `test_transform_sample_data.py` | Tourne en local (PySpark) |

### Lancement

```bash
# Tous les tests real data
pytest mocks/ --ignore=mocks/test_transform_sample_data.py -v

# Tous les tests mock/sample
pytest mocks/ --ignore=mocks/test_real_bronze.py --ignore=mocks/test_real_silver.py --ignore=mocks/test_real_gold.py --ignore=mocks/test_real_audit.py -v

# Via le notebook run_tests : widget test_scope = all | real | mock
```

---

## 1. test_real_bronze.py — Couche Bronze

Valide l'ingestion des fichiers CSV source vers les tables bronze Unity Catalog.

### TestBronzeRowCounts

Compare le nombre de lignes entre le CSV source (Volumes) et la table bronze.
Détecte les pertes de données à l'ingestion.

| Test | Table | Seuil | Remarque |
| --- | --- | --- | --- |
| `test_stands_csv_vs_bronze` | `raw_stands` | Perte ≤ 1 ligne | |
| `test_mounts_csv_vs_bronze` | `raw_mounts` | Perte ≤ 10 lignes | 6 lignes perdues au parsing CSV (connu) |
| `test_manufacters_csv_vs_bronze` | `raw_manufacters` | Perte ≤ 1 ligne | |
| `test_machines_csv_vs_bronze` | `raw_machines` | Exact (0 perte) | |
| `test_sapitems_csv_vs_bronze` | `raw_sapitems` | Perte ≤ 1 ligne | |
| `test_profiles_not_empty` | `raw_profiles` | > 0 lignes | Pas de CSV de référence (streaming) |

### TestBronzeSchemas

Vérifie la présence des colonnes clés dans chaque table bronze.
Détecte un changement de schéma à la source (CSV renommé, colonne supprimée).

| Test | Table | Colonnes vérifiées |
| --- | --- | --- |
| `test_stands_key_columns` | `raw_stands` | `Id`, `LocalDisplayText`, `IsActive`, `MinDiameterWorkingRollTop`, `MaxDiameterWorkingRollTop`, `PassLineTheorical` |
| `test_mounts_key_columns` | `raw_mounts` | `Id`, `DateOfCreation`, `TonCoilToProduce`, `TonCoilProduced`, `RealStartDate`, `RealEndDate`, `IsValidated` |
| `test_manufacters_key_columns` | `raw_manufacters` | `Id`, `GlobalDisplayText`, `IsRollManufacturer` |
| `test_machines_key_columns` | `raw_machines` | `Id`, `LocalDisplayText`, `ManufacturerId`, `RollMaxDiamCapability` |
| `test_sapitems_key_columns` | `raw_sapitems` | `Id`, `BusinessItemIdentifier`, `LifeDuration`, `ManufacturerId` |

### TestBronzeNullPatterns

Vérifie que les patterns de NULLs découverts pendant l'EDA sont toujours présents.
Si un pattern change (ex: une colonne 100% NULL commence à avoir des valeurs), ça peut indiquer un changement de source ou un bug de pipeline.

| Test | Table / Colonne | Pattern attendu |
| --- | --- | --- |
| `test_stands_minwr_mostly_null` | `raw_stands.MinWRDiameterBackupChanging` | > 80% NULL (94% en prod) |
| `test_mounts_isvalidated_mostly_null` | `raw_mounts.IsValidated` | > 90% NULL (98.2% en prod) |
| `test_manufacters_validity_dates_all_null` | `raw_manufacters.StartDateOfValidity`, `EndDateOfValidity` | 100% NULL |
| `test_machines_serial_all_null` | `raw_machines.SerialNumber` | 100% NULL |
| `test_sapitems_serial_all_null` | `raw_sapitems.SAPSerialNumber` | 100% NULL |
| `test_mounts_no_id_zero` | `raw_mounts.Id` | 0 lignes avec Id=0 (fix handle_NULLs) |

---

## 2. test_real_silver.py — Couche Silver

Valide les transformations silver : nettoyage, déduplication, jointures FK, enrichissement.

### TestSilverCardinality

Vérifie l'unicité des clés primaires dans chaque table silver.
Un doublon ici signifie un bug dans la logique de déduplication.

| Test | Tables | Clé vérifiée |
| --- | --- | --- |
| `test_pk_unique` (paramétrisé) | `silver_stands`, `silver_mounts`, `silver_manufacturers`, `silver_machines`, `silver_cylinders` | `Id` — total rows == distinct keys |
| `test_no_null_pk_*` (5 tests) | Idem | `Id IS NOT NULL` pour chaque table |

### TestSilverFKConsistency

Vérifie que chaque clé étrangère dans `silver_profiles_operations` pointe vers un enregistrement valide dans la table de référence.
Un orphelin signifie une jointure cassée.

| Test | FK dans operations | Table de référence | Colonne PK |
| --- | --- | --- | --- |
| `test_cage_in_stands` | `Cage_Associee` | `silver_stands` | `Stand_Name` |
| `test_rectifieuse_in_machines` | `Rectifieuse` | `silver_machines` | `Machine_Name` |
| `test_fabricant_in_manufacturers` | `Fabricant` | `silver_manufacturers` | `Manufacturer_Global_Name` |
| `test_montage_in_mounts` | `Numero_Montage` | `silver_mounts` | `Id` |
| `test_cylindre_in_cylinders` | `Numero_Cylindre` | `silver_cylinders` | `Numero_Cylindre` |

### TestSilverEnriched

Valide la table enrichie `silver_operations_enriched` (résultat de 5+ LEFT JOINs).

| Test | Ce qu'il vérifie |
| --- | --- |
| `test_not_empty` | La table contient des données |
| `test_mount_join_low_null` | `TonCoilProduced` < 50% NULL (jointure mounts fonctionnelle) |
| `test_stand_join_low_null` | `MinDiameterWorkingRollTop` < 10% NULL (jointure stands fonctionnelle) |
| `test_wear_per_ton_exists` | Colonne calculée `Wear_Per_Ton` présente |
| `test_remaining_life_exists` | Colonne calculée `Remaining_Life_Pct` présente |
| `test_tolerance_flag_exists` | Colonne calculée `Diameter_Within_Stand_Tolerance` présente |
| `test_tolerance_flag_values` | Valeurs limitées à `true`, `false` ou `null` |

### TestSilverRelationships

Vérifie la cohérence bidirectionnelle entre rectification et opérations.

| Test | Direction | Seuil |
| --- | --- | --- |
| `test_rectification_keys_in_operations` | rectification → operations | 100% (0 orphelin) |
| `test_operations_mostly_have_rectification` | operations → rectification | > 95% |

---

## 3. test_real_gold.py — Couche Gold

Valide les vues analytiques gold (agrégations, métriques métier).

### TestGoldViewsExist

Smoke test : chaque vue gold doit exister et contenir au moins une ligne.

| Test | Vue |
| --- | --- |
| `test_vw_cylinder_all_not_empty` | `vw_cylinder_all` |
| `test_vw_wear_by_stand_not_empty` | `vw_gold_wear_by_stand` |
| `test_vw_wear_by_manufacturer_not_empty` | `vw_gold_wear_by_manufacturer` |
| `test_vw_cylinder_lifecycle_not_empty` | `vw_gold_cylinder_lifecycle` |
| `test_vw_mount_production_not_empty` | `vw_gold_mount_production` |
| `test_vw_machine_performance_not_empty` | `vw_gold_machine_performance` |

### TestGoldToleranceViolations

Valide la logique métier de la vue `vw_gold_tolerance_violations`.

| Test | Ce qu'il vérifie |
| --- | --- |
| `test_all_rows_are_violations` | La vue ne contient **que** des opérations hors tolérance (`ecart_vs_min < 0` OU `ecart_vs_max < 0`) |
| `test_required_columns` | Colonnes `Numero_Cylindre`, `Cage_Associee`, `Diametre_Centre_Apres_Operation`, `tolerance_min`, `tolerance_max` présentes |

### TestGoldAggregationSanity

Vérifie la cohérence des agrégations : unicité des clés de regroupement et valeurs dans des plages valides.

| Test | Vue | Ce qu'il vérifie |
| --- | --- | --- |
| `test_wear_by_stand_unique_cages` | `vw_gold_wear_by_stand` | 1 ligne par cage |
| `test_wear_by_manufacturer_unique` | `vw_gold_wear_by_manufacturer` | 1 ligne par fabricant |
| `test_cylinder_lifecycle_unique` | `vw_gold_cylinder_lifecycle` | 1 ligne par cylindre |
| `test_mount_production_unique` | `vw_gold_mount_production` | 1 ligne par montage |
| `test_machine_performance_unique` | `vw_gold_machine_performance` | 1 ligne par rectifieuse |
| `test_positive_nb_operations` | `vw_gold_wear_by_stand` | `nb_operations > 0` |
| `test_avg_usure_non_negative` | `vw_gold_wear_by_stand` | `avg_usure_totale >= 0` |
| `test_lifecycle_usure_cumulee_positive` | `vw_gold_cylinder_lifecycle` | `usure_cumulee >= 0` |
| `test_remaining_life_pct_range` | `vw_gold_cylinder_lifecycle` | `remaining_life_pct` entre 0 et 200 |

---

## 4. test_real_audit.py — Tables d'audit

Valide les 4 tables d'audit qui tracent les résultats de validation à chaque exécution du pipeline.

### TestAuditTablesExist

Smoke test : chaque table d'audit contient au moins 1 ligne (le pipeline a écrit des résultats).

| Test | Table |
| --- | --- |
| `test_match_rates_not_empty` | `audit_match_rates` |
| `test_cardinality_not_empty` | `audit_cardinality` |
| `test_relationships_not_empty` | `audit_relationships` |
| `test_enrichment_not_empty` | `audit_enrichment` |

### TestAuditMatchRatesThresholds

Valide les taux de correspondance des jointures (bronze → référentiels).

| Test | Ce qu'il vérifie | Seuil |
| --- | --- | --- |
| `test_latest_run_above_threshold` | Tous les `match_pct` du dernier run | > 95% |
| `test_match_pct_valid_range` | Pas de valeur hors bornes | 0 ≤ `match_pct` ≤ 100 |
| `test_total_equals_matched_plus_unmatched` | Cohérence arithmétique | `total_keys = matched + unmatched` |

### TestAuditCardinalityChecks

Valide l'unicité des clés primaires rapportée par l'audit.

| Test | Ce qu'il vérifie | Seuil |
| --- | --- | --- |
| `test_latest_run_all_ok` | Toutes les tables du dernier run ont `status = 'OK'` | 0 doublons |
| `test_distinct_keys_lte_total` | Invariant logique | `distinct_keys ≤ total_rows` |

### TestAuditRelationships

Valide la couverture bidirectionnelle rectification ↔ operations.

| Test | Direction | Seuil |
| --- | --- | --- |
| `test_rectification_to_ops_100pct` | rectification → operations | Exactement 100% |
| `test_ops_to_rectification_above_95` | operations → rectification | > 95% |

### TestAuditEnrichment

Valide les taux de NULL après les LEFT JOINs dans `silver_operations_enriched`.

| Test | Jointure | Seuil |
| --- | --- | --- |
| `test_mount_join_below_5pct` | `pct_null_mount` | < 5% |
| `test_stand_join_below_5pct` | `pct_null_stand` | < 5% |
| `test_manufacturer_join_below_5pct` | `pct_null_manuf` | < 5% |
| `test_machine_join_below_5pct` | `pct_null_machine` | < 5% |
| `test_cylinder_join_below_10pct` | `pct_null_cylinder` | < 10% (données SAP souvent incomplètes) |
| `test_no_regression_total_rows` | `total_rows` entre 2 runs | Pas de baisse > 5% |

---

## 5. test_transform_sample_data.py — Tests unitaires (mock)

Utilise les DataFrames mock (3-5 lignes) définis dans `mock_data.py` et `mock_audit.py`.
Ne nécessite pas de cluster Databricks — tourne en PySpark local.

### TestBronzeIntegrity

Vérifie que les mocks reproduisent fidèlement les patterns EDA.

| Test | Mock | Ce qu'il vérifie |
| --- | --- | --- |
| `test_raw_stands_row_count` | `raw_stands` | Exactement 3 lignes |
| `test_raw_stands_minwr_mostly_null` | `raw_stands` | `MinWRDiameterBackupChanging` 100% NULL |
| `test_raw_stands_shimruleid_has_one_null` | `raw_stands` | 1 NULL sur `ShimRuleId` (cage F5) |
| `test_raw_mounts_null_id_row` | `raw_mounts` | 4 lignes dont 1 avec `Id=None` |
| `test_raw_manufacters_validity_dates_all_null` | `raw_manufacters` | `StartDateOfValidity`, `EndDateOfValidity` 100% NULL |
| `test_raw_machines_serial_all_null` | `raw_machines` | `SerialNumber`, `RollMinDiamCapability`, `RollMinLengthCapability` 100% NULL |
| `test_raw_sapitems_serial_all_null` | `raw_sapitems` | `SAPSerialNumber` 100% NULL |

### TestSilverFKConsistency

Vérifie la cohérence des FK dans les mocks silver.

| Test | Ce qu'il vérifie |
| --- | --- |
| `test_silver_mounts_no_null_id` | La ligne `Id=None` de bronze est filtrée en silver (3 lignes) |
| `test_operations_cage_in_stands` | `Cage_Associee` ⊂ `silver_stands.Stand_Name` |
| `test_operations_rectifieuse_in_machines` | `Rectifieuse` ⊂ `silver_machines.Machine_Name` |
| `test_operations_fabricant_in_manufacturers` | `Fabricant` ⊂ `silver_manufacturers.Manufacturer_Global_Name` |
| `test_operations_montage_in_mounts` | `Numero_Montage` ⊂ `silver_mounts.Id` |
| `test_operations_cylindre_in_cylinders` | `Numero_Cylindre` ⊂ `silver_cylinders.Numero_Cylindre` |

### TestGoldBusinessLogic

Valide les calculs métier sur les mocks enrichis.

| Test | Ce qu'il vérifie |
| --- | --- |
| `test_tolerance_violation_detected` | CYL1014 (diamètre 350 < min 360) est détecté hors tolérance |
| `test_in_tolerance_rows` | CYL1013 et CYL1015 sont dans la tolérance |
| `test_wear_per_ton_null_when_no_production` | `Wear_Per_Ton = NULL` quand `TonCoilProduced = NULL` |
| `test_remaining_life_null_when_no_duration` | `Remaining_Life_Pct = NULL` quand `LifeDuration = NULL` |
| `test_remaining_life_calculated` | Calcul correct : `(1 - usure/LifeDuration) * 100` |

### TestAuditMatchRates / TestAuditCardinality / TestAuditRelationships / TestAuditEnrichment

Valide la structure et la cohérence des mocks d'audit (2 runs simulés : `run-001` terminé, `run-002` en cours).

---

## Infrastructure

| Fichier | Rôle |
| --- | --- |
| `conftest.py` | Fixtures pytest : session Spark, résolution catalog (`--catalog dev/staging/prod`), fixtures real data + CSV |
| `mock_data.py` | DataFrames mock bronze/silver avec FK cohérentes et edge cases EDA |
| `mock_audit.py` | DataFrames mock des 4 tables audit (2 runs simulés) |
| `pytest_md_report.py` | Plugin pytest : rapport Markdown + conversion HTML + envoi email |
| `run_tests` (notebook) | Orchestrateur : widget `test_scope` (all/real/mock), autodiscovery pytest |
| `reports/` | Rapports `.md` générés après chaque exécution |
