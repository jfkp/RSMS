# RSMS — Tests Mock Unit

> Généré le **2026-04-23 08:59:39 UTC** en **69.5s**

## Résumé ❌

| Indicateur | Valeur |
| --- | --- |
| Total tests | **106** |
| Passed | **34** ✅ |
| Failed | **62** ❌ |
| Errors | **0**  |
| Skipped | **10** ⚠️ |
| Durée | **69.5s** |
| Exit code | **1** |

## Détail par fichier

| Fichier | Passed | Failed | Error | Skipped | Total |
| --- | --- | --- | --- | --- | --- |
| `mocks/test_real_audit.py` | 3 | 4 | 0 | 10 | 17 |
| `mocks/test_real_bronze.py` | 0 | 17 | 0 | 0 | 17 |
| `mocks/test_real_gold.py` | 0 | 17 | 0 | 0 | 17 |
| `mocks/test_real_silver.py` | 0 | 24 | 0 | 0 | 24 |
| `mocks/test_transform_sample_data.py` | 31 | 0 | 0 | 0 | 31 |

## Détail des tests

* ❌ `mocks/test_real_audit.py::TestAuditTablesExist::test_match_rates_not_empty` (12.66s)
* ❌ `mocks/test_real_audit.py::TestAuditTablesExist::test_cardinality_not_empty` (1.11s)
* ❌ `mocks/test_real_audit.py::TestAuditTablesExist::test_relationships_not_empty` (0.85s)
* ❌ `mocks/test_real_audit.py::TestAuditTablesExist::test_enrichment_not_empty` (0.80s)
* ⚠️ `mocks/test_real_audit.py::TestAuditMatchRatesThresholds::test_latest_run_above_threshold` (2.19s)
* ✅ `mocks/test_real_audit.py::TestAuditMatchRatesThresholds::test_match_pct_valid_range` (0.74s)
* ✅ `mocks/test_real_audit.py::TestAuditMatchRatesThresholds::test_total_equals_matched_plus_unmatched` (0.49s)
* ⚠️ `mocks/test_real_audit.py::TestAuditCardinalityChecks::test_latest_run_all_ok` (0.36s)
* ✅ `mocks/test_real_audit.py::TestAuditCardinalityChecks::test_distinct_keys_lte_total` (1.20s)
* ⚠️ `mocks/test_real_audit.py::TestAuditRelationships::test_rectification_to_ops_100pct` (0.36s)
* ⚠️ `mocks/test_real_audit.py::TestAuditRelationships::test_ops_to_rectification_above_95` (0.32s)
* ⚠️ `mocks/test_real_audit.py::TestAuditEnrichment::test_mount_join_below_5pct` (0.41s)
* ⚠️ `mocks/test_real_audit.py::TestAuditEnrichment::test_stand_join_below_5pct` (0.28s)
* ⚠️ `mocks/test_real_audit.py::TestAuditEnrichment::test_manufacturer_join_below_5pct` (0.30s)
* ⚠️ `mocks/test_real_audit.py::TestAuditEnrichment::test_machine_join_below_5pct` (0.31s)
* ⚠️ `mocks/test_real_audit.py::TestAuditEnrichment::test_cylinder_join_below_10pct` (0.35s)
* ⚠️ `mocks/test_real_audit.py::TestAuditEnrichment::test_no_regression_total_rows` (0.47s)
* ❌ `mocks/test_real_bronze.py::TestBronzeRowCounts::test_stands_csv_vs_bronze` (14.20s)
* ❌ `mocks/test_real_bronze.py::TestBronzeRowCounts::test_mounts_csv_vs_bronze` (1.77s)
* ❌ `mocks/test_real_bronze.py::TestBronzeRowCounts::test_manufacters_csv_vs_bronze` (0.94s)
* ❌ `mocks/test_real_bronze.py::TestBronzeRowCounts::test_machines_csv_vs_bronze` (1.11s)
* ❌ `mocks/test_real_bronze.py::TestBronzeRowCounts::test_sapitems_csv_vs_bronze` (0.97s)
* ❌ `mocks/test_real_bronze.py::TestBronzeRowCounts::test_profiles_not_empty` (0.13s)
* ❌ `mocks/test_real_bronze.py::TestBronzeSchemas::test_stands_key_columns` (0.10s)
* ❌ `mocks/test_real_bronze.py::TestBronzeSchemas::test_mounts_key_columns` (0.11s)
* ❌ `mocks/test_real_bronze.py::TestBronzeSchemas::test_manufacters_key_columns` (0.09s)
* ❌ `mocks/test_real_bronze.py::TestBronzeSchemas::test_machines_key_columns` (0.11s)
* ❌ `mocks/test_real_bronze.py::TestBronzeSchemas::test_sapitems_key_columns` (0.10s)
* ❌ `mocks/test_real_bronze.py::TestBronzeNullPatterns::test_stands_minwr_mostly_null` (0.11s)
* ❌ `mocks/test_real_bronze.py::TestBronzeNullPatterns::test_mounts_isvalidated_mostly_null` (0.09s)
* ❌ `mocks/test_real_bronze.py::TestBronzeNullPatterns::test_manufacters_validity_dates_all_null` (0.10s)
* ❌ `mocks/test_real_bronze.py::TestBronzeNullPatterns::test_machines_serial_all_null` (0.10s)
* ❌ `mocks/test_real_bronze.py::TestBronzeNullPatterns::test_sapitems_serial_all_null` (0.14s)
* ❌ `mocks/test_real_bronze.py::TestBronzeNullPatterns::test_mounts_no_id_zero` (0.12s)
* ❌ `mocks/test_real_gold.py::TestGoldViewsExist::test_vw_cylinder_all_not_empty` (0.13s)
* ❌ `mocks/test_real_gold.py::TestGoldViewsExist::test_vw_wear_by_stand_not_empty` (0.14s)
* ❌ `mocks/test_real_gold.py::TestGoldViewsExist::test_vw_wear_by_manufacturer_not_empty` (0.13s)
* ❌ `mocks/test_real_gold.py::TestGoldViewsExist::test_vw_cylinder_lifecycle_not_empty` (0.11s)
* ❌ `mocks/test_real_gold.py::TestGoldViewsExist::test_vw_mount_production_not_empty` (0.11s)
* ❌ `mocks/test_real_gold.py::TestGoldViewsExist::test_vw_machine_performance_not_empty` (0.11s)
* ❌ `mocks/test_real_gold.py::TestGoldToleranceViolations::test_all_rows_are_violations` (0.13s)
* ❌ `mocks/test_real_gold.py::TestGoldToleranceViolations::test_required_columns` (0.09s)
* ❌ `mocks/test_real_gold.py::TestGoldAggregationSanity::test_wear_by_stand_unique_cages` (0.10s)
* ❌ `mocks/test_real_gold.py::TestGoldAggregationSanity::test_wear_by_manufacturer_unique` (0.11s)
* ❌ `mocks/test_real_gold.py::TestGoldAggregationSanity::test_cylinder_lifecycle_unique` (0.10s)
* ❌ `mocks/test_real_gold.py::TestGoldAggregationSanity::test_mount_production_unique` (0.12s)
* ❌ `mocks/test_real_gold.py::TestGoldAggregationSanity::test_machine_performance_unique` (0.10s)
* ❌ `mocks/test_real_gold.py::TestGoldAggregationSanity::test_positive_nb_operations` (0.14s)
* ❌ `mocks/test_real_gold.py::TestGoldAggregationSanity::test_avg_usure_non_negative` (0.10s)
* ❌ `mocks/test_real_gold.py::TestGoldAggregationSanity::test_lifecycle_usure_cumulee_positive` (0.11s)
* ❌ `mocks/test_real_gold.py::TestGoldAggregationSanity::test_remaining_life_pct_range` (0.11s)
* ❌ `mocks/test_real_silver.py::TestSilverCardinality::test_pk_unique[real_silver_stands-Id]` (0.12s)
* ❌ `mocks/test_real_silver.py::TestSilverCardinality::test_pk_unique[real_silver_mounts-Id]` (0.13s)
* ❌ `mocks/test_real_silver.py::TestSilverCardinality::test_pk_unique[real_silver_manufacturers-Id]` (0.11s)
* ❌ `mocks/test_real_silver.py::TestSilverCardinality::test_pk_unique[real_silver_machines-Id]` (0.13s)
* ❌ `mocks/test_real_silver.py::TestSilverCardinality::test_pk_unique[real_silver_cylinders-Id]` (0.13s)
* ❌ `mocks/test_real_silver.py::TestSilverCardinality::test_no_null_pk_stands` (0.11s)
* ❌ `mocks/test_real_silver.py::TestSilverCardinality::test_no_null_pk_mounts` (0.11s)
* ❌ `mocks/test_real_silver.py::TestSilverCardinality::test_no_null_pk_manufacturers` (0.11s)
* ❌ `mocks/test_real_silver.py::TestSilverCardinality::test_no_null_pk_machines` (0.09s)
* ❌ `mocks/test_real_silver.py::TestSilverCardinality::test_no_null_pk_cylinders` (0.11s)
* ❌ `mocks/test_real_silver.py::TestSilverFKConsistency::test_cage_in_stands` (0.10s)
* ❌ `mocks/test_real_silver.py::TestSilverFKConsistency::test_rectifieuse_in_machines` (0.13s)
* ❌ `mocks/test_real_silver.py::TestSilverFKConsistency::test_fabricant_in_manufacturers` (0.11s)
* ❌ `mocks/test_real_silver.py::TestSilverFKConsistency::test_montage_in_mounts` (0.09s)
* ❌ `mocks/test_real_silver.py::TestSilverFKConsistency::test_cylindre_in_cylinders` (0.09s)
* ❌ `mocks/test_real_silver.py::TestSilverEnriched::test_not_empty` (0.11s)
* ❌ `mocks/test_real_silver.py::TestSilverEnriched::test_mount_join_low_null` (0.11s)
* ❌ `mocks/test_real_silver.py::TestSilverEnriched::test_stand_join_low_null` (0.10s)
* ❌ `mocks/test_real_silver.py::TestSilverEnriched::test_wear_per_ton_exists` (0.08s)
* ❌ `mocks/test_real_silver.py::TestSilverEnriched::test_remaining_life_exists` (0.09s)
* ❌ `mocks/test_real_silver.py::TestSilverEnriched::test_tolerance_flag_exists` (0.09s)
* ❌ `mocks/test_real_silver.py::TestSilverEnriched::test_tolerance_flag_values` (0.12s)
* ❌ `mocks/test_real_silver.py::TestSilverRelationships::test_rectification_keys_in_operations` (0.12s)
* ❌ `mocks/test_real_silver.py::TestSilverRelationships::test_operations_mostly_have_rectification` (0.17s)
* ✅ `mocks/test_transform_sample_data.py::TestBronzeIntegrity::test_raw_stands_row_count` (0.44s)
* ✅ `mocks/test_transform_sample_data.py::TestBronzeIntegrity::test_raw_stands_minwr_mostly_null` (0.33s)
* ✅ `mocks/test_transform_sample_data.py::TestBronzeIntegrity::test_raw_stands_shimruleid_has_one_null` (0.25s)
* ✅ `mocks/test_transform_sample_data.py::TestBronzeIntegrity::test_raw_mounts_null_id_row` (0.51s)
* ✅ `mocks/test_transform_sample_data.py::TestBronzeIntegrity::test_raw_manufacters_validity_dates_all_null` (0.37s)
* ✅ `mocks/test_transform_sample_data.py::TestBronzeIntegrity::test_raw_machines_serial_all_null` (0.59s)
* ✅ `mocks/test_transform_sample_data.py::TestBronzeIntegrity::test_raw_sapitems_serial_all_null` (0.20s)
* ✅ `mocks/test_transform_sample_data.py::TestSilverFKConsistency::test_silver_mounts_no_null_id` (0.41s)
* ✅ `mocks/test_transform_sample_data.py::TestSilverFKConsistency::test_operations_cage_in_stands` (0.20s)
* ✅ `mocks/test_transform_sample_data.py::TestSilverFKConsistency::test_operations_rectifieuse_in_machines` (0.16s)
* ✅ `mocks/test_transform_sample_data.py::TestSilverFKConsistency::test_operations_fabricant_in_manufacturers` (0.17s)
* ✅ `mocks/test_transform_sample_data.py::TestSilverFKConsistency::test_operations_montage_in_mounts` (0.15s)
* ✅ `mocks/test_transform_sample_data.py::TestSilverFKConsistency::test_operations_cylindre_in_cylinders` (0.19s)
* ✅ `mocks/test_transform_sample_data.py::TestGoldBusinessLogic::test_tolerance_violation_detected` (0.37s)
* ✅ `mocks/test_transform_sample_data.py::TestGoldBusinessLogic::test_in_tolerance_rows` (0.23s)
* ✅ `mocks/test_transform_sample_data.py::TestGoldBusinessLogic::test_wear_per_ton_null_when_no_production` (0.10s)
* ✅ `mocks/test_transform_sample_data.py::TestGoldBusinessLogic::test_remaining_life_null_when_no_duration` (0.08s)
* ✅ `mocks/test_transform_sample_data.py::TestGoldBusinessLogic::test_remaining_life_calculated` (0.09s)
* ✅ `mocks/test_transform_sample_data.py::TestAuditMatchRates::test_two_runs_present` (0.94s)
* ✅ `mocks/test_transform_sample_data.py::TestAuditMatchRates::test_completed_run_has_run_end` (0.35s)
* ✅ `mocks/test_transform_sample_data.py::TestAuditMatchRates::test_in_progress_run_has_no_run_end` (0.22s)
* ✅ `mocks/test_transform_sample_data.py::TestAuditMatchRates::test_match_pct_range` (0.22s)
* ✅ `mocks/test_transform_sample_data.py::TestAuditMatchRates::test_unmatched_detected` (0.09s)
* ✅ `mocks/test_transform_sample_data.py::TestAuditCardinality::test_warn_on_duplicate` (0.08s)
* ✅ `mocks/test_transform_sample_data.py::TestAuditCardinality::test_ok_when_unique` (0.19s)
* ✅ `mocks/test_transform_sample_data.py::TestAuditRelationships::test_both_directions` (0.23s)
* ✅ `mocks/test_transform_sample_data.py::TestAuditRelationships::test_orphans_in_ops_to_rect` (0.10s)
* ✅ `mocks/test_transform_sample_data.py::TestAuditEnrichment::test_row_count` (0.26s)
* ✅ `mocks/test_transform_sample_data.py::TestAuditEnrichment::test_perfect_joins_zero_null` (0.08s)
* ✅ `mocks/test_transform_sample_data.py::TestAuditEnrichment::test_cylinder_join_has_orphans` (0.09s)
* ✅ `mocks/test_transform_sample_data.py::TestAuditEnrichment::test_calculated_nulls_present` (0.09s)

## ❌ Détail des échecs

### `mocks/test_real_audit.py::TestAuditTablesExist::test_match_rates_not_empty`

**Statut** : failed (12.66s)

```
[1m[31mmocks/test_real_audit.py[0m:16: in test_match_rates_not_empty
    [0m[94massert[39;49;00m real_audit_match_rates.count() > [94m0[39;49;00m, [33m"[39;49;00m[33maudit_match_rates is empty[39;49;00m[33m"[39;49;00m[90m[39;49;00m
[1m[31mE   AssertionError: audit_match_rates is empty[0m
[1m[31mE   assert 0 > 0[0m
[1m[31mE    +  where 0 = count()[0m
[1m[31mE    +    where count = DataFrame[run_id: string, run_timestamp: timestamp, run_end: timestamp, notebook: string, layer: string, relation: string, join_key: string, total_keys: bigint, matched: bigint, unmatched: bigint, match_pct: decimal(5,1)].count[0m
```

### `mocks/test_real_audit.py::TestAuditTablesExist::test_cardinality_not_empty`

**Statut** : failed (1.11s)

```
[1m[31mmocks/test_real_audit.py[0m:19: in test_cardinality_not_empty
    [0m[94massert[39;49;00m real_audit_cardinality.count() > [94m0[39;49;00m, [33m"[39;49;00m[33maudit_cardinality is empty[39;49;00m[33m"[39;49;00m[90m[39;49;00m
[1m[31mE   AssertionError: audit_cardinality is empty[0m
[1m[31mE   assert 0 > 0[0m
[1m[31mE    +  where 0 = count()[0m
[1m[31mE    +    where count = DataFrame[run_id: string, run_timestamp: timestamp, run_end: timestamp, notebook: string, layer: string, table_name: string, column_name: string, total_rows: bigint, distinct_keys: bigint, status: string].count[0m
```

### `mocks/test_real_audit.py::TestAuditTablesExist::test_relationships_not_empty`

**Statut** : failed (0.85s)

```
[1m[31mmocks/test_real_audit.py[0m:22: in test_relationships_not_empty
    [0m[94massert[39;49;00m real_audit_relationships.count() > [94m0[39;49;00m, [33m"[39;49;00m[33maudit_relationships is empty[39;49;00m[33m"[39;49;00m[90m[39;49;00m
[1m[31mE   AssertionError: audit_relationships is empty[0m
[1m[31mE   assert 0 > 0[0m
[1m[31mE    +  where 0 = count()[0m
[1m[31mE    +    where count = DataFrame[run_id: string, run_timestamp: timestamp, run_end: timestamp, notebook: string, direction: string, total_keys: bigint, matched: bigint, orphans: bigint, match_pct: decimal(5,1)].count[0m
```

### `mocks/test_real_audit.py::TestAuditTablesExist::test_enrichment_not_empty`

**Statut** : failed (0.80s)

```
[1m[31mmocks/test_real_audit.py[0m:25: in test_enrichment_not_empty
    [0m[94massert[39;49;00m real_audit_enrichment.count() > [94m0[39;49;00m, [33m"[39;49;00m[33maudit_enrichment is empty[39;49;00m[33m"[39;49;00m[90m[39;49;00m
[1m[31mE   AssertionError: audit_enrichment is empty[0m
[1m[31mE   assert 0 > 0[0m
[1m[31mE    +  where 0 = count()[0m
[1m[31mE    +    where count = DataFrame[run_id: string, run_timestamp: timestamp, run_end: timestamp, notebook: string, total_rows: bigint, null_mount_join: bigint, pct_null_mount: decimal(5,1), null_stand_join: bigint, pct_null_stand: decimal(5,1), null_manuf_join: bigint, pct_null_manuf: decimal(5,1), null_machine_join: bigint, pct_null_machine: decimal(5,1), null_cylinder_join: bigint, pct_null_cylinder: decimal(5,1), null_wear_per_ton: bigint, null_remaining_life: bigint, null_tolerance_flag: bigint].count[0m
```

### `mocks/test_real_bronze.py::TestBronzeRowCounts::test_stands_csv_vs_bronze`

**Statut** : failed (14.20s)

```
[1m[31mmocks/test_real_bronze.py[0m:17: in test_stands_csv_vs_bronze
    [0mbrz_n = real_raw_stands.count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`bronze`.`raw_stands` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'Aggregate [unresolvedal
... (tronqué)
```

### `mocks/test_real_bronze.py::TestBronzeRowCounts::test_mounts_csv_vs_bronze`

**Statut** : failed (1.77s)

```
[1m[31mmocks/test_real_bronze.py[0m:23: in test_mounts_csv_vs_bronze
    [0mbrz_n = real_raw_mounts.count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`bronze`.`raw_mounts` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'Aggregate [unresolvedal
... (tronqué)
```

### `mocks/test_real_bronze.py::TestBronzeRowCounts::test_manufacters_csv_vs_bronze`

**Statut** : failed (0.94s)

```
[1m[31mmocks/test_real_bronze.py[0m:30: in test_manufacters_csv_vs_bronze
    [0mbrz_n = real_raw_manufacters.count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`bronze`.`raw_manufacters` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'Aggregat
... (tronqué)
```

### `mocks/test_real_bronze.py::TestBronzeRowCounts::test_machines_csv_vs_bronze`

**Statut** : failed (1.11s)

```
[1m[31mmocks/test_real_bronze.py[0m:36: in test_machines_csv_vs_bronze
    [0mbrz_n = real_raw_machines.count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`bronze`.`raw_machines` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'Aggregate [unreso
... (tronqué)
```

### `mocks/test_real_bronze.py::TestBronzeRowCounts::test_sapitems_csv_vs_bronze`

**Statut** : failed (0.97s)

```
[1m[31mmocks/test_real_bronze.py[0m:42: in test_sapitems_csv_vs_bronze
    [0mbrz_n = real_raw_sapitems.count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`bronze`.`raw_sapitems` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'Aggregate [unreso
... (tronqué)
```

### `mocks/test_real_bronze.py::TestBronzeRowCounts::test_profiles_not_empty`

**Statut** : failed (0.13s)

```
[1m[31mmocks/test_real_bronze.py[0m:47: in test_profiles_not_empty
    [0m[94massert[39;49;00m real_raw_profiles.count() > [94m0[39;49;00m, [33m"[39;49;00m[33mraw_profiles is empty[39;49;00m[33m"[39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`bronze`.`raw_profiles` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on dr
... (tronqué)
```

### `mocks/test_real_bronze.py::TestBronzeSchemas::test_stands_key_columns`

**Statut** : failed (0.10s)

```
[1m[31mmocks/test_real_bronze.py[0m:58: in test_stands_key_columns
    [0mcols = [96mset[39;49;00m(real_raw_stands.columns)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:309: in columns
    [0m[94mreturn[39;49;00m [field.name [94mfor[39;49;00m field [95min[39;49;00m [96mself[39;49;00m._schema.fields][90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1970: in _schema
    [0m[96mself[39;49;00m._cached_schema = [96mself[39;49;00m._session.client.schema(query)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1546: in schema
    [0mschema = [96mself[39;49;00m._analyze(method=[33m"[39;49;00m[33mschema[39;49;00m[33m"[39;49;00m, plan=plan).schema[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1859: in _analyze
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`bronze`.`raw_stands` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'UnresolvedRelation [fe_med_prd, bronze, raw_stands], [], false[0m
[1m[31mE   [0m
[1m[31mE   [0m
[1m[31mE   JVM stacktrace:[0m
[1m[31mE   org.apache.spark.sql.catalyst.ExtendedAn
... (tronqué)
```

### `mocks/test_real_bronze.py::TestBronzeSchemas::test_mounts_key_columns`

**Statut** : failed (0.11s)

```
[1m[31mmocks/test_real_bronze.py[0m:64: in test_mounts_key_columns
    [0mcols = [96mset[39;49;00m(real_raw_mounts.columns)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:309: in columns
    [0m[94mreturn[39;49;00m [field.name [94mfor[39;49;00m field [95min[39;49;00m [96mself[39;49;00m._schema.fields][90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1970: in _schema
    [0m[96mself[39;49;00m._cached_schema = [96mself[39;49;00m._session.client.schema(query)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1546: in schema
    [0mschema = [96mself[39;49;00m._analyze(method=[33m"[39;49;00m[33mschema[39;49;00m[33m"[39;49;00m, plan=plan).schema[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1859: in _analyze
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`bronze`.`raw_mounts` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'UnresolvedRelation [fe_med_prd, bronze, raw_mounts], [], false[0m
[1m[31mE   [0m
[1m[31mE   [0m
[1m[31mE   JVM stacktrace:[0m
[1m[31mE   org.apache.spark.sql.catalyst.ExtendedAn
... (tronqué)
```

### `mocks/test_real_bronze.py::TestBronzeSchemas::test_manufacters_key_columns`

**Statut** : failed (0.09s)

```
[1m[31mmocks/test_real_bronze.py[0m:70: in test_manufacters_key_columns
    [0mcols = [96mset[39;49;00m(real_raw_manufacters.columns)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:309: in columns
    [0m[94mreturn[39;49;00m [field.name [94mfor[39;49;00m field [95min[39;49;00m [96mself[39;49;00m._schema.fields][90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1970: in _schema
    [0m[96mself[39;49;00m._cached_schema = [96mself[39;49;00m._session.client.schema(query)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1546: in schema
    [0mschema = [96mself[39;49;00m._analyze(method=[33m"[39;49;00m[33mschema[39;49;00m[33m"[39;49;00m, plan=plan).schema[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1859: in _analyze
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`bronze`.`raw_manufacters` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'UnresolvedRelation [fe_med_prd, bronze, raw_manufacters], [], false[0m
[1m[31mE   [0m
[1m[31mE   [0m
[1m[31mE   JVM stacktrace:[0m
[1m[31mE   org.apache.spark.sql
... (tronqué)
```

### `mocks/test_real_bronze.py::TestBronzeSchemas::test_machines_key_columns`

**Statut** : failed (0.11s)

```
[1m[31mmocks/test_real_bronze.py[0m:75: in test_machines_key_columns
    [0mcols = [96mset[39;49;00m(real_raw_machines.columns)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:309: in columns
    [0m[94mreturn[39;49;00m [field.name [94mfor[39;49;00m field [95min[39;49;00m [96mself[39;49;00m._schema.fields][90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1970: in _schema
    [0m[96mself[39;49;00m._cached_schema = [96mself[39;49;00m._session.client.schema(query)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1546: in schema
    [0mschema = [96mself[39;49;00m._analyze(method=[33m"[39;49;00m[33mschema[39;49;00m[33m"[39;49;00m, plan=plan).schema[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1859: in _analyze
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`bronze`.`raw_machines` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'UnresolvedRelation [fe_med_prd, bronze, raw_machines], [], false[0m
[1m[31mE   [0m
[1m[31mE   [0m
[1m[31mE   JVM stacktrace:[0m
[1m[31mE   org.apache.spark.sql.catalyst.Ex
... (tronqué)
```

### `mocks/test_real_bronze.py::TestBronzeSchemas::test_sapitems_key_columns`

**Statut** : failed (0.10s)

```
[1m[31mmocks/test_real_bronze.py[0m:80: in test_sapitems_key_columns
    [0mcols = [96mset[39;49;00m(real_raw_sapitems.columns)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:309: in columns
    [0m[94mreturn[39;49;00m [field.name [94mfor[39;49;00m field [95min[39;49;00m [96mself[39;49;00m._schema.fields][90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1970: in _schema
    [0m[96mself[39;49;00m._cached_schema = [96mself[39;49;00m._session.client.schema(query)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1546: in schema
    [0mschema = [96mself[39;49;00m._analyze(method=[33m"[39;49;00m[33mschema[39;49;00m[33m"[39;49;00m, plan=plan).schema[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1859: in _analyze
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`bronze`.`raw_sapitems` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'UnresolvedRelation [fe_med_prd, bronze, raw_sapitems], [], false[0m
[1m[31mE   [0m
[1m[31mE   [0m
[1m[31mE   JVM stacktrace:[0m
[1m[31mE   org.apache.spark.sql.catalyst.Ex
... (tronqué)
```

### `mocks/test_real_bronze.py::TestBronzeNullPatterns::test_stands_minwr_mostly_null`

**Statut** : failed (0.11s)

```
[1m[31mmocks/test_real_bronze.py[0m:94: in test_stands_minwr_mostly_null
    [0mtotal = real_raw_stands.count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`bronze`.`raw_stands` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'Aggregate [unresolv
... (tronqué)
```

### `mocks/test_real_bronze.py::TestBronzeNullPatterns::test_mounts_isvalidated_mostly_null`

**Statut** : failed (0.09s)

```
[1m[31mmocks/test_real_bronze.py[0m:101: in test_mounts_isvalidated_mostly_null
    [0mtotal = real_raw_mounts.count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`bronze`.`raw_mounts` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'Aggregate [u
... (tronqué)
```

### `mocks/test_real_bronze.py::TestBronzeNullPatterns::test_manufacters_validity_dates_all_null`

**Statut** : failed (0.10s)

```
[1m[31mmocks/test_real_bronze.py[0m:108: in test_manufacters_validity_dates_all_null
    [0mtotal = real_raw_manufacters.count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`bronze`.`raw_manufacters` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE 
... (tronqué)
```

### `mocks/test_real_bronze.py::TestBronzeNullPatterns::test_machines_serial_all_null`

**Statut** : failed (0.10s)

```
[1m[31mmocks/test_real_bronze.py[0m:115: in test_machines_serial_all_null
    [0mnon_null = real_raw_machines.filter([33m"[39;49;00m[33mSerialNumber IS NOT NULL[39;49;00m[33m"[39;49;00m).count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`bronze`.`raw_machines` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIE
... (tronqué)
```

### `mocks/test_real_bronze.py::TestBronzeNullPatterns::test_sapitems_serial_all_null`

**Statut** : failed (0.14s)

```
[1m[31mmocks/test_real_bronze.py[0m:120: in test_sapitems_serial_all_null
    [0mnon_null = real_raw_sapitems.filter([33m"[39;49;00m[33mSAPSerialNumber IS NOT NULL[39;49;00m[33m"[39;49;00m).count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`bronze`.`raw_sapitems` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP 
... (tronqué)
```

### `mocks/test_real_bronze.py::TestBronzeNullPatterns::test_mounts_no_id_zero`

**Statut** : failed (0.12s)

```
[1m[31mmocks/test_real_bronze.py[0m:125: in test_mounts_no_id_zero
    [0mzero_ids = real_raw_mounts.filter([33m"[39;49;00m[33mId = 0[39;49;00m[33m"[39;49;00m).count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`bronze`.`raw_mounts` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF 
... (tronqué)
```

### `mocks/test_real_gold.py::TestGoldViewsExist::test_vw_cylinder_all_not_empty`

**Statut** : failed (0.13s)

```
[1m[31mmocks/test_real_gold.py[0m:16: in test_vw_cylinder_all_not_empty
    [0m[94massert[39;49;00m real_vw_cylinder_all.count() > [94m0[39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`gold`.`vw_cylinder_all` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42
... (tronqué)
```

### `mocks/test_real_gold.py::TestGoldViewsExist::test_vw_wear_by_stand_not_empty`

**Statut** : failed (0.14s)

```
[1m[31mmocks/test_real_gold.py[0m:19: in test_vw_wear_by_stand_not_empty
    [0m[94massert[39;49;00m real_vw_wear_by_stand.count() > [94m0[39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`gold`.`vw_gold_wear_by_stand` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLS
... (tronqué)
```

### `mocks/test_real_gold.py::TestGoldViewsExist::test_vw_wear_by_manufacturer_not_empty`

**Statut** : failed (0.13s)

```
[1m[31mmocks/test_real_gold.py[0m:22: in test_vw_wear_by_manufacturer_not_empty
    [0m[94massert[39;49;00m real_vw_wear_by_manufacturer.count() > [94m0[39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`gold`.`vw_gold_wear_by_manufacturer` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP 
... (tronqué)
```

### `mocks/test_real_gold.py::TestGoldViewsExist::test_vw_cylinder_lifecycle_not_empty`

**Statut** : failed (0.11s)

```
[1m[31mmocks/test_real_gold.py[0m:25: in test_vw_cylinder_lifecycle_not_empty
    [0m[94massert[39;49;00m real_vw_cylinder_lifecycle.count() > [94m0[39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`gold`.`vw_gold_cylinder_lifecycle` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE 
... (tronqué)
```

### `mocks/test_real_gold.py::TestGoldViewsExist::test_vw_mount_production_not_empty`

**Statut** : failed (0.11s)

```
[1m[31mmocks/test_real_gold.py[0m:28: in test_vw_mount_production_not_empty
    [0m[94massert[39;49;00m real_vw_mount_production.count() > [94m0[39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`gold`.`vw_gold_mount_production` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXI
... (tronqué)
```

### `mocks/test_real_gold.py::TestGoldViewsExist::test_vw_machine_performance_not_empty`

**Statut** : failed (0.11s)

```
[1m[31mmocks/test_real_gold.py[0m:31: in test_vw_machine_performance_not_empty
    [0m[94massert[39;49;00m real_vw_machine_performance.count() > [94m0[39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`gold`.`vw_gold_machine_performance` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TAB
... (tronqué)
```

### `mocks/test_real_gold.py::TestGoldToleranceViolations::test_all_rows_are_violations`

**Statut** : failed (0.13s)

```
[1m[31mmocks/test_real_gold.py[0m:43: in test_all_rows_are_violations
    [0mtotal = real_vw_tolerance_violations.count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`gold`.`vw_gold_tolerance_violations` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[3
... (tronqué)
```

### `mocks/test_real_gold.py::TestGoldToleranceViolations::test_required_columns`

**Statut** : failed (0.09s)

```
[1m[31mmocks/test_real_gold.py[0m:55: in test_required_columns
    [0mcols = [96mset[39;49;00m(real_vw_tolerance_violations.columns)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:309: in columns
    [0m[94mreturn[39;49;00m [field.name [94mfor[39;49;00m field [95min[39;49;00m [96mself[39;49;00m._schema.fields][90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1970: in _schema
    [0m[96mself[39;49;00m._cached_schema = [96mself[39;49;00m._session.client.schema(query)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1546: in schema
    [0mschema = [96mself[39;49;00m._analyze(method=[33m"[39;49;00m[33mschema[39;49;00m[33m"[39;49;00m, plan=plan).schema[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1859: in _analyze
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`gold`.`vw_gold_tolerance_violations` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'UnresolvedRelation [fe_med_prd, gold, vw_gold_tolerance_violations], [], false[0m
[1m[31mE   [0m
[1m[31mE   [0m
[1m[31mE   JVM stacktrace:[0m
[1m[31mE  
... (tronqué)
```

### `mocks/test_real_gold.py::TestGoldAggregationSanity::test_wear_by_stand_unique_cages`

**Statut** : failed (0.10s)

```
[1m[31mmocks/test_real_gold.py[0m:70: in test_wear_by_stand_unique_cages
    [0mtotal = real_vw_wear_by_stand.count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`gold`.`vw_gold_wear_by_stand` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'Aggr
... (tronqué)
```

### `mocks/test_real_gold.py::TestGoldAggregationSanity::test_wear_by_manufacturer_unique`

**Statut** : failed (0.11s)

```
[1m[31mmocks/test_real_gold.py[0m:75: in test_wear_by_manufacturer_unique
    [0mtotal = real_vw_wear_by_manufacturer.count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`gold`.`vw_gold_wear_by_manufacturer` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1
... (tronqué)
```

### `mocks/test_real_gold.py::TestGoldAggregationSanity::test_cylinder_lifecycle_unique`

**Statut** : failed (0.10s)

```
[1m[31mmocks/test_real_gold.py[0m:80: in test_cylinder_lifecycle_unique
    [0mtotal = real_vw_cylinder_lifecycle.count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`gold`.`vw_gold_cylinder_lifecycle` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31m
... (tronqué)
```

### `mocks/test_real_gold.py::TestGoldAggregationSanity::test_mount_production_unique`

**Statut** : failed (0.12s)

```
[1m[31mmocks/test_real_gold.py[0m:85: in test_mount_production_unique
    [0mtotal = real_vw_mount_production.count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`gold`.`vw_gold_mount_production` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'A
... (tronqué)
```

### `mocks/test_real_gold.py::TestGoldAggregationSanity::test_machine_performance_unique`

**Statut** : failed (0.10s)

```
[1m[31mmocks/test_real_gold.py[0m:90: in test_machine_performance_unique
    [0mtotal = real_vw_machine_performance.count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`gold`.`vw_gold_machine_performance` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[
... (tronqué)
```

### `mocks/test_real_gold.py::TestGoldAggregationSanity::test_positive_nb_operations`

**Statut** : failed (0.14s)

```
[1m[31mmocks/test_real_gold.py[0m:96: in test_positive_nb_operations
    [0minvalid = real_vw_wear_by_stand.filter([33m"[39;49;00m[33mnb_operations <= 0[39;49;00m[33m"[39;49;00m).count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`gold`.`vw_gold_wear_by_stand` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW
... (tronqué)
```

### `mocks/test_real_gold.py::TestGoldAggregationSanity::test_avg_usure_non_negative`

**Statut** : failed (0.10s)

```
[1m[31mmocks/test_real_gold.py[0m:101: in test_avg_usure_non_negative
    [0minvalid = real_vw_wear_by_stand.filter([33m"[39;49;00m[33mavg_usure_totale < 0[39;49;00m[33m"[39;49;00m).count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`gold`.`vw_gold_wear_by_stand` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP V
... (tronqué)
```

### `mocks/test_real_gold.py::TestGoldAggregationSanity::test_lifecycle_usure_cumulee_positive`

**Statut** : failed (0.11s)

```
[1m[31mmocks/test_real_gold.py[0m:108: in test_lifecycle_usure_cumulee_positive
    [0m).count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`gold`.`vw_gold_cylinder_lifecycle` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'Aggregate [unresolve
... (tronqué)
```

### `mocks/test_real_gold.py::TestGoldAggregationSanity::test_remaining_life_pct_range`

**Statut** : failed (0.11s)

```
[1m[31mmocks/test_real_gold.py[0m:115: in test_remaining_life_pct_range
    [0m).count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`gold`.`vw_gold_cylinder_lifecycle` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'Aggregate [unresolvedalias(c
... (tronqué)
```

### `mocks/test_real_silver.py::TestSilverCardinality::test_pk_unique[real_silver_stands-Id]`

**Statut** : failed (0.12s)

```
[1m[31mmocks/test_real_silver.py[0m:24: in test_pk_unique
    [0mtotal = df.count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`silver`.`silver_stands` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'Aggregate [unresolvedalias(count(1))][0m
[
... (tronqué)
```

### `mocks/test_real_silver.py::TestSilverCardinality::test_pk_unique[real_silver_mounts-Id]`

**Statut** : failed (0.13s)

```
[1m[31mmocks/test_real_silver.py[0m:24: in test_pk_unique
    [0mtotal = df.count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`silver`.`silver_mounts` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'Aggregate [unresolvedalias(count(1))][0m
[
... (tronqué)
```

### `mocks/test_real_silver.py::TestSilverCardinality::test_pk_unique[real_silver_manufacturers-Id]`

**Statut** : failed (0.11s)

```
[1m[31mmocks/test_real_silver.py[0m:24: in test_pk_unique
    [0mtotal = df.count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`silver`.`silver_manufacturers` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'Aggregate [unresolvedalias(count(1))]
... (tronqué)
```

### `mocks/test_real_silver.py::TestSilverCardinality::test_pk_unique[real_silver_machines-Id]`

**Statut** : failed (0.13s)

```
[1m[31mmocks/test_real_silver.py[0m:24: in test_pk_unique
    [0mtotal = df.count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`silver`.`silver_machines` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'Aggregate [unresolvedalias(count(1))][0m

... (tronqué)
```

### `mocks/test_real_silver.py::TestSilverCardinality::test_pk_unique[real_silver_cylinders-Id]`

**Statut** : failed (0.13s)

```
[1m[31mmocks/test_real_silver.py[0m:24: in test_pk_unique
    [0mtotal = df.count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`silver`.`silver_cylinders` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'Aggregate [unresolvedalias(count(1))][0m
... (tronqué)
```

### `mocks/test_real_silver.py::TestSilverCardinality::test_no_null_pk_stands`

**Statut** : failed (0.11s)

```
[1m[31mmocks/test_real_silver.py[0m:29: in test_no_null_pk_stands
    [0m[94massert[39;49;00m real_silver_stands.filter([33m"[39;49;00m[33mId IS NULL[39;49;00m[33m"[39;49;00m).count() == [94m0[39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`silver`.`silver_stands` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop
... (tronqué)
```

### `mocks/test_real_silver.py::TestSilverCardinality::test_no_null_pk_mounts`

**Statut** : failed (0.11s)

```
[1m[31mmocks/test_real_silver.py[0m:33: in test_no_null_pk_mounts
    [0m[94massert[39;49;00m real_silver_mounts.filter([33m"[39;49;00m[33mId IS NULL[39;49;00m[33m"[39;49;00m).count() == [94m0[39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`silver`.`silver_mounts` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop
... (tronqué)
```

### `mocks/test_real_silver.py::TestSilverCardinality::test_no_null_pk_manufacturers`

**Statut** : failed (0.11s)

```
[1m[31mmocks/test_real_silver.py[0m:36: in test_no_null_pk_manufacturers
    [0m[94massert[39;49;00m real_silver_manufacturers.filter([33m"[39;49;00m[33mId IS NULL[39;49;00m[33m"[39;49;00m).count() == [94m0[39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`silver`.`silver_manufacturers` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To toler
... (tronqué)
```

### `mocks/test_real_silver.py::TestSilverCardinality::test_no_null_pk_machines`

**Statut** : failed (0.09s)

```
[1m[31mmocks/test_real_silver.py[0m:39: in test_no_null_pk_machines
    [0m[94massert[39;49;00m real_silver_machines.filter([33m"[39;49;00m[33mId IS NULL[39;49;00m[33m"[39;49;00m).count() == [94m0[39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`silver`.`silver_machines` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error o
... (tronqué)
```

### `mocks/test_real_silver.py::TestSilverCardinality::test_no_null_pk_cylinders`

**Statut** : failed (0.11s)

```
[1m[31mmocks/test_real_silver.py[0m:42: in test_no_null_pk_cylinders
    [0m[94massert[39;49;00m real_silver_cylinders.filter([33m"[39;49;00m[33mId IS NULL[39;49;00m[33m"[39;49;00m).count() == [94m0[39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`silver`.`silver_cylinders` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the erro
... (tronqué)
```

### `mocks/test_real_silver.py::TestSilverFKConsistency::test_cage_in_stands`

**Statut** : failed (0.10s)

```
[1m[31mmocks/test_real_silver.py[0m:53: in test_cage_in_stands
    [0mops_keys = [96mset[39;49;00m(r[[94m0[39;49;00m] [94mfor[39;49;00m r [95min[39;49;00m real_silver_profiles_operations.select([33m"[39;49;00m[33mCage_Associee[39;49;00m[33m"[39;49;00m).distinct().collect())[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1846: in collect
    [0mtable, schema = [96mself[39;49;00m._to_table()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`silver`.`silver_profiles_operations` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the nam
... (tronqué)
```

### `mocks/test_real_silver.py::TestSilverFKConsistency::test_rectifieuse_in_machines`

**Statut** : failed (0.13s)

```
[1m[31mmocks/test_real_silver.py[0m:59: in test_rectifieuse_in_machines
    [0mops_keys = [96mset[39;49;00m(r[[94m0[39;49;00m] [94mfor[39;49;00m r [95min[39;49;00m real_silver_profiles_operations.select([33m"[39;49;00m[33mRectifieuse[39;49;00m[33m"[39;49;00m).distinct().collect())[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1846: in collect
    [0mtable, schema = [96mself[39;49;00m._to_table()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`silver`.`silver_profiles_operations` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify 
... (tronqué)
```

### `mocks/test_real_silver.py::TestSilverFKConsistency::test_fabricant_in_manufacturers`

**Statut** : failed (0.11s)

```
[1m[31mmocks/test_real_silver.py[0m:65: in test_fabricant_in_manufacturers
    [0mops_keys = [96mset[39;49;00m(r[[94m0[39;49;00m] [94mfor[39;49;00m r [95min[39;49;00m real_silver_profiles_operations.select([33m"[39;49;00m[33mFabricant[39;49;00m[33m"[39;49;00m).distinct().collect())[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1846: in collect
    [0mtable, schema = [96mself[39;49;00m._to_table()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`silver`.`silver_profiles_operations` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify
... (tronqué)
```

### `mocks/test_real_silver.py::TestSilverFKConsistency::test_montage_in_mounts`

**Statut** : failed (0.09s)

```
[1m[31mmocks/test_real_silver.py[0m:71: in test_montage_in_mounts
    [0mops_keys = [96mset[39;49;00m(r[[94m0[39;49;00m] [94mfor[39;49;00m r [95min[39;49;00m real_silver_profiles_operations.select([33m"[39;49;00m[33mNumero_Montage[39;49;00m[33m"[39;49;00m).distinct().collect())[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1846: in collect
    [0mtable, schema = [96mself[39;49;00m._to_table()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`silver`.`silver_profiles_operations` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the
... (tronqué)
```

### `mocks/test_real_silver.py::TestSilverFKConsistency::test_cylindre_in_cylinders`

**Statut** : failed (0.09s)

```
[1m[31mmocks/test_real_silver.py[0m:77: in test_cylindre_in_cylinders
    [0mops_keys = [96mset[39;49;00m(r[[94m0[39;49;00m] [94mfor[39;49;00m r [95min[39;49;00m real_silver_profiles_operations.select([33m"[39;49;00m[33mNumero_Cylindre[39;49;00m[33m"[39;49;00m).distinct().collect())[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1846: in collect
    [0mtable, schema = [96mself[39;49;00m._to_table()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`silver`.`silver_profiles_operations` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualif
... (tronqué)
```

### `mocks/test_real_silver.py::TestSilverEnriched::test_not_empty`

**Statut** : failed (0.11s)

```
[1m[31mmocks/test_real_silver.py[0m:91: in test_not_empty
    [0m[94massert[39;49;00m real_silver_operations_enriched.count() > [94m0[39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`silver`.`silver_operations_enriched` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQ
... (tronqué)
```

### `mocks/test_real_silver.py::TestSilverEnriched::test_mount_join_low_null`

**Statut** : failed (0.11s)

```
[1m[31mmocks/test_real_silver.py[0m:95: in test_mount_join_low_null
    [0mtotal = real_silver_operations_enriched.count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`silver`.`silver_operations_enriched` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[
... (tronqué)
```

### `mocks/test_real_silver.py::TestSilverEnriched::test_stand_join_low_null`

**Statut** : failed (0.10s)

```
[1m[31mmocks/test_real_silver.py[0m:102: in test_stand_join_low_null
    [0mtotal = real_silver_operations_enriched.count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`silver`.`silver_operations_enriched` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m
... (tronqué)
```

### `mocks/test_real_silver.py::TestSilverEnriched::test_wear_per_ton_exists`

**Statut** : failed (0.08s)

```
[1m[31mmocks/test_real_silver.py[0m:109: in test_wear_per_ton_exists
    [0m[94massert[39;49;00m [33m"[39;49;00m[33mWear_Per_Ton[39;49;00m[33m"[39;49;00m [95min[39;49;00m real_silver_operations_enriched.columns[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:309: in columns
    [0m[94mreturn[39;49;00m [field.name [94mfor[39;49;00m field [95min[39;49;00m [96mself[39;49;00m._schema.fields][90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1970: in _schema
    [0m[96mself[39;49;00m._cached_schema = [96mself[39;49;00m._session.client.schema(query)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1546: in schema
    [0mschema = [96mself[39;49;00m._analyze(method=[33m"[39;49;00m[33mschema[39;49;00m[33m"[39;49;00m, plan=plan).schema[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1859: in _analyze
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`silver`.`silver_operations_enriched` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'UnresolvedRelation [fe_med_prd, silver, silver_operations_enriched], [], false
... (tronqué)
```

### `mocks/test_real_silver.py::TestSilverEnriched::test_remaining_life_exists`

**Statut** : failed (0.09s)

```
[1m[31mmocks/test_real_silver.py[0m:112: in test_remaining_life_exists
    [0m[94massert[39;49;00m [33m"[39;49;00m[33mRemaining_Life_Pct[39;49;00m[33m"[39;49;00m [95min[39;49;00m real_silver_operations_enriched.columns[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:309: in columns
    [0m[94mreturn[39;49;00m [field.name [94mfor[39;49;00m field [95min[39;49;00m [96mself[39;49;00m._schema.fields][90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1970: in _schema
    [0m[96mself[39;49;00m._cached_schema = [96mself[39;49;00m._session.client.schema(query)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1546: in schema
    [0mschema = [96mself[39;49;00m._analyze(method=[33m"[39;49;00m[33mschema[39;49;00m[33m"[39;49;00m, plan=plan).schema[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1859: in _analyze
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`silver`.`silver_operations_enriched` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'UnresolvedRelation [fe_med_prd, silver, silver_operations_enriched], [
... (tronqué)
```

### `mocks/test_real_silver.py::TestSilverEnriched::test_tolerance_flag_exists`

**Statut** : failed (0.09s)

```
[1m[31mmocks/test_real_silver.py[0m:115: in test_tolerance_flag_exists
    [0m[94massert[39;49;00m [33m"[39;49;00m[33mDiameter_Within_Stand_Tolerance[39;49;00m[33m"[39;49;00m [95min[39;49;00m real_silver_operations_enriched.columns[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:309: in columns
    [0m[94mreturn[39;49;00m [field.name [94mfor[39;49;00m field [95min[39;49;00m [96mself[39;49;00m._schema.fields][90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1970: in _schema
    [0m[96mself[39;49;00m._cached_schema = [96mself[39;49;00m._session.client.schema(query)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1546: in schema
    [0mschema = [96mself[39;49;00m._analyze(method=[33m"[39;49;00m[33mschema[39;49;00m[33m"[39;49;00m, plan=plan).schema[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1859: in _analyze
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`silver`.`silver_operations_enriched` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'UnresolvedRelation [fe_med_prd, silver, silver_operations
... (tronqué)
```

### `mocks/test_real_silver.py::TestSilverEnriched::test_tolerance_flag_values`

**Statut** : failed (0.12s)

```
[1m[31mmocks/test_real_silver.py[0m:122: in test_tolerance_flag_values
    [0m).count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`silver`.`silver_operations_enriched` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 42P01;[0m
[1m[31mE   'Aggregate [unresolvedalias(
... (tronqué)
```

### `mocks/test_real_silver.py::TestSilverRelationships::test_rectification_keys_in_operations`

**Statut** : failed (0.12s)

```
[1m[31mmocks/test_real_silver.py[0m:137: in test_rectification_keys_in_operations
    [0morphans = rect_keys.subtract(ops_keys).count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`silver`.`silver_profiles_rectification` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE: 4
... (tronqué)
```

### `mocks/test_real_silver.py::TestSilverRelationships::test_operations_mostly_have_rectification`

**Statut** : failed (0.17s)

```
[1m[31mmocks/test_real_silver.py[0m:144: in test_operations_mostly_have_rectification
    [0mmatched = ops_keys.intersect(rect_keys).count()[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:318: in count
    [0m)._to_table()  [90m# type: ignore[operator][39;49;00m[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/dataframe.py[0m:1923: in _to_table
    [0mtable, schema, [96mself[39;49;00m._execution_info = [96mself[39;49;00m._session.client.to_table([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:1272: in to_table
    [0mtable, schema, metrics, observed_metrics, _ = [96mself[39;49;00m._execute_and_fetch(req, observations)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2141: in _execute_and_fetch
    [0m[94mfor[39;49;00m response [95min[39;49;00m [96mself[39;49;00m._execute_and_fetch_as_iterator([90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2117: in _execute_and_fetch_as_iterator
    [0m[96mself[39;49;00m._handle_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2435: in _handle_error
    [0m[96mself[39;49;00m._handle_rpc_error(error)[90m[39;49;00m
[1m[31m/databricks/spark/python/pyspark/sql/connect/client/core.py[0m:2513: in _handle_rpc_error
    [0m[94mraise[39;49;00m convert_exception([90m[39;49;00m
[1m[31mE   pyspark.errors.exceptions.connect.AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `fe_med_prd`.`silver`.`silver_profiles_operations` cannot be found. Verify the spelling and correctness of the schema and catalog.[0m
[1m[31mE   If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.[0m
[1m[31mE   To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. SQLSTATE:
... (tronqué)
```

## ⚠️ Tests ignorés

* `mocks/test_real_audit.py::TestAuditMatchRatesThresholds::test_latest_run_above_threshold` — 
* `mocks/test_real_audit.py::TestAuditCardinalityChecks::test_latest_run_all_ok` — 
* `mocks/test_real_audit.py::TestAuditRelationships::test_rectification_to_ops_100pct` — 
* `mocks/test_real_audit.py::TestAuditRelationships::test_ops_to_rectification_above_95` — 
* `mocks/test_real_audit.py::TestAuditEnrichment::test_mount_join_below_5pct` — 
* `mocks/test_real_audit.py::TestAuditEnrichment::test_stand_join_below_5pct` — 
* `mocks/test_real_audit.py::TestAuditEnrichment::test_manufacturer_join_below_5pct` — 
* `mocks/test_real_audit.py::TestAuditEnrichment::test_machine_join_below_5pct` — 
* `mocks/test_real_audit.py::TestAuditEnrichment::test_cylinder_join_below_10pct` — 
* `mocks/test_real_audit.py::TestAuditEnrichment::test_no_regression_total_rows` — 
