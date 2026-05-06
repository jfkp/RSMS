# RSMS Pipeline — Comparaison Fonctionnelle des 3 Implémentations

> Dernière mise à jour : 2025-05-03

## Architecture Globale

| Critère | pipeline_sdp (SQL) | pipeline_dlt (Python @dlt) | pipeline (Classic PySpark) |
|---|---|---|---|
| Langage principal | SQL | Python + @dlt | PySpark |
| Runtime | SDP (déclaratif) | SDP (déclaratif) | Lakeflow Job |
| Fichiers source | 3 .sql files | 3 notebooks | 3 notebooks + rsms/ (15 .py) |
| Config multi-env | databricks.yml / `${rsms_catalog}` | databricks.yml / `spark.conf.get()` | databricks.yml / widgets |
| Orchestration | SDP pipeline | SDP pipeline | Lakeflow Job |
| Parallélisme | Automatique SDP | Automatique SDP | ThreadPoolExecutor |
| Checkpoints | Gérés par SDP | Gérés par SDP | ADLS manuels |

## Bronze Layer (6 tables)

| Table | pipeline_sdp | pipeline_dlt | pipeline (classic) |
|---|---|---|---|
| raw_stands | MV (batch) | @dlt (batch) | MERGE stream |
| raw_mounts | MV (batch) | @dlt (batch) | MERGE stream |
| raw_manufacters | MV (batch) | @dlt (batch) | MERGE stream |
| raw_machines | MV (batch) | @dlt (batch) | MERGE stream |
| raw_SAPitems | MV (batch) | @dlt (batch) | MERGE stream |
| raw_profiles | ST (streaming) | ST (streaming) | MERGE stream |

### Fonctionnalités Bronze

| Fonctionnalité | pipeline_sdp | pipeline_dlt | pipeline (classic) |
|---|---|---|---|
| Auto Loader (profiles) | cloudFiles SQL | cloudFiles Python | cloudFiles Python |
| Schema inference + evolution | ✓ | ✓ | ✓ |
| Rescued data column | ✓ | ✓ | ✓ |
| Column sanitize (accents) | SQL REGEX | Python regex | Python regex |
| Typed schema (refs) | CAST in SELECT | StructType | StructType |
| Delta constraints (ALTER TABLE) | ✗ (expectations) | ✗ (expectations) | ✓ warn/fail/drop |

## Silver Layer (8 tables)

| Table | pipeline_sdp | pipeline_dlt | pipeline (classic) |
|---|---|---|---|
| silver_stands | MV | @dlt | MERGE |
| silver_mounts | MV | @dlt | MERGE |
| silver_manufacturers | MV | @dlt | MERGE |
| silver_machines | MV | @dlt | MERGE |
| silver_cylinders | MV | @dlt | MERGE |
| silver_profiles_operations | MV | ST (stream) | MERGE stream |
| silver_profiles_rectification | MV | ST (stream) | MERGE stream |
| silver_operations_enriched | MV | @dlt (batch) | MERGE stream |

### Fonctionnalités Silver

| Fonctionnalité | pipeline_sdp | pipeline_dlt | pipeline (classic) |
|---|---|---|---|
| Dedup méthode | QUALIFY ROW_NUMBER | _dedup_by_key() | dropDuplicates / MERGE key |
| Dedup par clé métier | ✓ (4 tables refs) | ✓ (4 tables refs) | ✓ (MERGE key) |
| handle_nulls (Unknown/0) | COALESCE | Python helper | Python helper |
| Remaining_Life_Pct cumulatif | ✓ SUM OVER (PARTITION BY) | ✓ Window | ✓ Window |
| Wear_Per_Ton | ✓ | ✓ | ✓ |
| Diameter_Within_Tolerance | ✓ | ✓ | ✓ |
| 5 LEFT JOIN enrichment | ✓ | ✓ | ✓ |
| Delta constraints (ALTER TABLE) | ✗ (expectations) | ✗ (expectations) | ✓ warn/fail/drop |

## Gold Layer (12 objets)

| Objet | pipeline_sdp | pipeline_dlt | pipeline (classic) |
|---|---|---|---|
| dim_date | MV | @dlt | MERGE stream |
| dim_time | MV | @dlt | MERGE stream |
| fact_profiles_operations | MV (6 FK dims) | @dlt (6 FK, broadcast) | MERGE stream |
| fact_profiles_rectification | MV | @dlt | MERGE stream |
| vw_gold_operations | MV | @dlt | Delta table pré-calculée |
| vw_gold_profiles | MV | @dlt | Delta table pré-calculée |
| vw_gold_tolerance_violations | MV | @dlt | Delta table pré-calculée |
| vw_gold_wear_by_stand | MV | @dlt | Delta table pré-calculée |
| vw_gold_wear_by_manufacturer | MV | @dlt | Delta table pré-calculée |
| vw_gold_cylinder_lifecycle | MV | @dlt | Delta table pré-calculée |
| vw_gold_mount_production | MV | @dlt | Delta table pré-calculée |
| vw_gold_machine_performance | MV | @dlt | Delta table pré-calculée |

### Fonctionnalités Gold

| Fonctionnalité | pipeline_sdp | pipeline_dlt | pipeline (classic) |
|---|---|---|---|
| Type stockage vues | Materialized View | Materialized View | Delta table (CREATE OR REPLACE TABLE USING DELTA) |
| Données pré-calculées | ✓ | ✓ | ✓ |
| Refresh automatique | Au pipeline run | Au pipeline run | Au job run |
| Star schema complet (2 dims + 2 facts) | ✓ | ✓ | ✓ |
| ecart_vs_min / ecart_vs_max | ✓ | ✓ | ✓ |
| Stand_Business_Id enrichi | ✓ | ✓ | ✓ |
| nb_hors_tolerance | ✓ | ✓ | ✓ |
| Lifecycle: LAST_VALUE (dernier état) | ✓ SQL | ✓ F.last() | ✓ GROUP BY |
| Precision wear_per_ton (8 dec.) | ✓ | ✓ | ✓ |

### Enrichissements vues agrégées (alignés sur les 3 pipelines)

| Vue | Colonnes enrichies |
|---|---|
| vw_gold_wear_by_manufacturer | Manufacturer_SAP_Code, IsRollManufacturer, avg_life_duration, avg_remaining_life_pct, nb_reclamations |
| vw_gold_cylinder_lifecycle | Cylinder_IsActive, HasClaim, nb_cages_utilisees, nb_rectifieuses, nb_montages, diametre_min_atteint, diametre_max_observe, avg_usure_par_operation, nb_hors_tolerance |
| vw_gold_mount_production | date_debut_montage, date_fin_montage, cadence_prevue, cadence_reelle, nb_fours, montage_realise, avg_wear_per_ton, nb_hors_tolerance |
| vw_gold_machine_performance | rectifieuse_nom, rectifieuse_active, capacite_min_diametre, capacite_max_diametre, pct_rectification_anormale, nb_hors_tolerance |

## Qualité & Audit

| Critère | pipeline_sdp | pipeline_dlt | pipeline (classic) |
|---|---|---|---|
| Qualité inline | EXPECT (SDP) | @dlt.expect | ALTER TABLE ADD CONSTRAINT |
| ON VIOLATION FAIL UPDATE | ✓ (facts) | ✓ (expect_or_fail) | ✗ (warn/drop modes) |
| Audit notebook séparé | ✓ audit_validation | ✓ audit_validation | ✓ (rsms/validate_gold.py) |
| Persist → Delta tables | ✓ save_audit() | ✓ save_audit() | ✓ save_audit() |

### Validations par couche (17 fonctions × 3 pipelines)

| # | Validation | Table audit | sdp | dlt | classic |
|---|---|---|---|---|---|
| A | Bronze match rates | audit_match_rates | ✓ | ✓ | ✓ |
| B | Bronze cardinality | audit_cardinality | ✓ | ✓ | ✓ |
| C | Bronze coherence fabricant | audit_match_rates | ✓ | ✓ | ✓ |
| D | Silver match rates | audit_match_rates | ✓ | ✓ | ✓ |
| E | Silver cardinality | audit_cardinality | ✓ | ✓ | ✓ |
| F | Silver relationships | audit_relationships | ✓ | ✓ | ✓ |
| G | Silver inter-references | audit_match_rates | ✓ | ✓ | ✓ |
| H | Silver enrichment | audit_enrichment | ✓ | ✓ | ✓ |
| I | Gold views/tables exist | audit_cardinality | ✓ | ✓ | ✓ |
| J | Gold uniqueness | audit_cardinality | ✓ | ✓ | ✓ |
| K | Gold metrics | audit_match_rates | ✓ | ✓ | ✓ |
| L | Gold referential integrity | audit_match_rates | ✓ | ✓ | ✓ |
| M | Gold completeness | audit_match_rates | ✓ | ✓ | ✓ |
| N | Gold NULL propagation | audit_match_rates | ✓ | ✓ | ✓ |
| O | Gold freshness | audit_match_rates | ✓ | ✓ | ✓ |
| P | Gold cross-view consistency | audit_match_rates | ✓ | ✓ | ✓ |
| Q | Gold outliers | audit_match_rates | ✓ | ✓ | ✓ |

## Corrections appliquées

| Date | Pipeline | Fichier | Correction |
|---|---|---|---|
| 2025-05-03 | classic | rsms/gold.py | 8× `CREATE OR REPLACE VIEW` → `CREATE OR REPLACE TABLE ... USING DELTA AS` |
| 2025-05-03 | classic | rsms/gold.py | Ajout `ecart_vs_min`, `ecart_vs_max` dans vw_gold_tolerance_violations |
| 2025-05-03 | sdp | audit_validation.ipynb | 9× `TonCoilProduced` → `tonnage_produit` (nom alias dans la MV) |
| 2025-05-03 | dlt | audit_validation.ipynb | 9× `TonCoilProduced` → `tonnage_produit` (nom alias dans la MV) |
| 2025-05-03 | sdp + dlt | load_to_gold | Enrichissement 4 vues agrégées (alignement classic) |

## Écarts résiduels (choix de design)

| Écart | sdp/dlt | classic | Impact |
|---|---|---|---|
| Stockage vues Gold | Materialized View (SDP-managed) | Delta table (CREATE OR REPLACE) | Équivalent fonctionnel |
| Quality enforcement | Expectations (point-in-time) | ALTER TABLE CONSTRAINT (continu) | Classic plus strict |
| Streaming infra | Géré par SDP | ADLS checkpoints manuels | SDP plus simple |
| Code structure | Déclaratif (3 fichiers) | Modules Python (15 fichiers) | SDP plus maintenable |

## Structure des fichiers

```
RSMS/
├── pipeline_sdp/           ← SQL SDP (cible production)
│   ├── load_to_bronze.sql
│   ├── load_to_silver.sql
│   ├── load_to_gold.sql
│   ├── audit_validation.ipynb
│   ├── audit_setup.ipynb
│   └── databricks.yml
├── pipeline_dlt/           ← Python @dlt (alternative)
│   ├── load_to_bronze.ipynb
│   ├── load_to_silver.ipynb
│   ├── load_to_gold.ipynb
│   ├── audit_validation.ipynb
│   ├── audit_setup.ipynb
│   └── databricks.yml
├── pipeline/               ← Classic PySpark (legacy)
│   ├── load_to_bronze.ipynb
│   ├── load_to_silver.ipynb
│   ├── load_to_gold.ipynb
│   ├── databricks.yml
│   └── rsms/               (15 modules Python)
└── README.md               ← Ce fichier
```
