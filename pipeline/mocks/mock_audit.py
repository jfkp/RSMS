"""
mock_audit.py — Mock Spark DataFrames for the 4 RSMS audit tables.

Tables in fe_med_prd.audit_schema:
  - audit_match_rates   : Join match rates (ops ↔ ref tables)
  - audit_cardinality   : Key uniqueness checks
  - audit_relationships : Bidirectional rectification ↔ operations
  - audit_enrichment    : NULL % per join in enriched table

Mock data simulates 2 audit runs:
  - run_id "run-001" (completed, run_end set)
  - run_id "run-002" (in-progress, run_end = None)

Usage
-----
    from mocks.mock_audit import get_all_audit_mocks
    audits = get_all_audit_mocks(spark)
    audits["audit_match_rates"].show()
"""

from datetime import datetime
from decimal import Decimal

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import (
    StructType, StructField,
    StringType, TimestampType, LongType, DecimalType,
)

__all__ = [
    "get_audit_match_rates",
    "get_audit_cardinality",
    "get_audit_relationships",
    "get_audit_enrichment",
    "get_all_audit_mocks",
    "AUDIT_RUN_IDS",
]

# ---------------------------------------------------------------------------
# Shared audit constants
# ---------------------------------------------------------------------------

AUDIT_RUN_IDS = {
    "completed": "run-001",
    "in_progress": "run-002",
}

_RUN_START_1 = datetime(2024, 4, 1, 10, 0, 0)
_RUN_END_1   = datetime(2024, 4, 1, 10, 5, 30)
_RUN_START_2 = datetime(2024, 4, 2, 14, 0, 0)


# ===================================================================
#  audit_match_rates
# ===================================================================

def get_audit_match_rates(spark: SparkSession) -> DataFrame:
    """Join match rates — 6 rows (3 per run).

    Simulates bronze-layer match checks:
      - ops ↔ mounts (100 % match)
      - ops ↔ stands (100 % match)
      - ops ↔ manufacturers (1 unmatched for run-002)

    Columns: run_timestamp, notebook, layer, relation, join_key,
             total_keys, matched, unmatched, match_pct, run_id, run_end
    """
    schema = StructType([
        StructField("run_timestamp", TimestampType()),
        StructField("notebook", StringType()),
        StructField("layer", StringType()),
        StructField("relation", StringType()),
        StructField("join_key", StringType()),
        StructField("total_keys", LongType()),
        StructField("matched", LongType()),
        StructField("unmatched", LongType()),
        StructField("match_pct", DecimalType(5, 1)),
        StructField("run_id", StringType()),
        StructField("run_end", TimestampType()),
    ])
    data = [
        # --- run-001 (completed) ---
        (_RUN_START_1, "load_to_bronze", "bronze", "ops ↔ mounts",
         "Numero_Montage", 640, 640, 0, Decimal("100.0"), "run-001", _RUN_END_1),
        (_RUN_START_1, "load_to_bronze", "bronze", "ops ↔ stands",
         "Cage_Associee", 640, 640, 0, Decimal("100.0"), "run-001", _RUN_END_1),
        (_RUN_START_1, "load_to_bronze", "bronze", "ops ↔ manufacturers",
         "Fabricant", 640, 640, 0, Decimal("100.0"), "run-001", _RUN_END_1),
        # --- run-002 (in-progress, run_end=None) ---
        (_RUN_START_2, "load_to_bronze", "bronze", "ops ↔ mounts",
         "Numero_Montage", 645, 645, 0, Decimal("100.0"), "run-002", None),
        (_RUN_START_2, "load_to_bronze", "bronze", "ops ↔ stands",
         "Cage_Associee", 645, 645, 0, Decimal("100.0"), "run-002", None),
        (_RUN_START_2, "load_to_bronze", "bronze", "ops ↔ manufacturers",
         "Fabricant", 645, 644, 1, Decimal("99.8"), "run-002", None),
    ]
    return spark.createDataFrame(data, schema)


# ===================================================================
#  audit_cardinality
# ===================================================================

def get_audit_cardinality(spark: SparkSession) -> DataFrame:
    """Key uniqueness checks — 6 rows (3 per run).

    Checks Id uniqueness in stands, mounts, manufacters.
    Row 5 (mounts, run-002) has status="WARN" (duplicate Id found).

    Columns: run_timestamp, notebook, layer, table_name, column_name,
             total_rows, distinct_keys, status, run_id, run_end
    """
    schema = StructType([
        StructField("run_timestamp", TimestampType()),
        StructField("notebook", StringType()),
        StructField("layer", StringType()),
        StructField("table_name", StringType()),
        StructField("column_name", StringType()),
        StructField("total_rows", LongType()),
        StructField("distinct_keys", LongType()),
        StructField("status", StringType()),
        StructField("run_id", StringType()),
        StructField("run_end", TimestampType()),
    ])
    data = [
        # --- run-001 (completed, all OK) ---
        (_RUN_START_1, "load_to_silver", "silver", "silver_stands", "Id",
         18, 18, "OK", "run-001", _RUN_END_1),
        (_RUN_START_1, "load_to_silver", "silver", "silver_mounts", "Id",
         17949, 17949, "OK", "run-001", _RUN_END_1),
        (_RUN_START_1, "load_to_silver", "silver", "silver_manufacturers", "Id",
         53, 53, "OK", "run-001", _RUN_END_1),
        # --- run-002 (in-progress, mounts has a duplicate) ---
        (_RUN_START_2, "load_to_silver", "silver", "silver_stands", "Id",
         18, 18, "OK", "run-002", None),
        (_RUN_START_2, "load_to_silver", "silver", "silver_mounts", "Id",
         17950, 17949, "WARN", "run-002", None),  # 1 duplicate
        (_RUN_START_2, "load_to_silver", "silver", "silver_manufacturers", "Id",
         53, 53, "OK", "run-002", None),
    ]
    return spark.createDataFrame(data, schema)


# ===================================================================
#  audit_relationships
# ===================================================================

def get_audit_relationships(spark: SparkSession) -> DataFrame:
    """Bidirectional rectification ↔ operations — 4 rows (2 per run).

    Checks both directions:
      - rectification → operations (every rect key exists in ops)
      - operations → rectification (every ops key has rect data)

    Columns: run_timestamp, notebook, direction, total_keys, matched,
             orphans, match_pct, run_id, run_end
    """
    schema = StructType([
        StructField("run_timestamp", TimestampType()),
        StructField("notebook", StringType()),
        StructField("direction", StringType()),
        StructField("total_keys", LongType()),
        StructField("matched", LongType()),
        StructField("orphans", LongType()),
        StructField("match_pct", DecimalType(5, 1)),
        StructField("run_id", StringType()),
        StructField("run_end", TimestampType()),
    ])
    data = [
        # --- run-001 ---
        (_RUN_START_1, "load_to_silver", "rectification → operations",
         640, 640, 0, Decimal("100.0"), "run-001", _RUN_END_1),
        (_RUN_START_1, "load_to_silver", "operations → rectification",
         640, 636, 4, Decimal("99.4"), "run-001", _RUN_END_1),
        # --- run-002 ---
        (_RUN_START_2, "load_to_silver", "rectification → operations",
         645, 645, 0, Decimal("100.0"), "run-002", None),
        (_RUN_START_2, "load_to_silver", "operations → rectification",
         645, 640, 5, Decimal("99.2"), "run-002", None),
    ]
    return spark.createDataFrame(data, schema)


# ===================================================================
#  audit_enrichment
# ===================================================================

def get_audit_enrichment(spark: SparkSession) -> DataFrame:
    """NULL % per join in enriched table — 2 rows (1 per run).

    Simulates realistic NULL rates after LEFT JOINs:
      - mount/stand/manuf/machine joins: 0 % NULL
      - cylinder join: small % NULL (unmatched cylinders)
      - wear_per_ton / remaining_life: higher NULL (missing production data)

    Columns: run_timestamp, notebook, total_rows,
             null_mount_join, pct_null_mount,
             null_stand_join, pct_null_stand,
             null_manuf_join, pct_null_manuf,
             null_machine_join, pct_null_machine,
             null_cylinder_join, pct_null_cylinder,
             null_wear_per_ton, null_remaining_life, null_tolerance_flag,
             run_id, run_end
    """
    schema = StructType([
        StructField("run_timestamp", TimestampType()),
        StructField("notebook", StringType()),
        StructField("total_rows", LongType()),
        StructField("null_mount_join", LongType()),
        StructField("pct_null_mount", DecimalType(5, 1)),
        StructField("null_stand_join", LongType()),
        StructField("pct_null_stand", DecimalType(5, 1)),
        StructField("null_manuf_join", LongType()),
        StructField("pct_null_manuf", DecimalType(5, 1)),
        StructField("null_machine_join", LongType()),
        StructField("pct_null_machine", DecimalType(5, 1)),
        StructField("null_cylinder_join", LongType()),
        StructField("pct_null_cylinder", DecimalType(5, 1)),
        StructField("null_wear_per_ton", LongType()),
        StructField("null_remaining_life", LongType()),
        StructField("null_tolerance_flag", LongType()),
        StructField("run_id", StringType()),
        StructField("run_end", TimestampType()),
    ])
    data = [
        # --- run-001 (completed) ---
        (_RUN_START_1, "load_to_silver", 640,
         0, Decimal("0.0"),     # mount join: perfect
         0, Decimal("0.0"),     # stand join: perfect
         0, Decimal("0.0"),     # manuf join: perfect
         0, Decimal("0.0"),     # machine join: perfect
         12, Decimal("1.9"),    # cylinder join: 12 orphans
         195, 304, 12,          # wear_per_ton, remaining_life, tolerance_flag
         "run-001", _RUN_END_1),
        # --- run-002 (in-progress) ---
        (_RUN_START_2, "load_to_silver", 645,
         0, Decimal("0.0"),
         0, Decimal("0.0"),
         1, Decimal("0.2"),     # 1 new unmatched manufacturer
         0, Decimal("0.0"),
         15, Decimal("2.3"),    # cylinder join: 15 orphans
         200, 310, 15,
         "run-002", None),
    ]
    return spark.createDataFrame(data, schema)


# ===================================================================
#  CONVENIENCE
# ===================================================================

def get_all_audit_mocks(spark: SparkSession) -> dict[str, DataFrame]:
    """Return every audit mock DataFrame keyed by table name.

    >>> audits = get_all_audit_mocks(spark)
    >>> audits["audit_match_rates"].show()
    """
    return {
        "audit_match_rates":   get_audit_match_rates(spark),
        "audit_cardinality":   get_audit_cardinality(spark),
        "audit_relationships": get_audit_relationships(spark),
        "audit_enrichment":    get_audit_enrichment(spark),
    }
