"""Audit schema management, result persistence, and run finalization."""

import uuid
from datetime import datetime
from pyspark.sql import functions as F
from rsms._spark import get_spark


def create_audit_schema(catalog):
    """Creates the audit_schema and all audit Delta tables.

    Tables: audit_match_rates, audit_cardinality, audit_relationships, audit_enrichment.
    Each table includes run_id (UUID), run_timestamp (start), run_end, and notebook columns.
    Safe to call multiple times (uses CREATE IF NOT EXISTS + ALTER TABLE ADD COLUMNS).

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')

    Returns:
        Tuple (catalog, schema) for reference
    """
    spark = get_spark()
    schema = "audit_schema"

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
    print(f"  \u2713 Schema {catalog}.{schema}")

    audit_tables = {
        "audit_match_rates": """
            run_id        STRING,
            run_timestamp TIMESTAMP,
            run_end       TIMESTAMP,
            notebook      STRING,
            layer         STRING,
            relation      STRING,
            join_key      STRING,
            total_keys    BIGINT,
            matched       BIGINT,
            unmatched     BIGINT,
            match_pct     DECIMAL(5,1)
        """,
        "audit_cardinality": """
            run_id        STRING,
            run_timestamp TIMESTAMP,
            run_end       TIMESTAMP,
            notebook      STRING,
            layer         STRING,
            table_name    STRING,
            column_name   STRING,
            total_rows    BIGINT,
            distinct_keys BIGINT,
            status        STRING
        """,
        "audit_relationships": """
            run_id        STRING,
            run_timestamp TIMESTAMP,
            run_end       TIMESTAMP,
            notebook      STRING,
            direction     STRING,
            total_keys    BIGINT,
            matched       BIGINT,
            orphans       BIGINT,
            match_pct     DECIMAL(5,1)
        """,
        "audit_enrichment": """
            run_id           STRING,
            run_timestamp    TIMESTAMP,
            run_end          TIMESTAMP,
            notebook         STRING,
            total_rows       BIGINT,
            null_mount_join  BIGINT,
            pct_null_mount   DECIMAL(5,1),
            null_stand_join  BIGINT,
            pct_null_stand   DECIMAL(5,1),
            null_manuf_join  BIGINT,
            pct_null_manuf   DECIMAL(5,1),
            null_machine_join BIGINT,
            pct_null_machine DECIMAL(5,1),
            null_cylinder_join BIGINT,
            pct_null_cylinder  DECIMAL(5,1),
            null_wear_per_ton  BIGINT,
            null_remaining_life BIGINT,
            null_tolerance_flag BIGINT
        """
    }

    for tbl, cols in audit_tables.items():
        full_tbl = f"`{catalog}`.`{schema}`.`{tbl}`"
        spark.sql(f"CREATE TABLE IF NOT EXISTS {full_tbl} ({cols}) USING DELTA")
        # Add new columns to existing tables (idempotent)
        for new_col in ["run_id STRING", "run_end TIMESTAMP"]:
            try:
                spark.sql(f"ALTER TABLE {full_tbl} ADD COLUMNS ({new_col})")
            except Exception:
                pass  # Column already exists
        print(f"  \u2713 {catalog}.{schema}.{tbl}")

    print(f"\n\u2713 Audit schema ready")
    return catalog, schema


def save_audit(df, table_name, run_id, run_start, notebook, layer, catalog):
    """Appends validation results with run metadata to an audit Delta table.

    Automatically adds run_id, run_timestamp (start), run_end (NULL, filled later),
    notebook, and layer columns, then casts to match the target schema.

    Args:
        df:          Validation results DataFrame
        table_name:  Audit table name (e.g., 'audit_match_rates')
        run_id:      Unique run identifier (UUID string)
        run_start:   Run start timestamp (datetime)
        notebook:    Notebook name (e.g., 'load_to_bronze')
        layer:       Data layer (e.g., 'bronze', 'silver')
        catalog: Unity Catalog name (e.g., 'fe_med_prd')
    """
    spark = get_spark()
    schema = "audit_schema"
    full_table = f"{catalog}.{schema}.{table_name}"

    target_schema = spark.read.table(full_table).schema
    target_col_names = [f.name for f in target_schema]

    df_save = (df
        .withColumn("run_id", F.lit(run_id))
        .withColumn("run_timestamp", F.lit(run_start))
        .withColumn("run_end", F.lit(None).cast("timestamp"))
        .withColumn("notebook", F.lit(notebook))
    )
    if "layer" in target_col_names and "layer" not in df.columns:
        df_save = df_save.withColumn("layer", F.lit(layer))

    # Cast each column to match the target table's data types
    for field in target_schema:
        if field.name in df_save.columns:
            df_save = df_save.withColumn(field.name, F.col(field.name).cast(field.dataType))

    df_save.select(target_col_names).write.format("delta").mode("append").saveAsTable(
        f"`{catalog}`.`{schema}`.`{table_name}`"
    )
    print(f"  \u2713 \u2192 {full_table}")


def finalize_audit_run(run_id, catalog):
    """Updates run_end timestamp for all rows of a given run_id across all audit tables.

    Call this after all validation cells have completed to record the end time.

    Args:
        run_id:      The run_id (UUID) to finalize
        catalog: Unity Catalog name (e.g., 'fe_med_prd')
    """
    spark = get_spark()
    schema = "audit_schema"
    run_end = datetime.now()

    audit_tables = ["audit_match_rates", "audit_cardinality", "audit_relationships", "audit_enrichment"]
    for tbl in audit_tables:
        full_tbl = f"`{catalog}`.`{schema}`.`{tbl}`"
        try:
            spark.sql(f"""
                UPDATE {full_tbl}
                SET run_end = timestamp '{run_end.strftime("%Y-%m-%d %H:%M:%S")}'
                WHERE run_id = '{run_id}' AND run_end IS NULL
            """)
        except Exception:
            pass  # Table may not have rows for this run_id

    print(f"\u2713 Run {run_id} finalized | run_end = {run_end}")


def list_audit_runs(catalog, limit=20):
    """Lists recent audit runs across all audit tables.

    Shows run_id, notebook, start/end timestamps, duration, and row counts per table.

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')
        limit:       Max number of runs to display (default: 20)

    Returns:
        DataFrame with run summary
    """
    spark = get_spark()
    schema = "audit_schema"

    df_runs = spark.sql(f"""
        WITH all_runs AS (
            SELECT run_id, run_timestamp AS run_start, run_end, notebook, 'match_rates' AS source, COUNT(*) AS rows
            FROM `{catalog}`.`{schema}`.audit_match_rates
            WHERE run_id IS NOT NULL
            GROUP BY run_id, run_timestamp, run_end, notebook
            UNION ALL
            SELECT run_id, run_timestamp, run_end, notebook, 'cardinality', COUNT(*)
            FROM `{catalog}`.`{schema}`.audit_cardinality
            WHERE run_id IS NOT NULL
            GROUP BY run_id, run_timestamp, run_end, notebook
            UNION ALL
            SELECT run_id, run_timestamp, run_end, notebook, 'relationships', COUNT(*)
            FROM `{catalog}`.`{schema}`.audit_relationships
            WHERE run_id IS NOT NULL
            GROUP BY run_id, run_timestamp, run_end, notebook
            UNION ALL
            SELECT run_id, run_timestamp, run_end, notebook, 'enrichment', COUNT(*)
            FROM `{catalog}`.`{schema}`.audit_enrichment
            WHERE run_id IS NOT NULL
            GROUP BY run_id, run_timestamp, run_end, notebook
        )
        SELECT
            run_id,
            notebook,
            MIN(run_start) AS run_start,
            MAX(run_end) AS run_end,
            CASE
                WHEN MAX(run_end) IS NOT NULL
                THEN CONCAT(CAST(unix_timestamp(MAX(run_end)) - unix_timestamp(MIN(run_start)) AS STRING), 's')
                ELSE 'in progress'
            END AS duration,
            SUM(rows) AS total_rows,
            CONCAT_WS(', ',
                COLLECT_SET(CONCAT(source, ':', CAST(rows AS STRING)))
            ) AS detail
        FROM all_runs
        GROUP BY run_id, notebook
        ORDER BY run_start DESC
        LIMIT {limit}
    """)
    display(df_runs)
    return df_runs
