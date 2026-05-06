"""Gold layer: streaming star-schema tables + analytical views from silver."""

import re
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from rsms._spark import get_spark


# =============================================================================
# STREAMING GOLD — Aligned with stream_to_silver pattern
# =============================================================================

def stream_to_gold(
    catalog,
    source_table,
    target_table,
    transform_fn,
    merge_keys,
    checkpoint_path,
    source_schema="silver",
    target_schema="gold",
    checkpoint_subdir=None,
    trigger_mode="availableNow",
):
    """Incrementally streams data from source to target using foreachBatch + Delta MERGE.

    Mirrors the stream_to_silver() pattern:
    - readStream on a Delta table to detect new/changed rows
    - Applies a user-defined transformation function
    - MERGEs (upserts) into the target table
    - trigger(availableNow=True) processes all pending changes then stops

    Before MERGE:
    - Rows with NULL merge keys are filtered out
    - Deduplication on merge keys (dropDuplicates)

    Args:
        catalog:          Unity Catalog name (e.g., 'fe_med_prd')
        source_table:     Source table name (e.g., 'silver_profiles_operations')
        target_table:     Target table name (e.g., 'dim_date')
        transform_fn:     Callable(DataFrame) -> DataFrame with gold transformations
        merge_keys:       List of column names for the MERGE condition
        checkpoint_path:  Base path for checkpoints (ADLS abfss:// URL)
        source_schema:    Source schema (default: 'silver')
        target_schema:    Target schema (default: 'gold')
        checkpoint_subdir: Checkpoint subdirectory name (default: target_table)
        trigger_mode:     'availableNow' (process then stop) or 'continuous'

    Returns:
        StreamingQuery
    """
    spark = get_spark()
    full_source = f"{catalog}.{source_schema}.{source_table}"
    full_target = f"{catalog}.{target_schema}.{target_table}"
    cp_subdir = checkpoint_subdir or target_table
    cp_path = f"{checkpoint_path}{target_schema}/{cp_subdir}/checkpoint"

    def _process_batch(batch_df, batch_id):
        if batch_df.isEmpty():
            print(f"  Batch {batch_id}: vide, skip.")
            return

        # Apply user transformations
        df_transformed = transform_fn(batch_df)

        # Filter out rows where any merge key is NULL
        for key in merge_keys:
            df_transformed = df_transformed.filter(F.col(key).isNotNull())

        # Deduplicate on merge keys
        df_transformed = df_transformed.dropDuplicates(merge_keys)

        if df_transformed.isEmpty():
            print(f"  Batch {batch_id}: aucune ligne valide apres filtrage NULL, skip.")
            return

        # MERGE (upsert) into target
        if spark.catalog.tableExists(full_target):
            dt = DeltaTable.forName(spark, full_target)
            condition = " AND ".join(
                [f"target.`{k}` = source.`{k}`" for k in merge_keys]
            )
            (dt.alias("target")
                .merge(df_transformed.alias("source"), condition)
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute())
        else:
            # First run: create the table
            df_transformed.write.format("delta").saveAsTable(full_target)

        count = spark.read.table(full_target).count()
        print(f"  \u2713 Batch {batch_id}: merged into {full_target} ({count} total rows)")

    # Build streaming query
    stream_builder = (
        spark.readStream
        .table(full_source)
        .writeStream
        .foreachBatch(_process_batch)
        .option("checkpointLocation", cp_path)
        .queryName(f"stream_{target_table}")
    )

    if trigger_mode == "availableNow":
        query = stream_builder.trigger(availableNow=True).start()
    else:
        query = stream_builder.trigger(processingTime="60 seconds").start()

    print(f"\u2713 Stream started: {full_source} \u2192 {full_target}")
    print(f"  Checkpoint: {cp_path}")

    if trigger_mode == "availableNow":
        query.awaitTermination()
        print(f"\u2713 Stream completed: {full_target}")

    return query


# =============================================================================
# GOLD TABLES — Pre-computed Delta tables from silver_operations_enriched
# =============================================================================


def create_vw_gold_operations(catalog, source_schema="silver", target_schema="gold"):
    """Creates the gold operations view — 1 row per (Numero_Cylindre, Numero_Montage).

    Reads directly from silver_profiles_operations without joining profiles.
    Eliminates the 1:N multiplication issue of the former vw_cylinder_* views.

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')
        source_schema: Source schema (default: 'silver')
        target_schema: Target schema for gold views (default: 'gold')

    Returns:
        Full view name
    """
    spark = get_spark()
    full_view = f"`{catalog}`.`{target_schema}`.`vw_gold_operations`"
    ops_table = f"{catalog}.{source_schema}.silver_profiles_operations"

    print(f"Creating {full_view}...")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {full_view} USING DELTA AS
        SELECT
            Numero_Cylindre,
            Numero_Montage,
            Fabricant,
            Cage_Associee,
            Rectifieuse,
            Rectifieuse_Precedente,
            Date_Debut_Operation,
            Date_Fin_Operation,
            Date_Profil_Apres_Rectification,
            Diametre_Centre_Rectification_Precedente,
            Diametre_Centre_Avant_Operation,
            Diametre_Centre_Apres_Operation,
            Usure_Totale,
            Usure_Normale,
            Usure_Anormale,
            Rectification_Totale,
            Rectification_Normale,
            Rectification_Anormale
        FROM {ops_table}
        ORDER BY Numero_Cylindre, Date_Debut_Operation
    """)
    print(f"  \u2713 {full_view} created as Delta (1 row per operation)")
    return full_view


def create_vw_gold_profiles(catalog, source_schema="silver", target_schema="gold"):
    """Creates the gold profiles view — 1 row per profile measurement point.

    Reads directly from silver_profiles_rectification.
    FK to vw_gold_operations via (Numero_Cylindre, Numero_Montage).

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')
        source_schema: Source schema (default: 'silver')
        target_schema: Target schema for gold views (default: 'gold')

    Returns:
        Full view name
    """
    spark = get_spark()
    full_view = f"`{catalog}`.`{target_schema}`.`vw_gold_profiles`"
    rect_table = f"{catalog}.{source_schema}.silver_profiles_rectification"

    print(f"Creating {full_view}...")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {full_view} USING DELTA AS
        SELECT
            Numero_Cylindre,
            Numero_Montage,
            Profil_Apres_Rectification__Index,
            Profil_Apres_Rectification_Position_Cylindre_mm,
            Profil_Apres_Rectification__Rectification,
            Profil_Apres_Rectification__Deviation,
            Profil_Avant_Rectification__Index,
            Profil_Avant_Rectification_Position_Cylindre_mm,
            Profil_Avant_Rectification__Rectification,
            Profil_Avant_Rectification__Deviation
        FROM {rect_table}
        ORDER BY Numero_Cylindre, Numero_Montage, Profil_Apres_Rectification__Index
    """)
    print(f"  \u2713 {full_view} created as Delta (1 row per profile measurement point)")
    return full_view



def create_vw_gold_wear_by_stand(catalog):
    """Creates gold Delta table: wear metrics aggregated by stand (cage)."""
    spark = get_spark()
    source = f"{catalog}.silver.silver_operations_enriched"
    view = f"`{catalog}`.`gold`.`vw_gold_wear_by_stand`"
    spark.sql(f"""
    CREATE OR REPLACE TABLE {view} USING DELTA AS
    SELECT
        Cage_Associee, Stand_Business_Id,
        COUNT(*) AS nb_operations,
        COUNT(DISTINCT Numero_Cylindre) AS nb_cylindres,
        ROUND(AVG(Usure_Totale), 4) AS avg_usure_totale,
        ROUND(AVG(Usure_Normale), 4) AS avg_usure_normale,
        ROUND(AVG(Usure_Anormale), 4) AS avg_usure_anormale,
        ROUND(AVG(Rectification_Totale), 4) AS avg_rectification_totale,
        ROUND(AVG(Rectification_Anormale), 4) AS avg_rectification_anormale,
        ROUND(AVG(Wear_Per_Ton), 8) AS avg_wear_per_ton,
        SUM(CASE WHEN Diameter_Within_Stand_Tolerance = false THEN 1 ELSE 0 END) AS nb_hors_tolerance,
        MIN(Date_Debut_Operation) AS premiere_operation,
        MAX(Date_Fin_Operation) AS derniere_operation
    FROM {source}
    GROUP BY Cage_Associee, Stand_Business_Id
    ORDER BY Cage_Associee
    """)
    print(f"\u2713 Table creee : {view}")


def create_vw_gold_wear_by_manufacturer(catalog):
    """Creates gold Delta table: wear comparison by manufacturer."""
    spark = get_spark()
    source = f"{catalog}.silver.silver_operations_enriched"
    view = f"`{catalog}`.`gold`.`vw_gold_wear_by_manufacturer`"
    spark.sql(f"""
    CREATE OR REPLACE TABLE {view} USING DELTA AS
    SELECT
        Fabricant, Manufacturer_SAP_Code, IsRollManufacturer,
        COUNT(*) AS nb_operations,
        COUNT(DISTINCT Numero_Cylindre) AS nb_cylindres,
        ROUND(AVG(Usure_Totale), 4) AS avg_usure_totale,
        ROUND(AVG(Usure_Anormale), 4) AS avg_usure_anormale,
        ROUND(AVG(Rectification_Totale), 4) AS avg_rectification_totale,
        ROUND(AVG(Wear_Per_Ton), 8) AS avg_wear_per_ton,
        ROUND(AVG(LifeDuration), 1) AS avg_life_duration,
        ROUND(AVG(Remaining_Life_Pct), 2) AS avg_remaining_life_pct,
        SUM(CASE WHEN HasClaim = true THEN 1 ELSE 0 END) AS nb_reclamations,
        MIN(Date_Debut_Operation) AS premiere_operation,
        MAX(Date_Fin_Operation) AS derniere_operation
    FROM {source}
    GROUP BY Fabricant, Manufacturer_SAP_Code, IsRollManufacturer
    ORDER BY nb_operations DESC
    """)
    print(f"\u2713 Table creee : {view}")


def create_vw_gold_cylinder_lifecycle(catalog):
    """Creates gold Delta table: cylinder lifecycle summary."""
    spark = get_spark()
    source = f"{catalog}.silver.silver_operations_enriched"
    view = f"`{catalog}`.`gold`.`vw_gold_cylinder_lifecycle`"
    spark.sql(f"""
    CREATE OR REPLACE TABLE {view} USING DELTA AS
    SELECT
        Numero_Cylindre, Fabricant, Cylinder_IsActive, HasClaim, LifeDuration,
        COUNT(*) AS nb_operations,
        COUNT(DISTINCT Cage_Associee) AS nb_cages_utilisees,
        COUNT(DISTINCT Rectifieuse) AS nb_rectifieuses,
        COUNT(DISTINCT Numero_Montage) AS nb_montages,
        ROUND(SUM(Usure_Totale), 4) AS usure_cumulee,
        ROUND(SUM(Rectification_Totale), 4) AS rectification_cumulee,
        ROUND(AVG(Usure_Totale), 4) AS avg_usure_par_operation,
        ROUND(AVG(Wear_Per_Ton), 8) AS avg_wear_per_ton,
        MIN(Diametre_Centre_Apres_Operation) AS diametre_min_atteint,
        MAX(Diametre_Centre_Avant_Operation) AS diametre_max_observe,
        ROUND(MIN(Remaining_Life_Pct), 2) AS remaining_life_pct,
        SUM(CASE WHEN Diameter_Within_Stand_Tolerance = false THEN 1 ELSE 0 END) AS nb_hors_tolerance,
        MIN(Date_Debut_Operation) AS premiere_operation,
        MAX(Date_Fin_Operation) AS derniere_operation
    FROM {source}
    GROUP BY Numero_Cylindre, Fabricant, Cylinder_IsActive, HasClaim, LifeDuration
    ORDER BY nb_operations DESC
    """)
    print(f"\u2713 Table creee : {view}")


def create_vw_gold_mount_production(catalog):
    """Creates gold Delta table: production summary by mount."""
    spark = get_spark()
    source = f"{catalog}.silver.silver_operations_enriched"
    view = f"`{catalog}`.`gold`.`vw_gold_mount_production`"
    spark.sql(f"""
    CREATE OR REPLACE TABLE {view} USING DELTA AS
    SELECT
        Numero_Montage, Cage_Associee,
        RealStartDate AS date_debut_montage, RealEndDate AS date_fin_montage,
        TonCoilToProduce AS tonnage_prevu, TonCoilProduced AS tonnage_produit,
        PlannedCadency AS cadence_prevue, RealCadency AS cadence_reelle,
        NbFurnaces AS nb_fours, IsRealized AS montage_realise,
        COUNT(*) AS nb_operations_cylindre,
        COUNT(DISTINCT Numero_Cylindre) AS nb_cylindres_utilises,
        ROUND(AVG(Usure_Totale), 4) AS avg_usure_totale,
        ROUND(AVG(Rectification_Totale), 4) AS avg_rectification_totale,
        ROUND(AVG(Wear_Per_Ton), 8) AS avg_wear_per_ton,
        SUM(CASE WHEN Diameter_Within_Stand_Tolerance = false THEN 1 ELSE 0 END) AS nb_hors_tolerance
    FROM {source}
    GROUP BY
        Numero_Montage, Cage_Associee,
        RealStartDate, RealEndDate,
        TonCoilToProduce, TonCoilProduced,
        PlannedCadency, RealCadency,
        NbFurnaces, IsRealized
    ORDER BY Numero_Montage DESC
    """)
    print(f"\u2713 Table creee : {view}")


def create_vw_gold_tolerance_violations(catalog):
    """Creates gold Delta table: operations where diameter exceeds stand tolerance."""
    spark = get_spark()
    source = f"{catalog}.silver.silver_operations_enriched"
    view = f"`{catalog}`.`gold`.`vw_gold_tolerance_violations`"
    spark.sql(f"""
    CREATE OR REPLACE TABLE {view} USING DELTA AS
    SELECT
        Numero_Cylindre, Fabricant, Cage_Associee, Numero_Montage, Rectifieuse,
        Date_Debut_Operation, Date_Fin_Operation,
        Diametre_Centre_Avant_Operation, Diametre_Centre_Apres_Operation,
        ROUND(CAST(MinDiameterWorkingRollTop AS DOUBLE), 3) AS tolerance_min,
        ROUND(CAST(MaxDiameterWorkingRollTop AS DOUBLE), 3) AS tolerance_max,
        Usure_Totale, Usure_Anormale,
        Rectification_Totale, Rectification_Anormale,
        Machine_Global_Name AS rectifieuse_nom,
        RollMinDiamCapability AS capacite_min_rectifieuse,
        RollMaxDiamCapability AS capacite_max_rectifieuse,
        ROUND(Diametre_Centre_Apres_Operation - CAST(MinDiameterWorkingRollTop AS DOUBLE), 3) AS ecart_vs_min,
        ROUND(Diametre_Centre_Apres_Operation - CAST(MaxDiameterWorkingRollTop AS DOUBLE), 3) AS ecart_vs_max
    FROM {source}
    WHERE Diameter_Within_Stand_Tolerance = false
    ORDER BY Date_Debut_Operation DESC
    """)
    print(f"\u2713 Table creee : {view}")


def create_vw_gold_machine_performance(catalog):
    """Creates gold Delta table: grinding machine performance metrics."""
    spark = get_spark()
    source = f"{catalog}.silver.silver_operations_enriched"
    view = f"`{catalog}`.`gold`.`vw_gold_machine_performance`"
    spark.sql(f"""
    CREATE OR REPLACE TABLE {view} USING DELTA AS
    SELECT
        Rectifieuse,
        Machine_Global_Name AS rectifieuse_nom,
        Machine_IsActive AS rectifieuse_active,
        ROUND(CAST(RollMinDiamCapability AS DOUBLE), 3) AS capacite_min_diametre,
        ROUND(CAST(RollMaxDiamCapability AS DOUBLE), 3) AS capacite_max_diametre,
        COUNT(*) AS nb_operations,
        COUNT(DISTINCT Numero_Cylindre) AS nb_cylindres_traites,
        COUNT(DISTINCT Cage_Associee) AS nb_cages,
        ROUND(AVG(Rectification_Totale), 4) AS avg_rectification_totale,
        ROUND(AVG(Rectification_Normale), 4) AS avg_rectification_normale,
        ROUND(AVG(Rectification_Anormale), 4) AS avg_rectification_anormale,
        ROUND(AVG(Rectification_Anormale) / NULLIF(AVG(Rectification_Totale), 0) * 100, 2) AS pct_rectification_anormale,
        SUM(CASE WHEN Diameter_Within_Stand_Tolerance = false THEN 1 ELSE 0 END) AS nb_hors_tolerance,
        MIN(Date_Debut_Operation) AS premiere_operation,
        MAX(Date_Fin_Operation) AS derniere_operation
    FROM {source}
    GROUP BY
        Rectifieuse, Machine_Global_Name, Machine_IsActive,
        RollMinDiamCapability, RollMaxDiamCapability
    ORDER BY nb_operations DESC
    """)
    print(f"\u2713 Table creee : {view}")
