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
# GOLD VIEWS — Analytical views from silver_operations_enriched
# =============================================================================

def create_gold_cylinder_views(catalog, source_schema="silver", target_schema="gold"):
    """Creates one gold view per cylinder from silver tables.

    Queries distinct Numero_Cylindre from silver operations,
    then creates a view per cylinder joining operations + rectification.

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')
        source_schema: Source schema containing silver tables (default: 'silver')
        target_schema: Target schema for gold views (default: 'gold')

    Returns:
        List of created view names
    """
    spark = get_spark()
    try:
        ops_table = f"{catalog}.{source_schema}.silver_profiles_operations"
        rect_table = f"{catalog}.{source_schema}.silver_profiles_rectification"

        # Get distinct cylinder numbers
        cylinders = (
            spark.read.table(ops_table)
            .select("Numero_Cylindre")
            .distinct()
            .filter("Numero_Cylindre IS NOT NULL")
            .collect()
        )
        print(f"Found {len(cylinders)} distinct cylinder(s) in {ops_table}")

        created_views = []
        for row in cylinders:
            cylinder = row["Numero_Cylindre"]

            # Sanitize cylinder name for view naming
            safe_name = re.sub(r'[^a-zA-Z0-9]', '_', cylinder.strip())
            safe_name = re.sub(r'_+', '_', safe_name).strip('_')
            view_name = f"vw_cylinder_{safe_name}"
            full_view = f"`{catalog}`.`{target_schema}`.`{view_name}`"

            # Escape single quotes in cylinder name for SQL
            escaped_cylinder = cylinder.replace("'", "''")

            create_sql = f"""
            CREATE OR REPLACE VIEW {full_view} AS
            SELECT
                o.Numero_Cylindre,
                o.Numero_Montage,
                o.Fabricant,
                o.Cage_Associee,
                o.Rectifieuse,
                o.Rectifieuse_Precedente,
                o.Date_Debut_Operation,
                o.Date_Fin_Operation,
                o.Date_Profil_Apres_Rectification,
                o.Diametre_Centre_Rectification_Precedente,
                o.Diametre_Centre_Avant_Operation,
                o.Diametre_Centre_Apres_Operation,
                o.Usure_Totale,
                o.Usure_Normale,
                o.Usure_Anormale,
                o.Rectification_Totale,
                o.Rectification_Normale,
                o.Rectification_Anormale,
                r.Profil_Apres_Rectification__Index,
                r.Profil_Apres_Rectification_Position_Cylindre_mm,
                r.Profil_Apres_Rectification__Rectification,
                r.Profil_Apres_Rectification__Deviation,
                r.Profil_Avant_Rectification__Index,
                r.Profil_Avant_Rectification_Position_Cylindre_mm,
                r.Profil_Avant_Rectification__Rectification,
                r.Profil_Avant_Rectification__Deviation
            FROM {catalog}.{source_schema}.silver_profiles_operations o
            INNER JOIN {catalog}.{source_schema}.silver_profiles_rectification r
                ON o.Numero_Cylindre = r.Numero_Cylindre
                AND o.Numero_Montage = r.Numero_Montage
            WHERE o.Numero_Cylindre = '{escaped_cylinder}'
            ORDER BY
                o.Numero_Montage,
                r.Profil_Avant_Rectification__Index ASC,
                r.Profil_Apres_Rectification__Index DESC
            """

            spark.sql(create_sql)
            created_views.append(full_view)
            print(f"  \u2713 Created {full_view} for cylinder '{cylinder}'")

        print(f"\nCreated {len(created_views)} gold view(s) successfully.")
        print("************************************")
        return created_views

    except Exception as e:
        print(f"An error occurred while creating gold cylinder views: {e}")
        raise


def create_gold_all_cylinders_view(catalog, source_schema="silver", target_schema="gold"):
    """Creates a single gold view for all cylinders."""
    spark = get_spark()
    try:
        ops_table = f"{catalog}.{source_schema}.silver_profiles_operations"
        rect_table = f"{catalog}.{source_schema}.silver_profiles_rectification"
        full_view = f"`{catalog}`.`{target_schema}`.`vw_cylinder_all`"

        print(f"Creating global view {full_view}...")

        spark.sql(f"""
            CREATE OR REPLACE VIEW {full_view} AS
            SELECT
                o.Numero_Cylindre,
                o.Numero_Montage,
                o.Fabricant,
                o.Cage_Associee,
                o.Rectifieuse,
                o.Rectifieuse_Precedente,
                o.Date_Debut_Operation,
                o.Date_Fin_Operation,
                o.Date_Profil_Apres_Rectification,
                o.Diametre_Centre_Rectification_Precedente,
                o.Diametre_Centre_Avant_Operation,
                o.Diametre_Centre_Apres_Operation,
                o.Usure_Totale,
                o.Usure_Normale,
                o.Usure_Anormale,
                o.Rectification_Totale,
                o.Rectification_Normale,
                o.Rectification_Anormale,
                r.Profil_Apres_Rectification__Index,
                r.Profil_Apres_Rectification_Position_Cylindre_mm,
                r.Profil_Apres_Rectification__Rectification,
                r.Profil_Apres_Rectification__Deviation,
                r.Profil_Avant_Rectification__Index,
                r.Profil_Avant_Rectification_Position_Cylindre_mm,
                r.Profil_Avant_Rectification__Rectification,
                r.Profil_Avant_Rectification__Deviation
            FROM {ops_table} o
            INNER JOIN {rect_table} r
                ON o.Numero_Cylindre = r.Numero_Cylindre
                AND o.Numero_Montage = r.Numero_Montage
            ORDER BY
                o.Numero_Cylindre,
                o.Numero_Montage,
                r.Profil_Apres_Rectification__Index ASC,
                r.Profil_Avant_Rectification__Index ASC
        """)

        print(f"  \u2713 Created {full_view}")
        print("************************************")
        return full_view

    except Exception as e:
        print(f"An error occurred while creating the global cylinder view: {e}")
        raise


def create_vw_gold_wear_by_stand(catalog):
    """Creates gold view: wear metrics aggregated by stand (cage)."""
    spark = get_spark()
    source = f"{catalog}.silver.silver_operations_enriched"
    view = f"`{catalog}`.`gold`.`vw_gold_wear_by_stand`"
    spark.sql(f"""
    CREATE OR REPLACE VIEW {view} AS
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
    print(f"\u2713 Vue creee : {view}")


def create_vw_gold_wear_by_manufacturer(catalog):
    """Creates gold view: wear comparison by manufacturer."""
    spark = get_spark()
    source = f"{catalog}.silver.silver_operations_enriched"
    view = f"`{catalog}`.`gold`.`vw_gold_wear_by_manufacturer`"
    spark.sql(f"""
    CREATE OR REPLACE VIEW {view} AS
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
    print(f"\u2713 Vue creee : {view}")


def create_vw_gold_cylinder_lifecycle(catalog):
    """Creates gold view: cylinder lifecycle summary."""
    spark = get_spark()
    source = f"{catalog}.silver.silver_operations_enriched"
    view = f"`{catalog}`.`gold`.`vw_gold_cylinder_lifecycle`"
    spark.sql(f"""
    CREATE OR REPLACE VIEW {view} AS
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
    print(f"\u2713 Vue creee : {view}")


def create_vw_gold_mount_production(catalog):
    """Creates gold view: production summary by mount."""
    spark = get_spark()
    source = f"{catalog}.silver.silver_operations_enriched"
    view = f"`{catalog}`.`gold`.`vw_gold_mount_production`"
    spark.sql(f"""
    CREATE OR REPLACE VIEW {view} AS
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
    print(f"\u2713 Vue creee : {view}")


def create_vw_gold_tolerance_violations(catalog):
    """Creates gold view: operations where diameter exceeds stand tolerance."""
    spark = get_spark()
    source = f"{catalog}.silver.silver_operations_enriched"
    view = f"`{catalog}`.`gold`.`vw_gold_tolerance_violations`"
    spark.sql(f"""
    CREATE OR REPLACE VIEW {view} AS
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
        RollMaxDiamCapability AS capacite_max_rectifieuse
    FROM {source}
    WHERE Diameter_Within_Stand_Tolerance = false
    ORDER BY Date_Debut_Operation DESC
    """)
    print(f"\u2713 Vue creee : {view}")


def create_vw_gold_machine_performance(catalog):
    """Creates gold view: grinding machine performance metrics."""
    spark = get_spark()
    source = f"{catalog}.silver.silver_operations_enriched"
    view = f"`{catalog}`.`gold`.`vw_gold_machine_performance`"
    spark.sql(f"""
    CREATE OR REPLACE VIEW {view} AS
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
    print(f"\u2713 Vue creee : {view}")
