"""Silver layer: streaming transformations, profile split/join, enrichment."""

from pyspark.sql import functions as F
from delta.tables import DeltaTable
from rsms._spark import get_spark
from rsms.utils import select_columns
from rsms.streaming import delete_schema_location, delete_checkpoint
from rsms.bronze import get_rectification_columns, get_operation_columns


def read_silver_profile_tables(catalog, checkpoint_path=None, source_table="raw_profiles", source_schema="bronze", target_schema="silver", clean_checkpoints=False):
    """Reads from bronze as streaming, splits, joins, and returns two streaming DataFrames.

    Uses three independent readStream calls to avoid shared source issues.
    Stream-stream inner join propagates Numero_Montage and Numero_Cylindre to rectification rows.

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')
        checkpoint_path: Base path for streaming checkpoints. Required if clean_checkpoints=True.
        source_table: Source table name in bronze (default: 'raw_profiles')
        source_schema: Source schema (default: 'bronze')
        target_schema: Target schema for silver tables (default: 'silver')
        clean_checkpoints: If True, delete schema location and checkpoint for both silver tables (default: False)

    Returns:
        Tuple of (df_rectification, df_operations) streaming DataFrames

    Raises:
        FileNotFoundError: If the source table does not exist
    """
    spark = get_spark()
    try:
        source_full = f"{catalog}.{source_schema}.{source_table}"
        print(f"Reading from {source_full} as stream...")

        # Step 0a: Check source table exists
        print("Checking source table exists...")
        if not spark.catalog.tableExists(f"{catalog}.{source_schema}.{source_table}"):
            raise FileNotFoundError(
                f"Source table '{source_full}' does not exist. "
                f"Run the bronze pipeline first to create and populate it."
            )

        # Step 0b: Warn if table is empty (stream will wait for data)
        row_count = spark.read.table(source_full).count()
        if row_count == 0:
            print(f"  WARNING: Source table '{source_full}' is empty. "
                  f"The stream will wait for data to arrive from bronze.")
        else:
            print(f"  Source table has {row_count} rows.")

        # Step 0c: Clean checkpoints and schema locations (optional)
        if clean_checkpoints:
            if checkpoint_path is None:
                raise ValueError("checkpoint_path is required when clean_checkpoints=True")
            print("Cleaning checkpoints and schema locations...")
            for table_name in ["silver_profiles_rectification", "silver_profiles_operations"]:
                delete_schema_location(checkpoint_path, target_schema, table_name)
                delete_checkpoint(checkpoint_path, target_schema, table_name)
        else:
            print("Skipping checkpoint cleanup (incremental mode)")

        # Column definitions
        rectification_columns = get_rectification_columns()
        operation_columns = get_operation_columns()
        data_cols = [c for c in operation_columns if c != "_source_filename"]

        # Step 1: Three independent streaming reads from bronze
        df_stream_rect = spark.readStream.table(source_full)
        df_stream_join = spark.readStream.table(source_full)
        df_stream_ops = spark.readStream.table(source_full)

        # Step 2: Rectification measurements
        df_rect = select_columns(df_stream_rect, rectification_columns)

        # Step 3: Operations metadata for join (1 row per file after dropna)
        df_join_meta = select_columns(df_stream_join, operation_columns).dropna("all", subset=data_cols)

        # Step 4: Stream-stream inner join to propagate Numero_Montage and Numero_Cylindre
        df_rectification = df_rect.join(
            df_join_meta.select("_source_filename", "Numero_Montage", "Numero_Cylindre"),
            on="_source_filename",
            how="inner"
        )

        # Step 5: Drop _source_filename and _source_file from rectification
        columns_to_drop = ["_source_filename"]
        if "_source_file" in df_rectification.columns:
            columns_to_drop.append("_source_file")
        df_rectification = df_rectification.drop(*columns_to_drop)

        # Step 6: Operations stream (independent from the join stream)
        df_operations = select_columns(df_stream_ops, operation_columns).dropna("all", subset=data_cols)
        drop_ops = ["_source_filename"]
        if "_source_file" in df_operations.columns:
            drop_ops.append("_source_file")
        df_operations = df_operations.drop(*drop_ops)

        print(f"  Rectification: {len(df_rectification.columns)} cols (streaming)")
        print(f"  Operations: {len(df_operations.columns)} cols (streaming)")
        print("Read complete. Returning streaming DataFrames.")
        print("************************************")
        return df_rectification, df_operations

    except FileNotFoundError as e:
        print(f"\n\u274c {e}")
        raise
    except Exception as e:
        print(f"An error occurred while reading silver tables: {e}")
        raise


def write_silver_profile_tables(df_rectification, df_operations, catalog, checkpoint_path, target_schema="silver", continuous=False, processing_time="30 seconds"):
    """Ecrit deux streaming DataFrames dans les tables silver Delta via foreachBatch + MERGE (upsert).

    Protege contre les doublons en cas de retraitement (suppression de checkpoints,
    fichiers recharges en bronze, etc.) grace au MERGE sur cles naturelles.

    Cles de MERGE :
        - silver_profiles_rectification : (Numero_Cylindre, Numero_Montage, Profil_Apres_Rectification__Index)
        - silver_profiles_operations : (Numero_Cylindre, Numero_Montage)

    Avant chaque MERGE :
        - Filtrage des lignes avec merge keys NULL
        - Deduplication sur les merge keys (dropDuplicates)

    Modes supportes :
        - continuous=False (defaut) : trigger availableNow, traite tout puis s'arrete.
          Retourne un tuple de DataFrames batch relus pour inspection.
        - continuous=True : trigger processingTime, tourne en continu.
          Retourne un tuple de StreamingQuery actifs.

    Args:
        df_rectification: Streaming DataFrame (mesures + Numero_Montage + Numero_Cylindre)
        df_operations: Streaming DataFrame (colonnes metadata operations)
        catalog: Nom du Unity Catalog (ex: 'fe_med_prd')
        checkpoint_path: Chemin de base pour les checkpoints streaming
        target_schema: Schema cible pour les tables silver (defaut: 'silver')
        continuous: Si True, les streams tournent en continu (defaut: False)
        processing_time: Intervalle de trigger en mode continu (defaut: '30 seconds')

    Returns:
        - continuous=False: Tuple de (df_rectification, df_operations) DataFrames batch
        - continuous=True: Tuple de (rect_query, ops_query) StreamingQuery actifs
    """
    spark = get_spark()
    try:

        rect_table_name = f"{catalog}.{target_schema}.silver_profiles_rectification"
        ops_table_name = f"{catalog}.{target_schema}.silver_profiles_operations"

        rect_checkpoint = f"{checkpoint_path}/{target_schema}/silver_profiles_rectification/checkpoint"
        ops_checkpoint = f"{checkpoint_path}/{target_schema}/silver_profiles_operations/checkpoint"

        # -- Cles de MERGE pour chaque table --
        rect_merge_keys = ["Numero_Cylindre", "Numero_Montage", "Profil_Apres_Rectification__Index"]
        ops_merge_keys = ["Numero_Cylindre", "Numero_Montage"]

        def _make_merge_batch(full_target, merge_keys):
            """Cree une fonction foreachBatch qui fait un MERGE (upsert) dans la table cible."""

            def _process_batch(batch_df, batch_id):
                if batch_df.isEmpty():
                    print(f"  Batch {batch_id}: vide, skip.")
                    return

                # Filtrer les lignes avec merge keys NULL (evite ambiguite NULL=NULL)
                df_clean = batch_df
                for key in merge_keys:
                    df_clean = df_clean.filter(F.col(key).isNotNull())

                # Dedupliquer sur les merge keys (garde la derniere occurrence)
                df_clean = df_clean.dropDuplicates(merge_keys)

                if df_clean.isEmpty():
                    print(f"  Batch {batch_id}: aucune ligne valide apres filtrage NULL, skip.")
                    return

                # MERGE (upsert) dans la table cible
                if spark.catalog.tableExists(full_target):
                    dt = DeltaTable.forName(spark, full_target)
                    condition = " AND ".join(
                        [f"target.`{k}` = source.`{k}`" for k in merge_keys]
                    )
                    (dt.alias("target")
                        .merge(df_clean.alias("source"), condition)
                        .whenMatchedUpdateAll()
                        .whenNotMatchedInsertAll()
                        .execute())
                else:
                    # Premier run : creation de la table
                    df_clean.write.format("delta").saveAsTable(full_target)

                count = spark.read.table(full_target).count()
                print(f"  \u2713 Batch {batch_id}: merge dans {full_target} ({count} lignes total)")

            return _process_batch

        if continuous:
            print(f"Demarrage des streams CONTINUS vers silver (intervalle: {processing_time})...")

            # -- Stream operations (MERGE) --
            print(f"  Demarrage stream operations vers {ops_table_name}...")
            ops_query = (df_operations.writeStream
                .foreachBatch(_make_merge_batch(ops_table_name, ops_merge_keys))
                .queryName("write_silver_profiles_operations")
                .trigger(processingTime=processing_time)
                .option("checkpointLocation", ops_checkpoint)
                .start()
            )

            # -- Stream rectification (MERGE) --
            print(f"  Demarrage stream rectification vers {rect_table_name}...")
            rect_query = (df_rectification.writeStream
                .foreachBatch(_make_merge_batch(rect_table_name, rect_merge_keys))
                .queryName("write_silver_profiles_rectification")
                .trigger(processingTime=processing_time)
                .option("checkpointLocation", rect_checkpoint)
                .start()
            )

            print("Les deux streams silver tournent. Ils detecteront les nouvelles donnees du bronze.")
            print("Utilisez query.stop() pour arreter, ou query.awaitTermination() pour bloquer.")
            print("************************************")
            return rect_query, ops_query
        else:
            # -- Mode availableNow : traite tout puis s'arrete --

            # Ecriture operations (MERGE)
            print(f"Ecriture operations vers {ops_table_name} (MERGE)...")
            ops_query = (df_operations.writeStream
                .foreachBatch(_make_merge_batch(ops_table_name, ops_merge_keys))
                .queryName("write_silver_profiles_operations")
                .trigger(availableNow=True)
                .option("checkpointLocation", ops_checkpoint)
                .start()
            )
            ops_query.awaitTermination()

            # Ecriture rectification (MERGE)
            print(f"Ecriture rectification vers {rect_table_name} (MERGE)...")
            rect_query = (df_rectification.writeStream
                .foreachBatch(_make_merge_batch(rect_table_name, rect_merge_keys))
                .queryName("write_silver_profiles_rectification")
                .trigger(availableNow=True)
                .option("checkpointLocation", rect_checkpoint)
                .start()
            )
            rect_query.awaitTermination()

            # Relecture batch pour inspection
            df_rect_batch = spark.read.table(rect_table_name)
            df_ops_batch = spark.read.table(ops_table_name)

            print(f"  Rectification: {df_rect_batch.count()} lignes apres MERGE.")
            print(f"  Operations: {df_ops_batch.count()} lignes apres MERGE.")
            print("Tables silver chargees avec succes (mode MERGE).")
            print("************************************")
            return df_rect_batch, df_ops_batch

    except Exception as e:
        print(f"Erreur lors de l'ecriture des tables silver: {e}")
        raise


def stream_to_silver(
    catalog,
    source_table,
    target_table,
    transform_fn,
    merge_keys,
    checkpoint_path,
    source_schema="bronze",
    target_schema="silver",
    checkpoint_subdir=None,
    trigger_mode="availableNow"
):
    """Incrementally streams data from source to target using foreachBatch + Delta MERGE.

    Uses readStream on a Delta table to detect new/changed rows, applies a user-defined
    transformation function, then MERGEs (upserts) into the target table.
    trigger(availableNow=True) processes all pending changes then stops.

    Before MERGE, rows with NULL merge keys are filtered out and the batch is
    deduplicated on the merge keys to prevent DELTA_MULTIPLE_SOURCE_ROW_MATCHING errors.

    Args:
        catalog:      Unity Catalog name (e.g., 'fe_med_prd')
        source_table:     Source table name (e.g., 'raw_stands')
        target_table:     Target table name (e.g., 'silver_stands')
        transform_fn:     Callable(DataFrame) -> DataFrame with silver transformations
        merge_keys:       List of column names for the MERGE condition
        source_schema:    Source schema (default: 'bronze')
        target_schema:    Target schema (default: 'silver')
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
            print(f"  Batch {batch_id}: empty, skipping.")
            return

        # Apply user transformations
        df_transformed = transform_fn(batch_df)

        # Filter out rows where any merge key is NULL (prevents NULL=NULL ambiguity)
        for key in merge_keys:
            df_transformed = df_transformed.filter(F.col(key).isNotNull())

        # Deduplicate on merge keys (keeps last occurrence per key)
        df_transformed = df_transformed.dropDuplicates(merge_keys)

        if df_transformed.isEmpty():
            print(f"  Batch {batch_id}: no valid rows after filtering NULL keys, skipping.")
            return

        # MERGE into target (upsert)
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
