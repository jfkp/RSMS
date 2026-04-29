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
    """Writes two streaming DataFrames to silver Delta tables in append mode.

    Supports two modes:
    - continuous=False (default): Uses availableNow trigger, processes all data and stops.
      Returns a tuple of batch DataFrames read back for inspection.
    - continuous=True: Uses processingTime trigger, keeps running to detect new data from bronze.
      Returns a tuple of active streaming query objects.

    Args:
        df_rectification: Streaming DataFrame (measurements + Numero_Montage + Numero_Cylindre)
        df_operations: Streaming DataFrame (metadata columns)
        catalog: Unity Catalog name (e.g., 'fe_med_prd')
        checkpoint_path: Base path for streaming checkpoints
        target_schema: Target schema for silver tables (default: 'silver')
        continuous: If True, streams run continuously (default: False)
        processing_time: Trigger interval for continuous mode (default: '30 seconds')

    Returns:
        - continuous=False: Tuple of (df_rectification, df_operations) batch DataFrames
        - continuous=True: Tuple of (rect_query, ops_query) active StreamingQuery objects
    """
    spark = get_spark()
    try:

        rect_table = f"`{catalog}`.`{target_schema}`.`silver_profiles_rectification`"
        ops_table = f"`{catalog}`.`{target_schema}`.`silver_profiles_operations`"

        rect_checkpoint = f"{checkpoint_path}/{target_schema}/silver_profiles_rectification/checkpoint"
        ops_checkpoint = f"{checkpoint_path}/{target_schema}/silver_profiles_operations/checkpoint"

        if continuous:
            print(f"Starting CONTINUOUS streams to silver (interval: {processing_time})...")

            print(f"  Starting operations stream to {ops_table}...")
            ops_query = (df_operations.writeStream
                .format("delta")
                .outputMode("append")
                .queryName("write_silver_profiles_operations")
                .trigger(processingTime=processing_time)
                .option("checkpointLocation", ops_checkpoint)
                .option("mergeSchema", "true")
                .toTable(ops_table)
            )

            print(f"  Starting rectification stream to {rect_table}...")
            rect_query = (df_rectification.writeStream
                .format("delta")
                .outputMode("append")
                .queryName("write_silver_profiles_rectification")
                .trigger(processingTime=processing_time)
                .option("checkpointLocation", rect_checkpoint)
                .option("mergeSchema", "true")
                .toTable(rect_table)
            )

            print("Both silver streams are running. They will pick up new data from bronze automatically.")
            print("Use query.stop() to stop, or query.awaitTermination() to block.")
            print("************************************")
            return rect_query, ops_query
        else:
            # Write operations stream
            print(f"Writing operations to {ops_table}...")
            ops_query = (df_operations.writeStream
                .format("delta")
                .outputMode("append")
                .queryName("write_silver_profiles_operations")
                .trigger(availableNow=True)
                .option("checkpointLocation", ops_checkpoint)
                .option("mergeSchema", "true")
                .toTable(ops_table)
            )
            ops_query.awaitTermination()

            # Write rectification stream
            print(f"Writing rectification to {rect_table}...")
            rect_query = (df_rectification.writeStream
                .format("delta")
                .outputMode("append")
                .queryName("write_silver_profiles_rectification")
                .trigger(availableNow=True)
                .option("checkpointLocation", rect_checkpoint)
                .option("mergeSchema", "true")
                .toTable(rect_table)
            )
            rect_query.awaitTermination()

            # Read back as batch for inspection
            df_rect_batch = spark.read.table(f"{catalog}.{target_schema}.silver_profiles_rectification")
            df_ops_batch = spark.read.table(f"{catalog}.{target_schema}.silver_profiles_operations")

            print(f"  Rectification: {df_rect_batch.count()} rows written.")
            print(f"  Operations: {df_ops_batch.count()} rows written.")
            print("Silver tables loaded successfully.")
            print("************************************")
            return df_rect_batch, df_ops_batch

    except Exception as e:
        print(f"An error occurred while writing silver tables: {e}")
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
