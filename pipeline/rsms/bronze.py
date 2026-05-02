"""Bronze layer: load CSV files from Volumes into Delta tables via Auto Loader."""

from pyspark.sql.types import *
from pyspark.sql import functions as F
from rsms._spark import get_spark, get_dbutils
from rsms.schemas import (
    get_stand_schema, get_mount_schema, get_manufacturer_schema,
    get_machine_schema, get_Sapitem_schema,
)
from rsms.utils import sanitize_column_names, check_duplicate_columns
from rsms.streaming import delete_schema_location, delete_checkpoint


def read_raw_table_stream(path, filename, table_python_schema, delimiter=";", checkpoint_path=None, db_schema=None, table_name=None):
    """Reads a CSV file using Auto Loader and returns a streaming DataFrame with typed columns.

    Args:
        path: External location path containing the CSV files
        filename: Name of the CSV file to load (e.g., 'RSMS_Ref_Stands.csv')
        table_python_schema: PySpark StructType defining the target table schema
        delimiter: CSV delimiter character (default: ';')
        checkpoint_path: Base path for checkpoints (optional, enables schemaLocation)
        db_schema: Database schema name (e.g., 'bronze') for schemaLocation path
        table_name: Table name for schemaLocation path

    Returns:
        Streaming DataFrame with columns cast to the target types

    Raises:
        ValueError: If duplicate column names are found in the CSV header
    """
    spark = get_spark()
    dbutils = get_dbutils()
    # Build select expressions: cast each column to its target type
    select_exprs = []
    for f in table_python_schema.fields:
        if isinstance(f.dataType, TimestampType):
            select_exprs.append(F.expr(f"try_cast(`{f.name}` AS TIMESTAMP)").alias(f.name))
        elif isinstance(f.dataType, StringType):
            select_exprs.append(F.col(f.name).alias(f.name))
        else:
            target_type = f.dataType.simpleString()
            select_exprs.append(F.expr(f"try_cast(`{f.name}` AS {target_type})").alias(f.name))

    # Read with Auto Loader - no schema enforcement, header-based column matching
    reader = (spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("header", "true")
        .option("delimiter", delimiter)
        .option("pathGlobFilter", filename)
    )

    # Add schemaLocation when checkpoint info is provided (required by cloudFiles)
    if checkpoint_path and db_schema and table_name:
        schema_loc = f"{checkpoint_path}/{db_schema}/{table_name}/schemalocation"
        reader = reader.option("cloudFiles.schemaLocation", schema_loc)

    raw_df = reader.load(path)

    # Strip whitespace from column names (CSV headers may have trailing spaces)
    for col_name in raw_df.columns:
        stripped = col_name.strip()
        if col_name != stripped:
            raw_df = raw_df.withColumnRenamed(col_name, stripped)

    # Check for duplicate column names in the CSV header
    duplicates = check_duplicate_columns(raw_df)
    if duplicates:
        raise ValueError(
            f"Duplicate column(s) found in '{filename}': "
            + ", ".join(f"'{col}' ({count}x)" for col, count in duplicates.items())
            + ". Fix the source CSV or use read_raw_table_stream_infer with rescued data column."
        )

    df = raw_df.select(*select_exprs)

    return df


def read_raw_table_stream_infer(path, filename, checkpoint_path, db_schema, table_name, delimiter=";", schema_hints=None, max_files_per_trigger=None, use_managed_file_events=True):
    """Reads a CSV file using Auto Loader with schema inference, schema evolution, and rescued data column.

    Args:
        path: External location path containing the CSV files
        filename: Name of the CSV file to load (e.g., 'RSMS_Ref_Stands.csv')
        checkpoint_path: Base path for checkpoints (e.g., external location URL)
        db_schema: Database schema name (e.g., 'bronze')
        table_name: Table name used to build the schema location subfolder
        delimiter: CSV delimiter character (default: ';')
        schema_hints: Optional dict of column name -> type overrides (e.g., {'Id': 'INT', 'IsActive': 'BOOLEAN'})
                      Applied via try_cast after inference to correct specific columns
        max_files_per_trigger: Maximum number of files to process per micro-batch (default: None = all available files).
                               Useful to control throughput and memory usage in continuous mode.
        use_managed_file_events: If True, use managed file events for file discovery (default: True)

    Returns:
        Streaming DataFrame with inferred column types, schema evolution,
        _rescued_data column, _source_file (decoded full path), and _source_filename (decoded name without extension)
    """
    spark = get_spark()
    # Build schema location: {checkpoint_path}/{db_schema}/{table_name}/schemalocation
    schema_location = f"{checkpoint_path}/{db_schema}/{table_name}/schemalocation"

    # Read with Auto Loader - schema inference + schema evolution + rescued data
    reader = (spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaLocation", schema_location)
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("rescuedDataColumn", "_rescued_data")
        .option("header", "true")
        .option("delimiter", delimiter)
        .option("pathGlobFilter", filename)
    )

    # Limit number of files per micro-batch (optional)
    if max_files_per_trigger is not None:
        reader = reader.option("cloudFiles.maxFilesPerTrigger", str(max_files_per_trigger))
        print(f"  Max files per trigger: {max_files_per_trigger}")

    # Use managed file events if enabled on the external location
    if use_managed_file_events:
        reader = reader.option("cloudFiles.useManagedFileEvents", "true")
        print("  Using managed file events for file discovery")

    df = reader.load(path)

    # Add decoded source file path and filename (without extension) from Auto Loader metadata
    # url_decode converts %20 -> space, %2F -> /, etc.
    df = df.withColumn("_source_file", F.expr("url_decode(_metadata.file_path)"))
    df = df.withColumn("_source_filename", F.regexp_replace(F.element_at(F.split(F.col("_source_file"), "/"), -1), r"\.[^.]+$", ""))

    # Trim whitespace from column headers
    for col_name in df.columns:
        stripped = col_name.strip()
        if stripped != col_name:
            df = df.withColumnRenamed(col_name, stripped)

    # Apply optional schema hints (override specific column types)
    if schema_hints:
        for col_name, target_type in schema_hints.items():
            df = df.withColumn(col_name, F.expr(f"try_cast(`{col_name}` AS {target_type})"))

    return df


def write_raw_table_stream(df, catalog, db_schema, table_name, checkpoint_path, mode="overwrite", merge_keys=["Id"]):
    """Writes a streaming DataFrame to a Delta table.

    Args:
        df: Streaming DataFrame to write
        catalog: Unity Catalog name (e.g., 'fe_med_prd')
        db_schema: Database schema name (e.g., 'bronze')
        table_name: Table name (e.g., 'raw_stands')
        checkpoint_path: Base path for checkpoints (e.g., external location URL)
        mode: 'overwrite' for full load, 'merge' for incremental with deduplication
        merge_keys: List of column names for the MERGE ON condition (default: ['Id'])
    """
    # Resolve catalog from environment

    # Build fully qualified table name
    full_table_name = f"`{catalog}`.`{db_schema}`.`{table_name}`"

    # Build checkpoint location: {checkpoint_path}/{db_schema}/{table_name}/checkpoint
    checkpoint_location = f"{checkpoint_path}/{db_schema}/{table_name}/checkpoint"

    if mode == "merge":
        # Incremental: MERGE INTO to handle duplicates
        merge_condition = " AND ".join([f"target.`{k}` = source.`{k}`" for k in merge_keys])
        view_name = f"source_{table_name}"
        def merge_into_table(batch_df, batch_id):
            batch_df.createOrReplaceTempView(view_name)
            batch_df.sparkSession.sql(f"""
                MERGE INTO {full_table_name} AS target
                USING {view_name} AS source
                ON {merge_condition}
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
            """)
        write_fn = merge_into_table
    else:
        # Initial load: overwrite with mergeSchema to preserve new columns from schema evolution
        def overwrite_table(batch_df, batch_id):
            batch_df.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable(full_table_name)
        write_fn = overwrite_table

    (df.writeStream
        .foreachBatch(write_fn)
        .option("checkpointLocation", checkpoint_location)
        .trigger(availableNow=True)
        .start()
    )


def load_raw_table_stream(table_name, catalog, db_schema, path, filename, table_python_schema, checkpoint_path, delimiter=";", mode="overwrite", merge_keys=["Id"]):
    """Orchestrator: reads CSV via Auto Loader and writes to Delta table.

    Args:
        table_name: Name of the target table (e.g., 'raw_stands')
        catalog: Unity Catalog name (e.g., 'fe_med_prd')
        db_schema: Database schema name in the catalog (e.g., 'bronze')
        path: External location path containing the CSV files
        filename: Name of the CSV file to load (e.g., 'RSMS_Ref_Stands.csv')
        table_python_schema: PySpark StructType defining the target table schema
        checkpoint_path: Base path for checkpoints (e.g., external location URL)
        delimiter: CSV delimiter character (default: ';')
        mode: 'overwrite' for initial load, 'merge' for incremental with deduplication
        merge_keys: List of column names for the MERGE ON condition (default: ['Id'])
    """
    spark = get_spark()
    try:
        print(f'Loading {table_name} into `{catalog}`.`{db_schema}`.`{table_name}` (mode={mode})')

        # Step 1: Read source CSV as streaming DataFrame
        df = read_raw_table_stream(path, filename, table_python_schema, delimiter,
                                   checkpoint_path=checkpoint_path, db_schema=db_schema, table_name=table_name)

        # Step 2: Write to Delta table
        write_raw_table_stream(df, catalog, db_schema, table_name, checkpoint_path, mode, merge_keys)

        print("************************************")
    except Exception as e:
        print(f"An error occurred while loading {table_name}: {e}")


def load_raw_table(table_name, catalog, db_schema, path, filename, table_python_schema, delimiter=";"):
    """Generic batch function to load a CSV file into a Delta table using spark.read.

    Args:
        table_name: Name of the target table (e.g., 'raw_stands')
        catalog: Unity Catalog name (e.g., 'fe_med_prd')
        db_schema: Database schema name in the catalog (e.g., 'bronze')
        path: External location path containing the CSV files
        filename: Name of the CSV file to load (e.g., 'RSMS_Ref_Stands.csv')
        table_python_schema: PySpark StructType defining the target table schema
        delimiter: CSV delimiter character (default: ';')

    Raises:
        ValueError: If duplicate column names are found in the CSV header
    """
    spark = get_spark()
    try:
        full_table_name = f"`{catalog}`.`{db_schema}`.`{table_name}`"
        print(f'Loading {table_name} into {full_table_name}')

        # Read CSV file as batch
        raw_df = (spark.read
            .format("csv")
            .option("header", "true")
            .option("delimiter", delimiter)
            .option("inferSchema", "false")
            .load(f"{path}/{filename}")
        )

        # Trim whitespace from CSV column headers (e.g., 'IsRealized ' -> 'IsRealized')
        for col_name in raw_df.columns:
            raw_df = raw_df.withColumnRenamed(col_name, col_name.strip())

        # Check for duplicate column names in the CSV header
        duplicates = check_duplicate_columns(raw_df)
        if duplicates:
            raise ValueError(
                f"Duplicate column(s) found in '{filename}': "
                + ", ".join(f"'{col}' ({count}x)" for col, count in duplicates.items())
                + ". Fix the source CSV before loading."
            )

        # Build select expressions using try_cast for all types
        # This handles malformed data (e.g., column shifts from embedded delimiters)
        # Only schema columns are selected, index column is automatically excluded
        select_exprs = []
        for f in table_python_schema.fields:
            if isinstance(f.dataType, StringType):
                select_exprs.append(F.col(f.name).alias(f.name))
            else:
                target_type = f.dataType.simpleString()
                select_exprs.append(F.expr(f"try_cast(`{f.name}` AS {target_type})").alias(f.name))

        df = raw_df.select(*select_exprs)

        # Overwrite the existing table
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(full_table_name)

        print("************************************")
    except Exception as e:
        print(f"An error occurred while loading {table_name}: {e}")


def load_all_raw_tables(catalog, db_schema, path, delimiter=";"):
    """Load all raw tables using batch spark.read (overwrite mode).

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')
        db_schema: Database schema name in the catalog (e.g., 'bronze')
        path: External location path containing the CSV files
        delimiter: CSV delimiter character (default: ';')
    """
    spark = get_spark()
    tables = [
        ("raw_stands",      "RSMS_Ref_Stands.csv",        get_stand_schema()),
        ("raw_mounts",      "RSMS_Ref_Mounts.csv",        get_mount_schema()),
        ("raw_manufacters", "RSMS_Ref_Manufacturers.csv",  get_manufacturer_schema()),
        ("raw_machines",    "RSMS_Ref_Machines.csv",       get_machine_schema()),
        ("raw_SAPitems",    "RSMS_Ref_SAPItems.csv",       get_Sapitem_schema()),
    ]
    try:
        for table_name, filename, table_python_schema in tables:
            load_raw_table(table_name, catalog, db_schema, path, filename, table_python_schema, delimiter)
        print("All raw tables loaded successfully.")
    except Exception as e:
        print(f"An error occurred while loading raw tables: {e}")


def load_all_raw_tables_stream(catalog, db_schema, path, checkpoint_path, delimiter=";", mode="overwrite"):
    """Load all raw tables into the specified schema using Auto Loader (cloudFiles).
    
    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')
        db_schema: Database schema name in the catalog (e.g., 'bronze')
        path: External location path containing the CSV files
        checkpoint_path: Base path for Auto Loader checkpoints
        delimiter: CSV delimiter character (default: ';')
        mode: 'overwrite' for initial load, 'merge' for incremental with deduplication
    """
    tables = [
        ("raw_stands",      "RSMS_Ref_Stands.csv",        get_stand_schema()),
        ("raw_mounts",      "RSMS_Ref_Mounts.csv",        get_mount_schema()),
        ("raw_manufacters", "RSMS_Ref_Manufacturers.csv",  get_manufacturer_schema()),
        ("raw_machines",    "RSMS_Ref_Machines.csv",       get_machine_schema()),
        ("raw_SAPitems",    "RSMS_Ref_SAPItems.csv",       get_Sapitem_schema()),
    ]
    try:
        for table_name, filename, table_python_schema in tables:
            load_raw_table_stream(table_name, catalog, db_schema, path, filename, table_python_schema, checkpoint_path, delimiter, mode)
        print("All raw tables loaded successfully.")
    except Exception as e:
        print(f"An error occurred while loading raw tables: {e}")


def read_raw_profile_rectifications(catalog, path, filename, checkpoint_path, table_name="raw_profiles", db_schema="bronze", delimiter=",", clean_checkpoints=False, max_files_per_trigger=None, use_managed_file_events=True):
    """Reads profile rectification CSV data and returns a sanitized streaming DataFrame.

    Steps:
    1. Clean checkpoints (optional) to force reprocessing
    2. Check source directory for matching files and schema location
    3. Read CSV via Auto Loader with schema inference
    4. Sanitize column names

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')
        path: External location path containing the profile CSV files
        filename: Name or glob pattern of the CSV file(s) (e.g., 'RSMS_Prof_*.csv')
        checkpoint_path: Base path for checkpoints (e.g., external location URL)
        table_name: Table name used for checkpoint subfolder (default: 'raw_profiles')
        db_schema: Database schema name used for checkpoint subfolder (default: 'bronze')
        delimiter: CSV delimiter character (default: ',')
        clean_checkpoints: If True, delete schema location and checkpoint before reading (default: False)
        max_files_per_trigger: Max number of files to process per micro-batch (default: None = all available)
        use_managed_file_events: If True, use managed file events for file discovery (default: True)

    Returns:
        Sanitized streaming DataFrame (df_clean)

    Raises:
        FileNotFoundError: If no files found AND no schema from a previous run exists
    """
    dbutils = get_dbutils()
    try:
        print(f"Reading profile rectifications for {catalog}.{db_schema}.{table_name}")

        # Step 1: Clean checkpoints (optional)
        if clean_checkpoints:
            print("Step 1: Cleaning checkpoints...")
            delete_schema_location(checkpoint_path, db_schema, table_name)
            delete_checkpoint(checkpoint_path, db_schema, table_name)
        else:
            print("Step 1: Skipping checkpoint cleanup (incremental mode)")

        # Step 2: Check source directory and schema location
        print("Step 2: Checking source directory and schema location...")

        import fnmatch

        # Check if schema already exists from a previous run
        schema_location = f"{checkpoint_path}/{db_schema}/{table_name}/schemalocation"
        schema_exists = False
        try:
            dbutils.fs.ls(schema_location)
            schema_exists = True
            print(f"  Schema location found (from previous run)")
        except Exception:
            schema_exists = False
            print(f"  No schema location found (first run)")

        # Check for matching files in the source directory
        has_files = False
        try:
            files = dbutils.fs.ls(path)
            matching_files = [f.name for f in files if fnmatch.fnmatch(f.name, filename)]
            has_files = len(matching_files) > 0
            print(f"  Found {len(matching_files)} file(s) matching '{filename}'")
        except Exception as e:
            print(f"  WARNING: Could not list directory '{path}': {e}")

        # Decide whether to proceed
        if not has_files and not schema_exists:
            raise FileNotFoundError(
                f"No files matching '{filename}' found in '{path}' and no schema from a previous run. "
                f"Auto Loader requires at least one file for the initial schema inference. "
                f"Please add a CSV file to the source directory before starting the stream."
            )
        elif not has_files and schema_exists:
            print(f"  Directory is empty but schema already inferred. Stream will wait for new files.")

        # Step 3: Read CSV via Auto Loader with schema inference
        print("Step 3: Reading CSV with Auto Loader (schema inference)...")
        df_raw = read_raw_table_stream_infer(
            path, filename, checkpoint_path, db_schema, table_name, delimiter,
            max_files_per_trigger=max_files_per_trigger,
            use_managed_file_events=use_managed_file_events
        )

        # Step 4: Sanitize column names
        print("Step 4: Sanitizing column names...")
        df_clean = sanitize_column_names(df_raw)

        print("Read complete. Returning sanitized streaming DataFrame.")
        print("************************************")
        return df_clean

    except FileNotFoundError as e:
        print(f"\n\u274c {e}")
        raise
    except Exception as e:
        print(f"An error occurred while reading profile rectifications: {e}")
        raise


def write_raw_profile_rectifications(df_clean, catalog, checkpoint_path, table_name="raw_profiles", db_schema="bronze", continuous=False, processing_time="30 seconds"):
    """Writes a streaming DataFrame to a bronze Delta table.

    Supports two modes:
    - continuous=False (default): Uses availableNow trigger, processes all data and stops.
      Returns a batch DataFrame read back from the table.
    - continuous=True: Uses processingTime trigger, keeps running to detect new files.
      Returns the active streaming query object.

    Args:
        df_clean: Sanitized streaming DataFrame to write
        catalog: Unity Catalog name (e.g., 'fe_med_prd')
        checkpoint_path: Base path for checkpoints (e.g., external location URL)
        table_name: Target table name (default: 'raw_profiles')
        db_schema: Database schema name (default: 'bronze')
        continuous: If True, stream runs continuously (default: False)
        processing_time: Trigger interval for continuous mode (default: '30 seconds')

    Returns:
        - continuous=False: Batch DataFrame read back from the bronze Delta table
        - continuous=True: Active StreamingQuery object
    """
    spark = get_spark()
    try:
        full_table_name = f"`{catalog}`.`{db_schema}`.`{table_name}`"
        query_name = f"write_{db_schema}_{table_name}"
        checkpoint_location = f"{checkpoint_path}/{db_schema}/{table_name}/checkpoint"

        if continuous:
            print(f"Starting CONTINUOUS stream to {full_table_name} (query: {query_name}, interval: {processing_time})...")
            query = (df_clean.writeStream
                .format("delta")
                .outputMode("append")
                .queryName(query_name)
                .trigger(processingTime=processing_time)
                .option("checkpointLocation", checkpoint_location)
                .option("mergeSchema", "true")
                .toTable(full_table_name)
            )
            print(f"Stream '{query_name}' is running. Drop new files into the source directory to process them.")
            print(f"Use query.stop() to stop the stream, or query.awaitTermination() to block.")
            print("************************************")
            return query
        else:
            print(f"Writing profile rectifications to {full_table_name} (query: {query_name})...")
            query = (df_clean.writeStream
                .format("delta")
                .outputMode("append")
                .queryName(query_name)
                .trigger(availableNow=True)
                .option("checkpointLocation", checkpoint_location)
                .option("mergeSchema", "true")
                .toTable(full_table_name)
            )
            query.awaitTermination()

            df_batch = spark.read.table(f"{catalog}.{db_schema}.{table_name}")
            row_count = df_batch.count()
            print(f"Written {row_count} rows to {full_table_name}")
            print("************************************")
            return df_batch

    except Exception as e:
        print(f"An error occurred while writing profile rectifications: {e}")
        raise


def get_rectification_columns():
    """Returns the list of rectification profile measurement column names.

    Returns:
        List of column names (8 measurement columns + _source_filename)
    """
    return [
        "Profil_Apres_Rectification__Index",
        "Profil_Apres_Rectification_Position_Cylindre_mm",
        "Profil_Apres_Rectification__Rectification",
        "Profil_Apres_Rectification__Deviation",
        "Profil_Avant_Rectification__Index",
        "Profil_Avant_Rectification_Position_Cylindre_mm",
        "Profil_Avant_Rectification__Rectification",
        "Profil_Avant_Rectification__Deviation",
        "_source_filename",
    ]


def get_operation_columns():
    """Returns the list of operation/metadata column names.

    Returns:
        List of column names (18 metadata columns + _source_filename)
    """
    return [
        "Numero_Cylindre", "Fabricant",
        "Date_Debut_Operation", "Date_Fin_Operation",
        "Rectifieuse", "Cage_Associee", "Numero_Montage",
        "Diametre_Centre_Rectification_Precedente",
        "Diametre_Centre_Avant_Operation",
        "Diametre_Centre_Apres_Operation",
        "Usure_Totale", "Usure_Normale", "Usure_Anormale",
        "Rectification_Totale", "Rectification_Normale", "Rectification_Anormale",
        "Date_Profil_Apres_Rectification",
        "Rectifieuse_Precedente",
        "_source_filename",
    ]
