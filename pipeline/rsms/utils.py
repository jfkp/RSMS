"""DataFrame utility functions: dedup, NULL handling, column selection, sanitization."""

from pyspark.sql import functions as F
from pyspark.sql.types import *
from collections import Counter
import re
import unicodedata

def remove_Dups(df):
    print('Removing Duplicate values: ',end='')
    df_dup = df.dropDuplicates()
    print('Success!')
    print('***********************')
    return df_dup


def handle_NULLs(df,Columns):
    print('Replacing NULLs of Strings DataType with "Unknown": ', end='')
    df_string = df.fillna('Unknown',subset=Columns)
    print('Success!')
    print('Replacing NULLs of Numeric DataType with "0":  ', end='')
    df_numeric = df_string.fillna(0,subset=Columns)
    print('Success!')
    print('***********************')
    return df_numeric


def sanitize_column_names(df):
    """Cleans all column names of a DataFrame.

    - Strips leading/trailing whitespace
    - Replaces accented characters with non-accented equivalents (é->e, à->a, ü->u, etc.)
    - Replaces internal spaces with underscores
    - Removes all special characters (keeps only letters, digits, and underscores)

    Args:
        df: Input DataFrame (Spark or streaming)

    Returns:
        DataFrame with sanitized column names
    """
    renamed = []
    for col_name in df.columns:
        new_name = col_name.strip()
        # Normalize accented characters: é->e, à->a, ü->u, etc.
        new_name = unicodedata.normalize('NFKD', new_name).encode('ascii', 'ignore').decode('ascii')
        # Replace spaces with underscores
        new_name = re.sub(r'\s+', '_', new_name)
        # Remove all remaining special characters
        new_name = re.sub(r'[^a-zA-Z0-9_]', '', new_name)
        if new_name != col_name:
            renamed.append(f"  '{col_name}' -> '{new_name}'")
        df = df.withColumnRenamed(col_name, new_name)

    if renamed:
        print(f"Sanitized {len(renamed)} column(s):")
        for r in renamed:
            print(r)
    else:
        print("All column names are clean - no changes needed.")

    return df


def check_duplicate_columns(df):
    """Checks for duplicate column names in a DataFrame.

    Args:
        df: Input DataFrame (Spark or streaming)

    Returns:
        Dictionary of {column_name: count} for duplicate columns only.
        Empty dict if no duplicates found.
    """
    col_counts = Counter(df.columns)
    duplicates = {col: count for col, count in col_counts.items() if count > 1}

    if duplicates:
        print(f"WARNING: Found {len(duplicates)} duplicate column(s):")
        for col, count in duplicates.items():
            print(f"  '{col}' appears {count} times")
    else:
        print("No duplicate columns found.")

    return duplicates


def select_columns(df, columns):
    """Returns a new DataFrame with only the specified columns.

    The original DataFrame remains unchanged.

    Args:
        df: Source DataFrame (Spark or streaming)
        columns: List of column names to select

    Returns:
        New DataFrame containing only the requested columns

    Raises:
        ValueError: If any column in the list does not exist in the DataFrame
    """
    missing = [col for col in columns if col not in df.columns]
    if missing:
        raise ValueError(
            f"Column(s) not found in DataFrame: {missing}. "
            f"Available columns: {df.columns}"
        )

    return df.select(*columns)


def exclude_columns(df, columns):
    """Returns a new DataFrame with the specified columns removed.

    The original DataFrame remains unchanged.

    Args:
        df: Source DataFrame (Spark or streaming)
        columns: List of column names to exclude

    Returns:
        New DataFrame with all columns except the ones listed

    Raises:
        ValueError: If any column in the list does not exist in the DataFrame
    """
    missing = [col for col in columns if col not in df.columns]
    if missing:
        raise ValueError(
            f"Column(s) not found in DataFrame: {missing}. "
            f"Available columns: {df.columns}"
        )

    remaining = [col for col in df.columns if col not in columns]
    return df.select(*remaining)


def add_columns_from(df_target, df_source, columns, join_keys=None):
    """Returns a new DataFrame by adding columns from a source to a target DataFrame.

    Supports two modes:
    - Same lineage (join_keys=None): Both DataFrames must be derived from the same parent.
      Re-selects all target columns + new columns from df_source.
    - Join mode (join_keys=[...]): Joins df_target with df_source on the specified keys,
      then appends the requested columns. Works with any two DataFrames.

    Args:
        df_target: Target DataFrame to add columns to
        df_source: Source DataFrame containing the columns to add
        columns: List of column names to add from source
        join_keys: Optional list of column names to join on (default: None for same-lineage mode)

    Returns:
        New DataFrame with target columns + added columns from source

    Raises:
        ValueError: If any column is missing from source, already exists in target,
                    or join_keys are missing from either DataFrame
    """
    missing = [col for col in columns if col not in df_source.columns]
    if missing:
        raise ValueError(
            f"Column(s) not found in source DataFrame: {missing}. "
            f"Available columns: {df_source.columns}"
        )

    already_exists = [col for col in columns if col in df_target.columns]
    if already_exists:
        raise ValueError(
            f"Column(s) already exist in target DataFrame: {already_exists}. "
            "Remove them first or use a different column list."
        )

    if join_keys is None:
        # Same-lineage mode: re-select from source
        all_columns = df_target.columns + columns
        return df_source.select(*all_columns)
    else:
        # Join mode: works with any two DataFrames
        missing_in_target = [k for k in join_keys if k not in df_target.columns]
        missing_in_source = [k for k in join_keys if k not in df_source.columns]
        if missing_in_target:
            raise ValueError(f"Join key(s) not found in target DataFrame: {missing_in_target}")
        if missing_in_source:
            raise ValueError(f"Join key(s) not found in source DataFrame: {missing_in_source}")

        # Select only join keys + requested columns from source to avoid duplicates
        df_source_subset = df_source.select(join_keys + columns)
        return df_target.join(df_source_subset, on=join_keys, how="left")


def propagate_first_row_values(batch_df, columns):
    """Broadcasts the first non-null value of specified columns to all rows.

    Designed for use inside foreachBatch where each micro-batch is a regular DataFrame.
    Handles header-detail CSV patterns where metadata only appears in the first row.

    The original DataFrame remains unchanged.

    Args:
        batch_df: Batch DataFrame (NOT streaming — use inside foreachBatch)
        columns: List of column names to propagate

    Returns:
        New DataFrame with the specified columns filled with the first non-null value

    Raises:
        ValueError: If any column does not exist in the DataFrame
        RuntimeError: If the DataFrame is empty or no non-null value is found
    """
    missing = [col for col in columns if col not in batch_df.columns]
    if missing:
        raise ValueError(
            f"Column(s) not found in DataFrame: {missing}. "
            f"Available columns: {batch_df.columns}"
        )

    if batch_df.isEmpty():
        raise RuntimeError("Cannot propagate values from an empty DataFrame.")

    result = batch_df
    for col_name in columns:
        # Extract first non-null value
        first_row = result.select(col_name).filter(F.col(col_name).isNotNull()).first()
        if first_row is None:
            print(f"  WARNING: No non-null value found for '{col_name}', skipping.")
            continue

        first_val = first_row[0]
        # Preserve the original column type
        col_type = result.schema[col_name].dataType
        result = result.withColumn(col_name, F.lit(first_val).cast(col_type))
        print(f"  Propagated '{col_name}' = {first_val} to all rows")

    return result
