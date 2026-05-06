"""Streaming checkpoint management and monitoring utilities."""

from rsms._spark import get_spark, get_dbutils
import json as _json

def delete_schema_location(checkpoint_path, db_schema, table_name):
    """Deletes the Auto Loader schema location for a table.

    Forces schema re-inference on the next run.

    Args:
        checkpoint_path: Base path for checkpoints (e.g., external location URL)
        db_schema: Database schema name (e.g., 'bronze')
        table_name: Table name (e.g., 'raw_profiles')
    """
    dbutils = get_dbutils()
    path = f"{checkpoint_path}/{db_schema}/{table_name}/schemalocation"
    try:
        dbutils.fs.rm(path, recurse=True)
        print(f"Schema location deleted: {path}")
    except Exception as e:
        print(f"Could not delete schema location '{path}': {e}")


def delete_checkpoint(checkpoint_path, db_schema, table_name):
    """Deletes the streaming checkpoint for a table.

    Forces the stream to reprocess all data from scratch on the next run.

    Args:
        checkpoint_path: Base path for checkpoints (e.g., external location URL)
        db_schema: Database schema name (e.g., 'bronze')
        table_name: Table name (e.g., 'raw_profiles')
    """
    dbutils = get_dbutils()
    path = f"{checkpoint_path}/{db_schema}/{table_name}/checkpoint"
    try:
        dbutils.fs.rm(path, recurse=True)
        print(f"Checkpoint deleted: {path}")
    except Exception as e:
        print(f"Could not delete checkpoint '{path}': {e}")


def clean_streaming_checkpoints(checkpoint_path, streaming_tables, clean_table_dirs=True):
    """Deletes all checkpoint and schema location directories for specified streaming tables.

    Forces all streams to reprocess from scratch on next run.

    Args:
        checkpoint_path: Base path for checkpoints (e.g., external location URL)
        streaming_tables: Dict mapping schema names to lists of table names
                         e.g., {"bronze": ["raw_profiles"], "silver": ["silver_stands"]}
        clean_table_dirs: If True (default), also removes the table-level directory
                         (e.g., bronze/raw_profiles/) after deleting checkpoint/ and schemalocation/.
                         If False, only removes checkpoint/ and schemalocation/ subdirectories.
    """
    dbutils = get_dbutils()
    for schema, tables in streaming_tables.items():
        print(f"\n{'=' * 50}")
        print(f"Schema: {schema}")
        print(f"{'=' * 50}")
        for table_name in tables:
            print(f"\n  \u2192 {table_name}")
            try:
                delete_schema_location(checkpoint_path, schema, table_name)
            except Exception as e:
                print(f"    (schema location: {e})")
            try:
                delete_checkpoint(checkpoint_path, schema, table_name)
            except Exception as e:
                print(f"    (checkpoint: {e})")
            if clean_table_dirs:
                table_dir = f"{checkpoint_path}/{schema}/{table_name}"
                try:
                    dbutils.fs.rm(table_dir, recurse=True)
                    print(f"    \u2713 Table directory removed: {table_dir}")
                except Exception as e:
                    print(f"    (table dir: {e})")

    print(f"\n{'=' * 50}")
    print("\u2713 All streaming checkpoints cleaned")


def clean_silver_checkpoints(checkpoint_path):
    """Deletes all silver streaming checkpoints to force full reprocessing.

    Lists all items under {checkpoint_path}/silver and recursively deletes them.

    Args:
        checkpoint_path: Base path for checkpoints (e.g., external location URL)
    """
    dbutils = get_dbutils()
    silver_cp = f"{checkpoint_path}/silver"
    print(f"Silver checkpoint base: {silver_cp}\n")

    try:
        items = dbutils.fs.ls(silver_cp)
        for item in items:
            print(f"Deleting {item.name}...", end="")
            dbutils.fs.rm(item.path, recurse=True)
            print(" \u2713")
        print(f"\n\u2705 Deleted {len(items)} silver checkpoint(s)")
    except Exception as e:
        if "FileNotFoundException" in str(e) or "does not exist" in str(e):
            print("\u2139\ufe0f  No silver checkpoints found \u2014 nothing to delete")
        else:
            raise e


def clean_gold_checkpoints(checkpoint_path):
    """Deletes all gold streaming checkpoints to force full reprocessing.

    Lists all items under {checkpoint_path}/gold and recursively deletes them.
    Gold tables: dim_date, dim_time, fact_profiles_operations, fact_profiles_rectification.

    Args:
        checkpoint_path: Base path for checkpoints (e.g., external location URL)
    """
    dbutils = get_dbutils()
    gold_cp = f"{checkpoint_path}/gold"
    print(f"Gold checkpoint base: {gold_cp}\n")

    try:
        items = dbutils.fs.ls(gold_cp)
        for item in items:
            print(f"Deleting {item.name}...", end="")
            dbutils.fs.rm(item.path, recurse=True)
            print(" \u2713")
        print(f"\n\u2705 Deleted {len(items)} gold checkpoint(s)")
    except Exception as e:
        if "FileNotFoundException" in str(e) or "does not exist" in str(e):
            print("\u2139\ufe0f  No gold checkpoints found \u2014 nothing to delete")
        else:
            raise e


def delete_volume_files(path, pattern=None, dry_run=True):
    """Deletes files in a volume directory without deleting the directory itself.

    Args:
        path:    Volume path (e.g., '/Volumes/fe_med_prd/volume_schema/rsms_profiles/test/')
        pattern: Optional regex pattern to filter files (e.g., ``r'\\.csv$'``).
                 If None, all files are targeted.
        dry_run: If True (default), only prints what would be deleted.
                 If False, actually deletes the files.

    Returns:
        Dict with summary counts: {deleted: int, skipped: int, errors: int}
    """
    dbutils = get_dbutils()
    import re

    mode = "DRY RUN (simulate)" if dry_run else "DELETE (destructive)"
    print(f"Mode: {mode}")
    print(f"Path: {path}")
    print(f"Pattern: {pattern or '(all files)'}")
    print(f"{'=' * 60}")

    stats = {"deleted": 0, "skipped": 0, "errors": 0}

    try:
        items = dbutils.fs.ls(path)
    except Exception as e:
        print(f"\u2717 Cannot list directory: {e}")
        return stats

    for item in items:
        # Skip subdirectories — only delete files
        if item.isDir():
            stats["skipped"] += 1
            continue

        filename = item.name
        # Apply pattern filter if provided
        if pattern and not re.search(pattern, filename):
            stats["skipped"] += 1
            continue

        if dry_run:
            print(f"  [WOULD DELETE] {filename} ({item.size:,} bytes)")
        else:
            try:
                dbutils.fs.rm(item.path)
                print(f"  \u2713 Deleted: {filename} ({item.size:,} bytes)")
            except Exception as e:
                print(f"  \u2717 Error deleting {filename}: {e}")
                stats["errors"] += 1
                continue

        stats["deleted"] += 1

    # Summary
    action = "Would delete" if dry_run else "Deleted"
    print(f"\n{'=' * 60}")
    print(f"Summary: {action} {stats['deleted']} file(s) | "
          f"Skipped {stats['skipped']} | "
          f"Errors {stats['errors']}")
    if dry_run and stats["deleted"] > 0:
        print(f"\n\u26a0\ufe0f  Re-run with dry_run=False to actually delete.")
    print(f"{'=' * 60}")

    return stats


def _read_delta_checkpoint_state(cp):
    """Reads Delta-to-Delta stream checkpoint state (commits, offsets, metadata)."""
    dbutils = get_dbutils()
    result = {"type": "delta-to-delta"}

    # Count completed batches
    try:
        commits = dbutils.fs.ls(f"{cp}/commits")
        result["batches_completed"] = len(commits)
        result["batch_ids"] = sorted([int(c.name.rstrip("/")) for c in commits if c.name.rstrip("/").isdigit()])
    except Exception:
        result["batches_completed"] = 0
        result["batch_ids"] = []

    # Read latest offset (contains Delta table version consumed)
    try:
        offsets = dbutils.fs.ls(f"{cp}/offsets")
        offset_ids = sorted([int(o.name.rstrip("/")) for o in offsets if o.name.rstrip("/").isdigit()])
        if offset_ids:
            latest_id = offset_ids[-1]
            content = dbutils.fs.head(f"{cp}/offsets/{latest_id}", 4096)
            # Offset file has metadata on line 1, then JSON offset on line 2
            lines = content.strip().split("\n")
            if len(lines) >= 2:
                try:
                    offset_data = _json.loads(lines[1])
                    result["latest_offset"] = offset_data
                except Exception:
                    result["latest_offset_raw"] = lines[1][:200]
            result["latest_batch_id"] = latest_id
    except Exception:
        result["latest_offset"] = None

    # Read stream metadata (source info, stream id)
    try:
        meta_content = dbutils.fs.head(f"{cp}/metadata", 4096)
        meta = _json.loads(meta_content)
        result["stream_id"] = meta.get("id", "unknown")
    except Exception:
        result["stream_id"] = "unknown"

    return result


def list_processed_files(checkpoint_path, db_schema, table_name):
    """Lists processing state for a streaming table.

    Auto-detects stream type:
    - Auto Loader (cloudFiles): uses cloud_files_state() SQL function
    - Delta-to-Delta (readStream.table): reads checkpoint commits/offsets

    Args:
        checkpoint_path: Base path for checkpoints (e.g., external location URL)
        db_schema: Database schema name (e.g., 'bronze', 'silver')
        table_name: Table name (e.g., 'raw_profiles', 'silver_stands')

    Returns:
        For Auto Loader: DataFrame with path, size, create_time, discovery_time, commit_time
        For Delta-to-Delta: dict with batches_completed, latest_offset, stream_id
        None if no checkpoint data exists.
    """
    spark = get_spark()
    dbutils = get_dbutils()
    # Strip trailing slash to avoid double slashes in paths
    cp_base = checkpoint_path.rstrip("/")
    cp = f"{cp_base}/{db_schema}/{table_name}/checkpoint"
    print(f"\u2500 {db_schema}.{table_name}")
    print(f"  Checkpoint: {cp}")

    # Check if checkpoint directory exists
    try:
        dbutils.fs.ls(cp)
    except Exception:
        print(f"  \u2139\ufe0f  No checkpoint found (stream never ran?)")
        return None

    # Try Auto Loader state first (works for cloudFiles sources)
    try:
        df = spark.sql(f"SELECT * FROM cloud_files_state('{cp}')")
        count = df.count()
        print(f"  \u2705 Auto Loader: {count} file(s) processed")
        return df
    except Exception as e:
        err = str(e)
        # Expected errors for non-cloudFiles streams — fall through to Delta fallback
        is_not_autoloader = any(k in err for k in [
            "DATA_SOURCE_NOT_FOUND", "cloud_files_state",
            "CF_STATE_INVALID_CHECKPOINT_PATH", "no cloud_files sources"
        ])
        if not is_not_autoloader:
            print(f"  \u274c Error: {e}")
            return None

    # Fallback: Delta-to-Delta stream — read checkpoint metadata
    try:
        state = _read_delta_checkpoint_state(cp)
        batches = state.get("batches_completed", 0)
        stream_id = state.get("stream_id", "unknown")[:12]

        if batches > 0:
            print(f"  \u2705 Delta stream: {batches} batch(es) completed (stream: {stream_id}...)")
            # Show latest offset details
            offset = state.get("latest_offset")
            if offset:
                for source_key, version_info in offset.items():
                    if isinstance(version_info, dict):
                        src_version = version_info.get("sourceVersion", "?")
                        idx = version_info.get("index") or version_info.get("reservoirVersion", "?")
                        print(f"  \u2514 Source version: {src_version}, offset index: {idx}")
                    else:
                        print(f"  \u2514 Offset: {version_info}")
        else:
            print(f"  \u2139\ufe0f  Delta stream: checkpoint exists but no batches completed")

        return state
    except Exception as e:
        print(f"  \u274c Error reading checkpoint: {e}")
        return None


def list_all_processed_files(checkpoint_path, streaming_tables):
    """Lists processing state for all streaming tables.

    Args:
        checkpoint_path: Base path for checkpoints
        streaming_tables: Dict mapping schema names to lists of table names
                         e.g., {"bronze": ["raw_profiles"], "silver": ["silver_stands"]}

    Returns:
        Dict of {schema.table_name: DataFrame or dict} for tables with state.
    """
    results = {}
    auto_loader_count = 0
    delta_batch_count = 0

    for schema, tables in streaming_tables.items():
        print(f"\n{'=' * 60}")
        print(f"Schema: {schema}")
        print(f"{'=' * 60}")
        for table_name in tables:
            result = list_processed_files(checkpoint_path, schema, table_name)
            if result is not None:
                key = f"{schema}.{table_name}"
                results[key] = result
                if isinstance(result, dict):
                    delta_batch_count += result.get("batches_completed", 0)
                else:
                    auto_loader_count += result.count()
            print()

    print(f"{'=' * 60}")
    print(f"Summary: {len(results)} stream(s) with data")
    if auto_loader_count:
        print(f"  Auto Loader: {auto_loader_count} file(s) tracked")
    if delta_batch_count:
        print(f"  Delta streams: {delta_batch_count} batch(es) completed")
    return results


def stop_stream(query, name=None):
    """Gracefully stops a streaming query.

    Checks if the stream is active before stopping. Prints status before and after.

    Args:
        query: StreamingQuery object to stop
        name: Display name for logging (default: uses query.name)
    """
    display_name = name or query.name or "unnamed"
    try:
        if query.isActive:
            print(f"Stopping stream '{display_name}'...")
            query.stop()
            print(f"  Stream '{display_name}' stopped.")
        else:
            print(f"  Stream '{display_name}' was already stopped.")
    except Exception as e:
        print(f"  Error stopping stream '{display_name}': {e}")
