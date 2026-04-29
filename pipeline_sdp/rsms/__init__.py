"""RSMS Infrastructure Module (minimal for SDP/DLT pipelines)."""

from rsms._spark import get_spark, get_dbutils
from rsms.infrastructure import (
    create_storage_credential_if_not_exists,
    create_catalog_if_not_exists,
    create_external_location_if_not_exists,
    create_external_volume_if_not_exists,
    create_schema_if_not_exists,
    ensure_infrastructure,
)
