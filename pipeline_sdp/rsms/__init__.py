"""RSMS Infrastructure Module (for SDP pipelines)."""

from rsms._spark import get_spark, get_dbutils
from rsms.catalog import (
    create_storage_credential_if_not_exists,
    create_catalog_if_not_exists,
    create_external_location_if_not_exists,
    create_external_volume_if_not_exists,
    create_schema_if_not_exists,
    get_external_location_url,
    create_Bronze_Schema,
    create_Silver_Schema,
    create_Gold_Schema,
    ensure_infrastructure,
)
