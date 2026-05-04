"""Catalog and schema management: creation, external locations, volumes."""

from rsms._spark import get_spark
from rsms.schemas import (
    get_stand_schema, get_mount_schema, get_manufacturer_schema,
    get_machine_schema, get_Sapitem_schema,
)


# =============================================================================
# Infrastructure: storage credential, catalog, external locations, volumes
# =============================================================================

def create_storage_credential_if_not_exists(
    credential_name="landing",
    subscription_id=None,
    resource_group=None,
    access_connector_name=None,
    comment=None,
):
    """Creates a storage credential (Azure Managed Identity) if it doesn't exist.

    Requires CREATE STORAGE CREDENTIAL privilege on the metastore.
    This function is NOT called by ensure_infrastructure() — it must be run
    by a metastore admin as a one-time setup step.

    Constructs the Access Connector ID from decomposed Azure parameters:
        /subscriptions/{subscription_id}/resourceGroups/{resource_group}/
        providers/Microsoft.Databricks/accessConnectors/{access_connector_name}

    Args:
        credential_name: Name of the storage credential (default: 'landing')
        subscription_id: Azure Subscription ID (UUID)
        resource_group: Azure Resource Group name (e.g., 'rg-med-clum-edit-dlfe-prd-001')
        access_connector_name: Azure Databricks Access Connector name
                               (e.g., 'ac-med-clum-edit-dlfe-prd-001')
        comment: Optional description

    Returns:
        True if created or already exists, False on permission error

    Example:
        create_storage_credential_if_not_exists(
            credential_name="landing",
            subscription_id="xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx",
            resource_group="rg-med-clum-edit-dlfe-prd-001",
            access_connector_name="ac-med-clum-edit-dlfe-prd-001",
            comment="Managed Identity pour acces ADLS (bronze, silver, gold, checkpoints, landing)"
        )
    """
    spark = get_spark()
    try:
        # Check if it already exists
        existing = spark.sql("SHOW STORAGE CREDENTIALS").filter(
            f"name = '{credential_name}'"
        ).count()
        if existing > 0:
            print(f"  \u2713 Storage Credential '{credential_name}' existe deja")
            return True

        if not all([subscription_id, resource_group, access_connector_name]):
            raise ValueError(
                "subscription_id, resource_group et access_connector_name sont requis "
                "pour creer un storage credential.\n"
                "  subscription_id:       UUID de la souscription Azure\n"
                "  resource_group:        Nom du Resource Group\n"
                "  access_connector_name: Nom de l'Access Connector Databricks"
            )

        # Construct the full Azure Resource ID
        access_connector_id = (
            f"/subscriptions/{subscription_id}"
            f"/resourceGroups/{resource_group}"
            f"/providers/Microsoft.Databricks/accessConnectors/{access_connector_name}"
        )

        comment_clause = f"COMMENT '{comment}'" if comment else ""
        spark.sql(f"""
            CREATE STORAGE CREDENTIAL IF NOT EXISTS `{credential_name}`
            WITH (AZURE_MANAGED_IDENTITY (
                ACCESS_CONNECTOR_ID = '{access_connector_id}'
            ))
            {comment_clause}
        """)
        print(f"  \u2713 Storage Credential '{credential_name}' cree")
        print(f"     Access Connector: {access_connector_id}")
        return True
    except Exception as e:
        if "PERMISSION_DENIED" in str(e) or "does not have" in str(e):
            print(f"  \u26a0\ufe0f Storage Credential '{credential_name}' — permission insuffisante.")
            print(f"     Demander a un admin: GRANT CREATE STORAGE CREDENTIAL ON METASTORE TO `<user>`")
            return False
        elif "already exists" in str(e).lower():
            print(f"  \u2713 Storage Credential '{credential_name}' existe deja")
            return True
        raise


def create_catalog_if_not_exists(catalog):
    """Creates the Unity Catalog if it doesn't exist.

    First checks existence via SHOW CATALOGS to avoid requiring
    CREATE CATALOG privilege when the catalog already exists.

    Args:
        catalog: Name of the catalog to create (e.g., 'fe_med_prd')

    Returns:
        True if created or already exists, False on permission error
    """
    spark = get_spark()
    try:
        # Check if it already exists (ne requiert pas CREATE CATALOG)
        existing = [row.catalog for row in spark.sql("SHOW CATALOGS").collect()]
        if catalog in existing:
            print(f"  \u2713 Catalog '{catalog}' existe deja")
            return True

        # N'existe pas -> tenter la creation
        spark.sql(f"CREATE CATALOG IF NOT EXISTS `{catalog}`")
        print(f"  \u2713 Catalog '{catalog}' cree")
        return True
    except Exception as e:
        if "PERMISSION_DENIED" in str(e) or "does not have" in str(e):
            print(f"  \u26a0\ufe0f Catalog '{catalog}' — permission insuffisante pour creer.")
            print(f"     Demander a un admin: GRANT CREATE CATALOG ON METASTORE TO `<user>`")
            return False
        elif "already exists" in str(e).lower():
            print(f"  \u2713 Catalog '{catalog}' existe deja")
            return True
        raise


def create_external_location_if_not_exists(
    location_name, url, storage_credential="landing", comment=None
):
    """Creates an external location if it doesn't exist.

    Uses the existing storage credential 'landing' (Azure Managed Identity).
    Requires CREATE EXTERNAL LOCATION privilege on the metastore.

    Args:
        location_name: Name of the external location (e.g., 'bronze', 'checkpoints')
        url: ADLS URL (e.g., 'abfss://bronze@account.dfs.core.windows.net/')
        storage_credential: Name of the storage credential (default: 'landing')
        comment: Optional description

    Returns:
        True if created or already exists, False on permission error
    """
    spark = get_spark()
    try:
        # Check if it already exists
        existing = spark.sql("SHOW EXTERNAL LOCATIONS").filter(f"name = '{location_name}'").count()
        if existing > 0:
            print(f"  \u2713 External Location '{location_name}' existe deja")
            return True

        comment_clause = f"COMMENT '{comment}'" if comment else ""
        spark.sql(f"""
            CREATE EXTERNAL LOCATION IF NOT EXISTS `{location_name}`
            URL '{url}'
            WITH (STORAGE CREDENTIAL `{storage_credential}`)
            {comment_clause}
        """)
        print(f"  \u2713 External Location '{location_name}' creee -> {url}")
        return True
    except Exception as e:
        if "PERMISSION_DENIED" in str(e) or "does not have" in str(e):
            print(f"  \u26a0\ufe0f External Location '{location_name}' — permission insuffisante.")
            print(f"     Demander a un admin: GRANT CREATE EXTERNAL LOCATION ON METASTORE TO `<user>`")
            return False
        elif "already exists" in str(e).lower():
            print(f"  \u2713 External Location '{location_name}' existe deja")
            return True
        raise


def create_external_volume_if_not_exists(catalog, schema, volume_name, location_url):
    """Creates an external volume if it doesn't exist.

    The location_url must be covered by an existing external location.
    Requires CREATE EXTERNAL VOLUME privilege on the schema.

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')
        schema: Schema name (e.g., 'volume_schema')
        volume_name: Volume name (e.g., 'rsms_ref', 'rsms_profiles')
        location_url: ADLS URL for the volume data
                      (e.g., 'abfss://container@account.dfs.core.windows.net/path/')

    Returns:
        True if created or already exists, False on permission error
    """
    spark = get_spark()
    full_name = f"`{catalog}`.`{schema}`.`{volume_name}`"
    try:
        # Check if it already exists
        existing = spark.sql(f"SHOW VOLUMES IN `{catalog}`.`{schema}`").filter(
            f"volume_name = '{volume_name}'"
        ).count()
        if existing > 0:
            print(f"  \u2713 Volume {full_name} existe deja")
            return True

        spark.sql(f"""
            CREATE EXTERNAL VOLUME IF NOT EXISTS {full_name}
            LOCATION '{location_url}'
        """)
        print(f"  \u2713 Volume {full_name} cree -> {location_url}")
        return True
    except Exception as e:
        if "PERMISSION_DENIED" in str(e) or "does not have" in str(e):
            print(f"  \u26a0\ufe0f Volume {full_name} — permission insuffisante.")
            print(f"     Demander a un admin: GRANT CREATE EXTERNAL VOLUME ON SCHEMA `{catalog}`.`{schema}` TO `<user>`")
            return False
        elif "already exists" in str(e).lower():
            print(f"  \u2713 Volume {full_name} existe deja")
            return True
        raise


def create_schema_if_not_exists(catalog, schema):
    """Creates a schema without MANAGED LOCATION (for non-medallion schemas like volume_schema).

    Checks existence via SHOW SCHEMAS first to avoid requiring
    CREATE SCHEMA privilege when the schema already exists.

    Args:
        catalog: Unity Catalog name
        schema: Schema name to create

    Returns:
        True if created or already exists, False on error
    """
    spark = get_spark()
    try:
        # Verifier existence sans necessiter CREATE SCHEMA
        existing = [row.databaseName for row in
                    spark.sql(f"SHOW SCHEMAS IN `{catalog}`").collect()]
        if schema in existing:
            print(f"  ✓ Schema '{catalog}.{schema}' existe deja")
            return True

        # N'existe pas -> tenter la creation
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
        print(f"  ✓ Schema '{catalog}.{schema}' cree")
        return True
    except Exception as e:
        if "PERMISSION_DENIED" in str(e) or "does not have" in str(e):
            print(f"  ⚠️ Schema '{catalog}.{schema}' — permission insuffisante.")
            print(f"     Demander a un admin: GRANT CREATE SCHEMA ON CATALOG `{catalog}` TO `<user>`")
            return False
        elif "already exists" in str(e).lower():
            print(f"  ✓ Schema '{catalog}.{schema}' existe deja")
            return True
        print(f"  ✗ Schema '{catalog}.{schema}' — erreur: {e}")
        return False



def ensure_infrastructure(
    catalog,
    storage_account,
    volume_catalog=None,
    volume_schema="volume_schema",
    volume_ref="rsms_ref",
    volume_profiles="rsms_profiles",
    ext_loc_checkpoints="checkpoints",
    ext_loc_bronze="bronze",
    ext_loc_silver="silver",
    ext_loc_gold="gold",
    ext_loc_landing_profiles="landing_rsms_profiles",
    ext_loc_landing_refs="landing_rsms_refs",
    storage_credential="landing",
):
    """Orchestre la creation de toute l'infrastructure si elle n'existe pas.

    Ordre: catalog -> external locations -> schemas -> volumes.
    Chaque etape est idempotente et gere les erreurs de permission gracieusement.

    NOTE: Ne cree PAS le storage credential (prerequis admin).
          Utiliser create_storage_credential_if_not_exists() separement.

    Args:
        catalog: Unity Catalog cible (e.g., 'fe_med_prd')
        storage_account: Compte ADLS (e.g., 'dlsmedclumeditdlfeprd001')
        volume_catalog: Catalog pour les volumes (default: meme que catalog)
        volume_schema: Schema contenant les volumes (default: 'volume_schema')
        volume_ref: Nom du volume referentiels (default: 'rsms_ref')
        volume_profiles: Nom du volume profils (default: 'rsms_profiles')
        ext_loc_*: Noms des external locations
        storage_credential: Storage credential a utiliser (default: 'landing')

    Returns:
        dict with status of each step (True/False)
    """
    if volume_catalog is None:
        volume_catalog = catalog

    results = {}

    def adls_url(container):
        return f"abfss://{container}@{storage_account}.dfs.core.windows.net/"

    print("=" * 60)
    print("ENSURE INFRASTRUCTURE")
    print("=" * 60)

    # 1. Catalog
    print("\n--- 1. Catalog ---")
    results["catalog"] = create_catalog_if_not_exists(catalog)
    if volume_catalog != catalog:
        results["volume_catalog"] = create_catalog_if_not_exists(volume_catalog)

    # 2. External Locations
    print("\n--- 2. External Locations ---")
    ext_locs = {
        ext_loc_checkpoints: ("checkpoints", "Checkpoints streaming Auto Loader"),
        ext_loc_bronze:      ("bronze",      "Schema bronze (MANAGED LOCATION)"),
        ext_loc_silver:      ("silver",      "Schema silver (MANAGED LOCATION)"),
        ext_loc_gold:        ("gold",        "Schema gold (MANAGED LOCATION)"),
        ext_loc_landing_profiles: ("landing_rsms_profiles", "Profils de rectification CSV"),
        ext_loc_landing_refs:     ("landing_rsms_refs",     "Referentiels CSV"),
    }
    for loc_name, (container, comment) in ext_locs.items():
        url = adls_url(container)
        results[f"ext_loc_{loc_name}"] = create_external_location_if_not_exists(
            loc_name, url, storage_credential, comment
        )

    # 3. Volume schema
    print("\n--- 3. Volume Schema ---")
    results["volume_schema"] = create_schema_if_not_exists(volume_catalog, volume_schema)

    # 4. External Volumes
    print("\n--- 4. External Volumes ---")
    # Volume refs -> pointe vers le container/dossier des referentiels
    ref_url = f"abfss://landing_rsms_refs@{storage_account}.dfs.core.windows.net/"
    results["volume_ref"] = create_external_volume_if_not_exists(
        volume_catalog, volume_schema, volume_ref, ref_url
    )
    # Volume profiles -> pointe vers le container/dossier des profils
    profiles_url = f"abfss://landing_rsms_profiles@{storage_account}.dfs.core.windows.net/"
    results["volume_profiles"] = create_external_volume_if_not_exists(
        volume_catalog, volume_schema, volume_profiles, profiles_url
    )

    # Summary
    print("\n" + "=" * 60)
    total = len(results)
    ok = sum(1 for v in results.values() if v)
    failed = total - ok
    if failed == 0:
        print(f"\u2713 Infrastructure complete ({ok}/{total} ressources OK)")
    else:
        print(f"\u26a0\ufe0f Infrastructure incomplete: {failed}/{total} ressource(s) en echec")
        print("   Voir les messages ci-dessus pour les permissions manquantes.")
    print("=" * 60)

    return results


# =============================================================================
# External location URL resolution
# =============================================================================

def get_external_location_url(location_name):
    """Retrieves the URL of an external location from Unity Catalog.

    Args:
        location_name: Name of the external location (e.g., 'checkpoints', 'bronze')

    Returns:
        URL string of the external location

    Raises:
        RuntimeError: If the external location cannot be found or accessed
    """
    spark = get_spark()
    try:
        url = spark.sql(f"DESCRIBE EXTERNAL LOCATION `{location_name}`").select("url").collect()[0][0]
        print(f"  \u2713 {location_name}: {url}")
        return url
    except Exception as e:
        raise RuntimeError(f"Failed to retrieve external location '{location_name}': {e}")


def load_external_locations(
    ext_loc_checkpoints="checkpoints",
    ext_loc_bronze="bronze",
    ext_loc_silver="silver",
    ext_loc_gold="gold",
    ext_loc_landing_profiles="landing_rsms_profiles",
    ext_loc_landing_refs="landing_rsms_refs",
):
    """Loads all external location URLs from Unity Catalog.

    The location names are configurable via DAB variables (BUNDLE_VAR_ext_loc_*),
    passed as widget parameters from project_setup.

    Args:
        ext_loc_checkpoints: Name of the checkpoints external location
        ext_loc_bronze: Name of the bronze external location
        ext_loc_silver: Name of the silver external location
        ext_loc_gold: Name of the gold external location
        ext_loc_landing_profiles: Name of the landing profiles external location
        ext_loc_landing_refs: Name of the landing refs external location

    Returns:
        dict with keys: checkpoint, bronze, silver, gold, landing_profiles, landing_refs
        Each value is the ADLS URL (abfss://...) of the external location.

    Raises:
        RuntimeError: If any external location cannot be found or accessed
    """
    print("Loading external locations...")
    locations = {
        "checkpoint":       get_external_location_url(ext_loc_checkpoints),
        "bronze":           get_external_location_url(ext_loc_bronze),
        "silver":           get_external_location_url(ext_loc_silver),
        "gold":             get_external_location_url(ext_loc_gold),
        "landing_profiles": get_external_location_url(ext_loc_landing_profiles),
        "landing_refs":     get_external_location_url(ext_loc_landing_refs),
    }
    print("All external locations loaded successfully.")
    return locations


# =============================================================================
# Catalog validation
# =============================================================================

def get_catalog(catalog):
    """Validates that the catalog exists in Unity Catalog.

    The catalog name is provided directly via the DAB variable ${var.catalog},
    passed as a widget parameter. No more environment-to-catalog mapping needed.

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd', 'fe_med_stg')

    Returns:
        Catalog name as string (same as input, after validation)

    Raises:
        ValueError: If the catalog does not exist or is empty
    """
    spark = get_spark()

    if not catalog or not catalog.strip():
        raise ValueError("Catalog name cannot be empty. Check the 'catalog' widget parameter.")

    catalog = catalog.strip()

    # Verify the catalog exists in Unity Catalog
    available_catalogs = [row.catalog for row in spark.sql("SHOW CATALOGS").collect()]
    if catalog not in available_catalogs:
        raise ValueError(f"Catalog '{catalog}' does not exist. "
                         f"Available catalogs: {available_catalogs}")

    print(f"  \u2713 Catalog validated: {catalog}")
    return catalog


# =============================================================================
# Schema creation (medallion layers)
# =============================================================================

def create_Bronze_Schema(catalog, ext_loc_name="bronze"):
    """Creates the bronze schema with MANAGED LOCATION from the external location.

    Checks existence via SHOW SCHEMAS first to avoid requiring
    CREATE SCHEMA privilege when the schema already exists.

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')
        ext_loc_name: Name of the external location (default: 'bronze').
                      The URL is resolved via DESCRIBE EXTERNAL LOCATION.
    """
    spark = get_spark()
    try:
        # Verifier existence sans necessiter CREATE SCHEMA
        existing = [row.databaseName for row in
                    spark.sql(f"SHOW SCHEMAS IN `{catalog}`").collect()]
        if "bronze" in existing:
            print(f"  \u2713 Schema '{catalog}.bronze' existe deja")
            return

        path = get_external_location_url(ext_loc_name)
        print(f'Creating Bronze Schema in {catalog}')
        spark.sql(f"""CREATE SCHEMA IF NOT EXISTS `{catalog}`.`bronze` MANAGED LOCATION '{path}/bronze'""")
        print(f"  \u2713 Schema '{catalog}.bronze' cree")
    except Exception as e:
        if "PERMISSION_DENIED" in str(e) or "does not have" in str(e):
            print(f"  \u26a0\ufe0f Schema '{catalog}.bronze' \u2014 permission insuffisante.")
            print(f"     Demander a un admin: GRANT CREATE SCHEMA ON CATALOG `{catalog}` TO `<user>`")
        elif "already exists" in str(e).lower():
            print(f"  \u2713 Schema '{catalog}.bronze' existe deja")
        else:
            print(f"An error occurred while creating Bronze Schema: {e}")


def create_Silver_Schema(catalog, ext_loc_name="silver"):
    """Creates the silver schema with MANAGED LOCATION from the external location.

    Checks existence via SHOW SCHEMAS first to avoid requiring
    CREATE SCHEMA privilege when the schema already exists.

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')
        ext_loc_name: Name of the external location (default: 'silver').
                      The URL is resolved via DESCRIBE EXTERNAL LOCATION.
    """
    spark = get_spark()
    try:
        # Verifier existence sans necessiter CREATE SCHEMA
        existing = [row.databaseName for row in
                    spark.sql(f"SHOW SCHEMAS IN `{catalog}`").collect()]
        if "silver" in existing:
            print(f"  \u2713 Schema '{catalog}.silver' existe deja")
            return

        path = get_external_location_url(ext_loc_name)
        print(f'Creating Silver Schema in {catalog}')
        spark.sql(f"""CREATE SCHEMA IF NOT EXISTS `{catalog}`.`silver` MANAGED LOCATION '{path}/silver'""")
        print(f"  \u2713 Schema '{catalog}.silver' cree")
    except Exception as e:
        if "PERMISSION_DENIED" in str(e) or "does not have" in str(e):
            print(f"  \u26a0\ufe0f Schema '{catalog}.silver' \u2014 permission insuffisante.")
            print(f"     Demander a un admin: GRANT CREATE SCHEMA ON CATALOG `{catalog}` TO `<user>`")
        elif "already exists" in str(e).lower():
            print(f"  \u2713 Schema '{catalog}.silver' existe deja")
        else:
            print(f"An error occurred while creating Silver Schema: {e}")


def create_Gold_Schema(catalog, ext_loc_name="gold"):
    """Creates the gold schema with MANAGED LOCATION from the external location.

    Checks existence via SHOW SCHEMAS first to avoid requiring
    CREATE SCHEMA privilege when the schema already exists.

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')
        ext_loc_name: Name of the external location (default: 'gold').
                      The URL is resolved via DESCRIBE EXTERNAL LOCATION.
    """
    spark = get_spark()
    try:
        # Verifier existence sans necessiter CREATE SCHEMA
        existing = [row.databaseName for row in
                    spark.sql(f"SHOW SCHEMAS IN `{catalog}`").collect()]
        if "gold" in existing:
            print(f"  \u2713 Schema '{catalog}.gold' existe deja")
            return

        path = get_external_location_url(ext_loc_name)
        print(f'Creating Gold Schema in {catalog}')
        spark.sql(f"""CREATE SCHEMA IF NOT EXISTS `{catalog}`.`gold` MANAGED LOCATION '{path}/gold'""")
        print(f"  \u2713 Schema '{catalog}.gold' cree")
    except Exception as e:
        if "PERMISSION_DENIED" in str(e) or "does not have" in str(e):
            print(f"  \u26a0\ufe0f Schema '{catalog}.gold' \u2014 permission insuffisante.")
            print(f"     Demander a un admin: GRANT CREATE SCHEMA ON CATALOG `{catalog}` TO `<user>`")
        elif "already exists" in str(e).lower():
            print(f"  \u2713 Schema '{catalog}.gold' existe deja")
        else:
            print(f"An error occurred while creating Gold Schema: {e}")


# =============================================================================
# Table creation
# =============================================================================

def create_Table(table_name, catalog, db_schema, table_python_schema):
    """Generic function to create an empty bronze Delta table.

    Checks schema existence and table existence before attempting creation
    to avoid requiring CREATE TABLE privilege when resources already exist.

    Args:
        table_name: Name of the target table (e.g., 'raw_stands')
        catalog: Unity Catalog name (e.g., 'fe_med_prd')
        db_schema: Database schema name in the catalog (e.g., 'bronze')
        table_python_schema: PySpark StructType defining the target table columns and types
    """
    spark = get_spark()
    full_table_name = f"`{catalog}`.`{db_schema}`.`{table_name}`"
    try:
        # Check if the schema exists in the catalog
        schemas = [row.databaseName for row in spark.sql(f"SHOW SCHEMAS IN `{catalog}`").collect()]
        if db_schema not in schemas:
            raise ValueError(f"Schema '{db_schema}' does not exist in catalog '{catalog}'. "
                             f"Available schemas: {schemas}. "
                             f"Please create the schema first before creating tables.")

        # Check if the table already exists
        existing_tables = [row.tableName for row in
                           spark.sql(f"SHOW TABLES IN `{catalog}`.`{db_schema}`").collect()]
        if table_name in existing_tables:
            print(f"  \u2713 Table {full_table_name} existe deja")
            return

        # N'existe pas -> tenter la creation
        print(f'  Creating {table_name} table in {catalog}.{db_schema}')
        schema_ddl = ",\n            ".join([f"`{f.name}` {f.dataType.simpleString()}" for f in table_python_schema.fields])
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {full_table_name}
            (
            {schema_ddl}
            );
        """)
        print(f"  \u2713 Table {full_table_name} cree")
    except ValueError as e:
        print(f"  \u2717 Validation error: {e}")
    except Exception as e:
        if "PERMISSION_DENIED" in str(e) or "does not have" in str(e):
            print(f"  \u26a0\ufe0f Table {full_table_name} \u2014 permission insuffisante.")
            print(f"     Demander a un admin: GRANT CREATE TABLE ON SCHEMA `{catalog}`.`{db_schema}` TO `<user>`")
        elif "already exists" in str(e).lower():
            print(f"  \u2713 Table {full_table_name} existe deja")
        else:
            print(f"  \u2717 An error occurred while creating {table_name} table: {e}")


def create_all_tables(catalog, db_schema, prefix):
    """Create all tables in the specified schema with the given prefix.

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')
        db_schema: Database schema name in the catalog (e.g., 'bronze', 'silver', 'gold')
        prefix: Table name prefix (e.g., 'raw', 'silver', 'gold')
                 Tables will be named as {prefix}_stands, {prefix}_mounts, etc.
    """
    tables = [
        ("stands",      get_stand_schema()),
        ("mounts",      get_mount_schema()),
        ("manufacters", get_manufacturer_schema()),
        ("machines",    get_machine_schema()),
        ("SAPitems",    get_Sapitem_schema()),
    ]
    try:
        for base_name, table_python_schema in tables:
            table_name = f"{prefix}_{base_name}"
            create_Table(table_name, catalog, db_schema, table_python_schema)
    except Exception as e:
        print(f"An error occurred while creating tables: {e}")
