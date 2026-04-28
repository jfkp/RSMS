"""Catalog and schema management: creation, external locations."""

from rsms._spark import get_spark
from rsms.schemas import (
    get_stand_schema, get_mount_schema, get_manufacturer_schema,
    get_machine_schema, get_Sapitem_schema,
)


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
        print(f"  ✓ {location_name}: {url}")
        return url
    except Exception as e:
        raise RuntimeError(f"Failed to retrieve external location '{location_name}': {e}")

try:
    print("Loading external locations...")
    checkpoint             = get_external_location_url("checkpoints")
    landing_rsms_profiles  = get_external_location_url("landing_rsms_profiles")
    landing_rsms_refs      = get_external_location_url("landing_rsms_refs")
    bronze                 = get_external_location_url("bronze")
    silver                 = get_external_location_url("silver")
    gold                   = get_external_location_url("gold")
    print("All external locations loaded successfully.")
except RuntimeError as e:
    print(f"ERROR: {e}")
    print("Please verify the external location exists and you have access to it.")


def get_catalog(environment):
    """Maps an environment identifier to the corresponding Unity Catalog name.

    Args:
        environment: Environment identifier ('dev', 'uat', 'prod')

    Returns:
        Catalog name as string

    Raises:
        ValueError: If the environment is unknown or the catalog does not exist
    """
    spark = get_spark()
    env_catalog_map = {
        "dev":  "fe_med_prd",
        "uat":  "fe_med_uat",
        "prod": "fe_med_prd"
    }

    if environment not in env_catalog_map:
        raise ValueError(f"Unknown environment '{environment}'. Valid environments: {list(env_catalog_map.keys())}")

    catalog = env_catalog_map[environment]

    # Verify the catalog exists in Unity Catalog
    available_catalogs = [row.catalog for row in spark.sql("SHOW CATALOGS").collect()]
    if catalog not in available_catalogs:
        raise ValueError(f"Catalog '{catalog}' does not exist. "
                         f"Available catalogs: {available_catalogs}")

    return catalog


def create_Bronze_Schema(catalog, path):
    spark = get_spark()
    try:
        print(f'Using {catalog}')
        spark.sql(f""" USE CATALOG '{catalog}'""")
        print(f'Creating Bronze Schema in {catalog}')
        spark.sql(f"""CREATE SCHEMA IF NOT EXISTS `bronze` MANAGED LOCATION '{path}/bronze'""")
        print("************************************")
    except Exception as e:
        print(f"An error occurred while creating Bronze Schema: {e}")


def create_Silver_Schema(catalog, path):
    spark = get_spark()
    try:
        print(f'Using {catalog}')
        spark.sql(f""" USE CATALOG '{catalog}'""")
        print(f'Creating Silver Schema in {catalog}')
        spark.sql(f"""CREATE SCHEMA IF NOT EXISTS `silver` MANAGED LOCATION '{path}/silver'""")
        print("************************************")
    except Exception as e:
        print(f"An error occurred while creating Silver Schema: {e}")


def create_Gold_Schema(catalog, path):
    spark = get_spark()
    try:
        print(f'Using {catalog}')
        spark.sql(f""" USE CATALOG '{catalog}'""")
        print(f'Creating Gold Schema in {catalog}')
        spark.sql(f"""CREATE SCHEMA IF NOT EXISTS `gold` MANAGED LOCATION '{path}/gold'""")
        print("************************************")
    except Exception as e:
        print(f"An error occurred while creating Gold Schema: {e}")


def create_Table(table_name, catalog, db_schema, table_python_schema):
    """Generic function to create an empty bronze Delta table.

    Args:
        table_name: Name of the target table (e.g., 'raw_stands')
        catalog: Unity Catalog name (e.g., 'fe_med_prd')
        db_schema: Database schema name in the catalog (e.g., 'bronze')
        table_python_schema: PySpark StructType defining the target table columns and types
    """
    spark = get_spark()
    try:
        full_table_name = f"`{catalog}`.`{db_schema}`.`{table_name}`"

        # Check if the schema exists in the catalog
        schemas = [row.databaseName for row in spark.sql(f"SHOW SCHEMAS IN `{catalog}`").collect()]
        if db_schema not in schemas:
            raise ValueError(f"Schema '{db_schema}' does not exist in catalog '{catalog}'. "
                             f"Available schemas: {schemas}. "
                             f"Please create the schema first before creating tables.")

        print(f'Creating {table_name} table in {catalog}.{db_schema}')
        schema_ddl = ",\n            ".join([f"`{f.name}` {f.dataType.simpleString()}" for f in table_python_schema.fields])
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {full_table_name}
            (
            {schema_ddl}
            );
        """)
        print("************************************")
    except ValueError as e:
        print(f"Validation error: {e}")
    except Exception as e:
        print(f"An error occurred while creating {table_name} table: {e}")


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
        print(f"All {prefix} tables created successfully.")
    except Exception as e:
        print(f"An error occurred while creating {prefix} tables: {e}")
