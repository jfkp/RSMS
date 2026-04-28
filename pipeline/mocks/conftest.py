"""conftest.py — Pytest fixtures for RSMS (mock + real data).

Multi-environment support:
  1. CLI option:   pytest --catalog fe_med_dev ...
  2. Env variable: RSMS_CATALOG=fe_med_dev pytest ...
  3. Default:      fe_med_prd

Mapping (for convenience):
  --catalog dev      → fe_med_dev
  --catalog staging  → fe_med_stg
  --catalog prod     → fe_med_prd
  --catalog fe_med_* → used as-is
"""

import os
import sys
import importlib.util
import pytest
from pyspark.sql import SparkSession

# ------------------------------------------------------------------
#  Catalog resolution: CLI option > env var > default
# ------------------------------------------------------------------

_CATALOG_ALIASES = {
    "dev": "fe_med_prd",
    "staging": "fe_med_stg",
    "stg": "fe_med_stg",
    "prod": "fe_med_prd",
    "prd": "fe_med_prd",
}

_DEFAULT_CATALOG = "fe_med_prd"


def pytest_addoption(parser):
    """Register --catalog CLI option for pytest."""
    parser.addoption(
        "--catalog",
        action="store",
        default=None,
        help="Unity Catalog name or alias (dev/staging/prod). "
             "Overrides RSMS_CATALOG env var. Default: fe_med_prd",
    )


def _resolve_catalog(config):
    """Resolve catalog from CLI option, env var, or default."""
    raw = config.getoption("--catalog") or os.environ.get("RSMS_CATALOG", _DEFAULT_CATALOG)
    return _CATALOG_ALIASES.get(raw.lower(), raw)


# Module-level fallback (used before fixtures are resolved)
ENV = _CATALOG_ALIASES.get(
    os.environ.get("RSMS_CATALOG", _DEFAULT_CATALOG).lower(),
    os.environ.get("RSMS_CATALOG", _DEFAULT_CATALOG),
)

_MOCKS_DIR = os.path.dirname(os.path.abspath(__file__))

# ------------------------------------------------------------------
#  Robust import helper (works with any --import-mode)
# ------------------------------------------------------------------

def _import_from_file(module_name, filename):
    """Import a module by file path, bypassing package resolution."""
    filepath = os.path.join(_MOCKS_DIR, filename)
    spec = importlib.util.spec_from_file_location(module_name, filepath)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod

try:
    _mock_data = _import_from_file("mock_data", "mock_data.py")
    _mock_audit = _import_from_file("mock_audit", "mock_audit.py")
    _MOCKS_AVAILABLE = True
except Exception:
    _MOCKS_AVAILABLE = False

# ------------------------------------------------------------------
#  Spark session
# ------------------------------------------------------------------

@pytest.fixture(scope="session")
def spark():
    active = SparkSession.getActiveSession()
    if active is not None:
        return active
    return (
        SparkSession.builder
        .master("local[*]")
        .appName("rsms-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )

# ------------------------------------------------------------------
#  Catalog fixture (resolved from CLI / env var)
# ------------------------------------------------------------------

@pytest.fixture(scope="session")
def catalog(request):
    """Return the resolved Unity Catalog name for this test session."""
    return _resolve_catalog(request.config)

# ------------------------------------------------------------------
#  CSV source fixtures (real data from Volumes)
# ------------------------------------------------------------------

def _read_csv(spark, catalog, filename):
    return spark.read.option("header", True).option("inferSchema", True).option("sep", ";").csv(
        f"/Volumes/{catalog}/volume_schema/rsms_ref/{filename}"
    )

@pytest.fixture(scope="session")
def csv_stands(spark, catalog):    return _read_csv(spark, catalog, "RSMS_Ref_Stands.csv")

@pytest.fixture(scope="session")
def csv_mounts(spark, catalog):    return _read_csv(spark, catalog, "RSMS_Ref_Mounts.csv")

@pytest.fixture(scope="session")
def csv_manufacters(spark, catalog): return _read_csv(spark, catalog, "RSMS_Ref_Manufacturers.csv")

@pytest.fixture(scope="session")
def csv_machines(spark, catalog):  return _read_csv(spark, catalog, "RSMS_Ref_Machines.csv")

@pytest.fixture(scope="session")
def csv_sapitems(spark, catalog):  return _read_csv(spark, catalog, "RSMS_Ref_SAPItems.csv")

# ------------------------------------------------------------------
#  Real Bronze fixtures (Unity Catalog)
# ------------------------------------------------------------------

@pytest.fixture(scope="session")
def real_raw_stands(spark, catalog):     return spark.table(f"{catalog}.bronze.raw_stands")

@pytest.fixture(scope="session")
def real_raw_mounts(spark, catalog):     return spark.table(f"{catalog}.bronze.raw_mounts")

@pytest.fixture(scope="session")
def real_raw_manufacters(spark, catalog): return spark.table(f"{catalog}.bronze.raw_manufacters")

@pytest.fixture(scope="session")
def real_raw_machines(spark, catalog):   return spark.table(f"{catalog}.bronze.raw_machines")

@pytest.fixture(scope="session")
def real_raw_sapitems(spark, catalog):   return spark.table(f"{catalog}.bronze.raw_sapitems")

@pytest.fixture(scope="session")
def real_raw_profiles(spark, catalog):   return spark.table(f"{catalog}.bronze.raw_profiles")

# ------------------------------------------------------------------
#  Real Silver fixtures
# ------------------------------------------------------------------

@pytest.fixture(scope="session")
def real_silver_profiles_operations(spark, catalog):   return spark.table(f"{catalog}.silver.silver_profiles_operations")

@pytest.fixture(scope="session")
def real_silver_profiles_rectification(spark, catalog): return spark.table(f"{catalog}.silver.silver_profiles_rectification")

@pytest.fixture(scope="session")
def real_silver_stands(spark, catalog):       return spark.table(f"{catalog}.silver.silver_stands")

@pytest.fixture(scope="session")
def real_silver_mounts(spark, catalog):       return spark.table(f"{catalog}.silver.silver_mounts")

@pytest.fixture(scope="session")
def real_silver_manufacturers(spark, catalog): return spark.table(f"{catalog}.silver.silver_manufacturers")

@pytest.fixture(scope="session")
def real_silver_machines(spark, catalog):     return spark.table(f"{catalog}.silver.silver_machines")

@pytest.fixture(scope="session")
def real_silver_cylinders(spark, catalog):    return spark.table(f"{catalog}.silver.silver_cylinders")

@pytest.fixture(scope="session")
def real_silver_operations_enriched(spark, catalog): return spark.table(f"{catalog}.silver.silver_operations_enriched")

# ------------------------------------------------------------------
#  Real Gold fixtures
# ------------------------------------------------------------------

@pytest.fixture(scope="session")
def real_vw_cylinder_all(spark, catalog):            return spark.table(f"{catalog}.gold.vw_cylinder_all")

@pytest.fixture(scope="session")
def real_vw_wear_by_stand(spark, catalog):           return spark.table(f"{catalog}.gold.vw_gold_wear_by_stand")

@pytest.fixture(scope="session")
def real_vw_wear_by_manufacturer(spark, catalog):    return spark.table(f"{catalog}.gold.vw_gold_wear_by_manufacturer")

@pytest.fixture(scope="session")
def real_vw_cylinder_lifecycle(spark, catalog):      return spark.table(f"{catalog}.gold.vw_gold_cylinder_lifecycle")

@pytest.fixture(scope="session")
def real_vw_mount_production(spark, catalog):        return spark.table(f"{catalog}.gold.vw_gold_mount_production")

@pytest.fixture(scope="session")
def real_vw_tolerance_violations(spark, catalog):    return spark.table(f"{catalog}.gold.vw_gold_tolerance_violations")

@pytest.fixture(scope="session")
def real_vw_machine_performance(spark, catalog):     return spark.table(f"{catalog}.gold.vw_gold_machine_performance")

# ------------------------------------------------------------------
#  Real Audit fixtures
# ------------------------------------------------------------------

@pytest.fixture(scope="session")
def real_audit_match_rates(spark, catalog):   return spark.table(f"{catalog}.audit_schema.audit_match_rates")

@pytest.fixture(scope="session")
def real_audit_cardinality(spark, catalog):   return spark.table(f"{catalog}.audit_schema.audit_cardinality")

@pytest.fixture(scope="session")
def real_audit_relationships(spark, catalog): return spark.table(f"{catalog}.audit_schema.audit_relationships")

@pytest.fixture(scope="session")
def real_audit_enrichment(spark, catalog):    return spark.table(f"{catalog}.audit_schema.audit_enrichment")

# ------------------------------------------------------------------
#  Mock fixtures (only when mock modules are loadable)
# ------------------------------------------------------------------

if _MOCKS_AVAILABLE:

    @pytest.fixture
    def raw_stands(spark):     return _mock_data.get_raw_stands(spark)
    @pytest.fixture
    def raw_mounts(spark):     return _mock_data.get_raw_mounts(spark)
    @pytest.fixture
    def raw_manufacters(spark): return _mock_data.get_raw_manufacters(spark)
    @pytest.fixture
    def raw_machines(spark):   return _mock_data.get_raw_machines(spark)
    @pytest.fixture
    def raw_sapitems(spark):   return _mock_data.get_raw_sapitems(spark)
    @pytest.fixture
    def raw_profiles(spark):   return _mock_data.get_raw_profiles(spark)

    @pytest.fixture
    def silver_profiles_operations(spark):   return _mock_data.get_silver_profiles_operations(spark)
    @pytest.fixture
    def silver_profiles_rectification(spark): return _mock_data.get_silver_profiles_rectification(spark)
    @pytest.fixture
    def silver_stands(spark):       return _mock_data.get_silver_stands(spark)
    @pytest.fixture
    def silver_mounts(spark):       return _mock_data.get_silver_mounts(spark)
    @pytest.fixture
    def silver_manufacturers(spark): return _mock_data.get_silver_manufacturers(spark)
    @pytest.fixture
    def silver_machines(spark):     return _mock_data.get_silver_machines(spark)
    @pytest.fixture
    def silver_cylinders(spark):    return _mock_data.get_silver_cylinders(spark)
    @pytest.fixture
    def silver_operations_enriched(spark): return _mock_data.get_silver_operations_enriched(spark)

    @pytest.fixture
    def audit_match_rates(spark):   return _mock_audit.get_audit_match_rates(spark)
    @pytest.fixture
    def audit_cardinality(spark):   return _mock_audit.get_audit_cardinality(spark)
    @pytest.fixture
    def audit_relationships(spark): return _mock_audit.get_audit_relationships(spark)
    @pytest.fixture
    def audit_enrichment(spark):    return _mock_audit.get_audit_enrichment(spark)

    @pytest.fixture
    def all_mocks(spark):       return _mock_data.get_all_mocks(spark)
    @pytest.fixture
    def all_audit_mocks(spark): return _mock_audit.get_all_audit_mocks(spark)
