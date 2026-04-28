"""
mock_data.py — Mock Spark DataFrames for RSMS pipeline testing.

Provides minimal but representative DataFrames (3-5 rows) for every table
in the bronze / silver / gold medallion architecture, with:
  - Consistent FK relationships across all tables
  - NULL edge-cases discovered during EDA (MinWRDiameterBackupChanging 94 %
    NULL, StartDateOfValidity 100 % NULL, SerialNumber 100 % NULL, etc.)
  - One out-of-tolerance diameter row for testing vw_gold_tolerance_violations

Usage
-----
    from mocks.mock_data import get_all_mocks
    mocks = get_all_mocks(spark)
    df_stands = mocks["raw_stands"]
"""

from datetime import datetime
from decimal import Decimal

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import (
    StructType, StructField,
    IntegerType, StringType, BooleanType,
    TimestampType, DoubleType, DecimalType, LongType,
)

# ---------------------------------------------------------------------------
# Shared constants — every FK references a valid PK here
# ---------------------------------------------------------------------------

MANUFACTURER_IDS = {"AKERS CHINA": 1, "VESUVIUS": 2, "UNION ELECTRIC": 3}
STAND_IDS       = {"F3": 1, "F7": 2, "F5": 3}
MACHINE_IDS     = {"36/0": 1, "36/1": 2, "36/2": 3}
MOUNT_IDS       = [5823, 5814, 5821]
CYLINDER_IDS    = {"F CYL1013": 101, "F CYL1014": 102, "F CYL1015": 103}

__all__ = [
    # Bronze
    "get_raw_stands", "get_raw_mounts", "get_raw_manufacters",
    "get_raw_machines", "get_raw_sapitems", "get_raw_profiles",
    # Silver
    "get_silver_profiles_operations", "get_silver_profiles_rectification",
    "get_silver_stands", "get_silver_mounts", "get_silver_manufacturers",
    "get_silver_machines", "get_silver_cylinders",
    "get_silver_operations_enriched",
    # Convenience
    "get_all_mocks",
    # Constants
    "MANUFACTURER_IDS", "STAND_IDS", "MACHINE_IDS",
    "MOUNT_IDS", "CYLINDER_IDS",
]


# ===================================================================
#  BRONZE LAYER — original column names from CSV, raw types
# ===================================================================

def get_raw_stands(spark: SparkSession) -> DataFrame:
    """Référentiel des cages — 3 rows.

    Edge cases:
      - MinWRDiameterBackupChanging is None on all rows (94 % NULL in prod)
      - ShimRuleId is None on row 3 (1 NULL in prod)
    """
    schema = StructType([
        StructField("Id", IntegerType()),
        StructField("LocalDisplayText", StringType()),
        StructField("GlobalDisplayText", StringType()),
        StructField("SAPCode", StringType()),
        StructField("BusinessId", StringType()),
        StructField("IsActive", BooleanType()),
        StructField("Reversible", BooleanType()),
        StructField("StandCategoryId", IntegerType()),
        StructField("StandTypeId", IntegerType()),
        StructField("MinDiameterWorkingRollTop", DecimalType(8, 3)),
        StructField("MaxDiameterWorkingRollTop", DecimalType(8, 3)),
        StructField("MinDiameterWorkingRollBottom", DecimalType(8, 3)),
        StructField("MaxDiameterWorkingRollBottom", DecimalType(8, 3)),
        StructField("MinDiameterBackupRollTop", DecimalType(8, 3)),
        StructField("MaxDiameterBackupRollTop", DecimalType(8, 3)),
        StructField("MinDiameterBackupRollBottom", DecimalType(8, 3)),
        StructField("MaxDiameterBackupRollBottom", DecimalType(8, 3)),
        StructField("MinDiameterIntermediaryRollTop", DecimalType(8, 3)),
        StructField("MaxDiameterIntermediaryRollTop", DecimalType(8, 3)),
        StructField("MinDiameterIntermediaryRollBottom", DecimalType(8, 3)),
        StructField("MaxDiameterIntermediaryRollBottom", DecimalType(8, 3)),
        StructField("MaxDiffDiamWorkingRoll", DecimalType(8, 3)),
        StructField("MaxDiffDiamBackupRoll", DecimalType(8, 3)),
        StructField("MaxDiffDiamIntermediaryRoll", DecimalType(8, 3)),
        StructField("MaxDiamBottomRolls", DecimalType(8, 3)),
        StructField("MinDiamBottomRolls", DecimalType(8, 3)),
        StructField("PassLineTheorical", DecimalType(8, 3)),
        StructField("PassLineADim", DecimalType(8, 3)),
        StructField("PassLineToleranceMin", DecimalType(8, 3)),
        StructField("PassLineToleranceMax", DecimalType(8, 3)),
        StructField("TypeOfShim", BooleanType()),
        StructField("ShimRuleId", IntegerType()),
        StructField("MinWRDiameterBackupChanging", DecimalType(8, 3)),
    ])
    data = [
        (1, "F3", "Cage F3", "SAP_F3", "FOHRMS13", True, False, 1, 1,
         Decimal("360.000"), Decimal("420.000"), Decimal("360.000"), Decimal("420.000"),
         Decimal("1200.000"), Decimal("1400.000"), Decimal("1200.000"), Decimal("1400.000"),
         Decimal("300.000"), Decimal("400.000"), Decimal("300.000"), Decimal("400.000"),
         Decimal("1.000"), Decimal("2.000"), Decimal("1.500"),
         Decimal("420.000"), Decimal("360.000"),
         Decimal("500.000"), Decimal("250.000"), Decimal("-0.500"), Decimal("0.500"),
         False, 1, None),
        (2, "F7", "Cage F7", "SAP_F7", "FOHRMS17", True, True, 1, 1,
         Decimal("360.000"), Decimal("420.000"), Decimal("360.000"), Decimal("420.000"),
         Decimal("1200.000"), Decimal("1400.000"), Decimal("1200.000"), Decimal("1400.000"),
         Decimal("300.000"), Decimal("400.000"), Decimal("300.000"), Decimal("400.000"),
         Decimal("1.000"), Decimal("2.000"), Decimal("1.500"),
         Decimal("420.000"), Decimal("360.000"),
         Decimal("500.000"), Decimal("250.000"), Decimal("-0.500"), Decimal("0.500"),
         True, 1, None),
        (3, "F5", "Cage F5", "SAP_F5", "FOHRMS15", True, False, 2, 2,
         Decimal("360.000"), Decimal("420.000"), Decimal("360.000"), Decimal("420.000"),
         Decimal("1200.000"), Decimal("1400.000"), Decimal("1200.000"), Decimal("1400.000"),
         Decimal("300.000"), Decimal("400.000"), Decimal("300.000"), Decimal("400.000"),
         Decimal("1.000"), Decimal("2.000"), Decimal("1.500"),
         Decimal("420.000"), Decimal("360.000"),
         Decimal("500.000"), Decimal("250.000"), Decimal("-0.500"), Decimal("0.500"),
         False, None, None),  # ShimRuleId=None, MinWRDiameterBackupChanging=None
    ]
    return spark.createDataFrame(data, schema)


def get_raw_mounts(spark: SparkSession) -> DataFrame:
    """Référentiel des montages — 4 rows.

    Edge cases:
      - Row 4 has Id=None (326 NULL Ids in prod → tests the Id=0 fix)
      - Row 2 has IsValidated=None (98.2 % NULL in prod)
      - Row 2 has TonCoilProduced=None
    """
    schema = StructType([
        StructField("Id", IntegerType()),
        StructField("DateOfCreation", TimestampType()),
        StructField("PlannedStartDateOfMount", TimestampType()),
        StructField("PlannedEndDateOfMount", TimestampType()),
        StructField("RealStartDate", TimestampType()),
        StructField("RealEndDate", TimestampType()),
        StructField("IsValidated", BooleanType()),
        StructField("IsRealized", BooleanType()),
        StructField("TonCoilToProduce", DecimalType(12, 2)),
        StructField("TonCoilProduced", DecimalType(12, 2)),
        StructField("NbFurnaces", IntegerType()),
        StructField("PlannedCadency", IntegerType()),
        StructField("RealCadency", IntegerType()),
        StructField("Guidelines", StringType()),
        StructField("NumLastCoil", StringType()),
        StructField("ProductionId", IntegerType()),
        StructField("Mount_Parent_Id", IntegerType()),
    ])
    data = [
        (5823, datetime(2024, 1, 15), datetime(2024, 1, 14), datetime(2024, 1, 20),
         datetime(2024, 1, 15), datetime(2024, 1, 19),
         True, True, Decimal("1500.00"), Decimal("1420.50"),
         3, 120, 115, "Standard run", "COIL-9981", 1001, None),
        (5814, datetime(2024, 2, 1), datetime(2024, 1, 30), datetime(2024, 2, 10),
         datetime(2024, 2, 1), None,
         None, False, Decimal("2000.00"), None,  # IsValidated=None, TonCoilProduced=None
         2, 100, None, None, None, 1002, None),
        (5821, datetime(2024, 3, 10), datetime(2024, 3, 9), datetime(2024, 3, 15),
         datetime(2024, 3, 10), datetime(2024, 3, 14),
         True, True, Decimal("1800.00"), Decimal("1750.00"),
         4, 110, 108, "High-speed campaign", "COIL-10234", 1003, None),
        # Row 4: Id=None edge-case (tests the Id=0 fix in handle_NULLs)
        (None, None, None, None, None, None,
         None, None, None, None,
         None, None, None, None, None, None, None),
    ]
    return spark.createDataFrame(data, schema)


def get_raw_manufacters(spark: SparkSession) -> DataFrame:
    """Référentiel des fabricants — 3 rows.

    Edge cases:
      - StartDateOfValidity and EndDateOfValidity are None on ALL rows
        (100 % NULL in prod)
    """
    schema = StructType([
        StructField("Id", IntegerType()),
        StructField("LocalDisplayText", StringType()),
        StructField("SAPCode", StringType()),
        StructField("GlobalDisplayText", StringType()),
        StructField("IsRollManufacturer", BooleanType()),
        StructField("IsBearingManufacturer", BooleanType()),
        StructField("IsGrindWheelManufacturer", BooleanType()),
        StructField("IsChockManufacturer", BooleanType()),
        StructField("StartDateOfValidity", TimestampType()),
        StructField("EndDateOfValidity", TimestampType()),
        StructField("IsMachineManufacturer", BooleanType()),
    ])
    data = [
        (1, "Akers", "SAP_AK", "AKERS CHINA",
         True, False, False, False, None, None, False),
        (2, "Vesuvius", "SAP_VE", "VESUVIUS",
         True, True, False, False, None, None, False),
        (3, "Union Elec", "SAP_UE", "UNION ELECTRIC",
         True, False, True, False, None, None, False),
    ]
    return spark.createDataFrame(data, schema)


def get_raw_machines(spark: SparkSession) -> DataFrame:
    """Référentiel des rectifieuses — 3 rows.

    Edge cases:
      - SerialNumber is None on ALL rows (100 % NULL in prod)
      - RollMinDiamCapability is None on ALL rows (100 % NULL in prod)
      - RollMinLengthCapability is None on ALL rows (100 % NULL in prod)
    """
    schema = StructType([
        StructField("Id", IntegerType()),
        StructField("LocalDisplayText", StringType()),
        StructField("GlobalDisplayText", StringType()),
        StructField("SAPCode", StringType()),
        StructField("SerialNumber", StringType()),
        StructField("AllRollsAccepted", BooleanType()),
        StructField("IsBusy", BooleanType()),
        StructField("IsActive", BooleanType()),
        StructField("InitSideMeasurement", BooleanType()),
        StructField("AutomaticCommunication", BooleanType()),
        StructField("OperationTypeId", IntegerType()),
        StructField("ManufacturerId", IntegerType()),
        StructField("RollMaxDiamCapability", DecimalType(8, 3)),
        StructField("RollMinDiamCapability", DecimalType(8, 3)),
        StructField("RollMaxLengthCapability", DecimalType(7, 2)),
        StructField("RollMinLengthCapability", DecimalType(7, 2)),
        StructField("WheelMaxExtDiamCapability", DecimalType(8, 3)),
        StructField("WheelMinExtDiamCapability", DecimalType(8, 3)),
        StructField("WheelMaxIntDiamCapability", DecimalType(8, 3)),
        StructField("WheelMinIntDiamCapability", DecimalType(8, 3)),
        StructField("WheelMaxWidthCapability", DecimalType(7, 2)),
        StructField("WheelMinWidthCapability", DecimalType(7, 2)),
    ])
    data = [
        (1, "36/0", "Rectifieuse 36/0", "Rectifieuse 1", None,
         True, False, True, True, True, 1, 1,
         Decimal("800.000"), None, Decimal("2500.00"), None,
         Decimal("500.000"), Decimal("300.000"), Decimal("200.000"), Decimal("100.000"),
         Decimal("80.00"), Decimal("30.00")),
        (2, "36/1", "Rectifieuse 36/1", "Rectifieuse 2", None,
         True, False, True, True, True, 1, 1,
         Decimal("800.000"), None, Decimal("2500.00"), None,
         Decimal("500.000"), Decimal("300.000"), Decimal("200.000"), Decimal("100.000"),
         Decimal("80.00"), Decimal("30.00")),
        (3, "36/2", "Rectifieuse 36/2", "Rectifieuse 3", None,
         True, True, True, False, True, 1, 2,
         Decimal("750.000"), None, Decimal("2400.00"), None,
         Decimal("450.000"), Decimal("280.000"), Decimal("190.000"), Decimal("90.000"),
         Decimal("75.00"), Decimal("28.00")),
    ]
    return spark.createDataFrame(data, schema)


def get_raw_sapitems(spark: SparkSession) -> DataFrame:
    """Données maîtres SAP des cylindres — 3 rows.

    Edge cases:
      - SAPSerialNumber is None on ALL rows (100 % NULL in prod)
      - DatePurchase is None on rows 2-3 (56.8 % NULL)
      - SAPMinimeterValue is None on row 3 (64 % NULL)
      - LifeDuration is None on row 3 (76.8 % NULL)
    """
    schema = StructType([
        StructField("Id", IntegerType()),
        StructField("BusinessItemIdentifier", StringType()),
        StructField("DateReception", TimestampType()),
        StructField("DatePurchase", TimestampType()),
        StructField("DateDeliveryPlanned", TimestampType()),
        StructField("DateLastModification", TimestampType()),
        StructField("InitalPrice", DecimalType(9, 2)),
        StructField("SAPMinimeterValue", DecimalType(8, 3)),
        StructField("LifeDuration", DecimalType(9, 1)),
        StructField("ApprovedBy", IntegerType()),
        StructField("ItemCategoryId", IntegerType()),
        StructField("RollShopId", IntegerType()),
        StructField("LocationId", IntegerType()),
        StructField("SetId", IntegerType()),
        StructField("ManufacturerId", IntegerType()),
        StructField("HasClaim", BooleanType()),
        StructField("IsActive", BooleanType()),
        StructField("SAPMaterialNumber", StringType()),
        StructField("SAPPurchaseOrder", StringType()),
        StructField("SAPEquipmentNumber", StringType()),
        StructField("SAPSerialNumber", StringType()),
        StructField("SAPCodeItemFamily", StringType()),
        StructField("SupplierItemIdentifier", StringType()),
        StructField("PurchasingReference", StringType()),
        StructField("OldIdentifier", StringType()),
        StructField("DrawingReference", StringType()),
        StructField("DrawingRevisionReference", StringType()),
        StructField("LocalLabelMaterialNumber", StringType()),
        StructField("GlobalLabelMaterialNumber", StringType()),
    ])
    data = [
        (101, "F CYL1013", datetime(2023, 6, 15), datetime(2023, 5, 1),
         datetime(2023, 6, 10), datetime(2024, 1, 20),
         Decimal("25000.00"), Decimal("360.000"), Decimal("5000.0"),
         1, 10, 1, 1, None, 1,
         False, True,
         "MAT001", "PO-2023-001", "EQ-1013", None,  # SAPSerialNumber=None
         "FAM01", "SUP001", "PUR001", "OLD001", "DRW001", "REV-A",
         "CYL-LOC-1013", "CYL-GLO-1013"),
        (102, "F CYL1014", datetime(2023, 7, 20), None,  # DatePurchase=None
         None, datetime(2024, 2, 15),
         Decimal("28000.00"), Decimal("365.000"), Decimal("4500.0"),
         1, 10, 1, None, None, 2,  # LocationId=None
         True, True,
         "MAT002", None, "EQ-1014", None,  # SAPPurchaseOrder=None
         "FAM01", None, None, None, None, None,
         "CYL-LOC-1014", "CYL-GLO-1014"),
        (103, "F CYL1015", datetime(2023, 9, 1), None,  # DatePurchase=None
         None, datetime(2024, 3, 5),
         Decimal("22000.00"), None, None,  # SAPMinimeterValue=None, LifeDuration=None
         1, 10, 1, None, None, 3,
         False, False,
         "MAT003", None, "EQ-1015", None,
         "FAM02", None, None, None, None, None,
         "CYL-LOC-1015", "CYL-GLO-1015"),
    ]
    return spark.createDataFrame(data, schema)


def get_raw_profiles(spark: SparkSession) -> DataFrame:
    """Profils de rectification bruts — 5 rows (2 metadata + 3 mesures).

    All columns are STRING (Auto Loader CSV ingestion). Metadata rows have
    cylinder/operation info; measurement rows have profile data points.
    """
    schema = StructType([
        StructField("Numero_Cylindre", StringType()),
        StructField("Numero_Montage", StringType()),
        StructField("Fabricant", StringType()),
        StructField("Date_Debut_Operation", StringType()),
        StructField("Date_Fin_Operation", StringType()),
        StructField("Rectifieuse", StringType()),
        StructField("Cage_Associee", StringType()),
        StructField("Diametre_Centre_Rectification_Precedente", StringType()),
        StructField("Diametre_Centre_Avant_Operation", StringType()),
        StructField("Diametre_Centre_Apres_Operation", StringType()),
        StructField("Usure_Totale", StringType()),
        StructField("Usure_Normale", StringType()),
        StructField("Usure_Anormale", StringType()),
        StructField("Rectification_Totale", StringType()),
        StructField("Rectification_Normale", StringType()),
        StructField("Rectification_Anormale", StringType()),
        StructField("Date_Profil_Apres_Rectification", StringType()),
        StructField("Rectifieuse_Precedente", StringType()),
        StructField("Profil_Apres_Rectification__Index", StringType()),
        StructField("Profil_Apres_Rectification_Position_Cylindre_mm", StringType()),
        StructField("Profil_Apres_Rectification__Rectification", StringType()),
        StructField("Profil_Apres_Rectification__Deviation", StringType()),
        StructField("Profil_Avant_Rectification__Index", StringType()),
        StructField("Profil_Avant_Rectification_Position_Cylindre_mm", StringType()),
        StructField("Profil_Avant_Rectification__Rectification", StringType()),
        StructField("Profil_Avant_Rectification__Deviation", StringType()),
        StructField("_rescued_data", StringType()),
        StructField("_metadata", StringType()),
    ])
    # Row 1-2: metadata line + measurement for F CYL1013 / 5823
    # Row 3-4: metadata line + measurement for F CYL1014 / 5814
    # Row 5: measurement with Position=None (edge case: 47.5 % NULL in prod)
    data = [
        # Metadata line — operation for CYL1013 on mount 5823
        ("F CYL1013", "5823", "AKERS CHINA",
         "2024-01-16 08:00:00", "2024-01-16 10:30:00",
         "36/2", "F3", "396.000", "396.000", "395.500",
         "0.5", "0", "0.0", "0.3", "0.3", "0.0",
         "2024-01-16 10:30:00", "36/1",
         None, None, None, None, None, None, None, None,
         None, None),
        # Measurement point for CYL1013
        (None, None, None, None, None, None, None,
         None, None, None, None, None, None, None, None, None,
         None, None,
         "0", "10.5", "0.002", "-0.001",
         "0", "10.5", "0.001", "0.003",
         None, None),
        # Metadata line — operation for CYL1014 on mount 5814
        ("F CYL1014", "5814", "VESUVIUS",
         "2024-02-02 09:00:00", "2024-02-02 12:00:00",
         "36/1", "F7", "351.500", "351.200", "350.000",
         "1.2", "0", "0.8", "0.5", "0.3", "0.2",
         "2024-02-02 12:00:00", "36/0",
         None, None, None, None, None, None, None, None,
         None, None),
        # Measurement point for CYL1014
        (None, None, None, None, None, None, None,
         None, None, None, None, None, None, None, None, None,
         None, None,
         "0", "15.0", "0.003", "-0.002",
         "0", "15.0", "0.002", "0.004",
         None, None),
        # Measurement with Position=None (edge case)
        (None, None, None, None, None, None, None,
         None, None, None, None, None, None, None, None, None,
         None, None,
         "1", None, "0.001", "0.000",  # Position=None
         "1", None, "0.001", "0.001",  # Position=None
         None, None),
    ]
    return spark.createDataFrame(data, schema)


# ===================================================================
#  SILVER LAYER — cleaned, renamed, properly typed
# ===================================================================

def get_silver_profiles_operations(spark: SparkSession) -> DataFrame:
    """Opérations de rectification — 3 rows.

    Row 2 has Diametre_Centre_Apres_Operation=350.0 which is BELOW the
    stand tolerance min (360.0) → used for tolerance_violations testing.
    """
    schema = StructType([
        StructField("Numero_Cylindre", StringType()),
        StructField("Fabricant", StringType()),
        StructField("Date_Debut_Operation", TimestampType()),
        StructField("Date_Fin_Operation", TimestampType()),
        StructField("Rectifieuse", StringType()),
        StructField("Cage_Associee", StringType()),
        StructField("Numero_Montage", IntegerType()),
        StructField("Diametre_Centre_Rectification_Precedente", DoubleType()),
        StructField("Diametre_Centre_Avant_Operation", DoubleType()),
        StructField("Diametre_Centre_Apres_Operation", DoubleType()),
        StructField("Usure_Totale", DoubleType()),
        StructField("Usure_Normale", IntegerType()),
        StructField("Usure_Anormale", DoubleType()),
        StructField("Rectification_Totale", DoubleType()),
        StructField("Rectification_Normale", DoubleType()),
        StructField("Rectification_Anormale", DoubleType()),
        StructField("Date_Profil_Apres_Rectification", TimestampType()),
        StructField("Rectifieuse_Precedente", StringType()),
    ])
    data = [
        ("F CYL1013", "AKERS CHINA",
         datetime(2024, 1, 16, 8, 0), datetime(2024, 1, 16, 10, 30),
         "36/2", "F3", 5823,
         396.0, 396.0, 395.5,  # IN tolerance (360-420)
         0.5, 0, 0.0, 0.3, 0.3, 0.0,
         datetime(2024, 1, 16, 10, 30), "36/1"),
        ("F CYL1014", "VESUVIUS",
         datetime(2024, 2, 2, 9, 0), datetime(2024, 2, 2, 12, 0),
         "36/1", "F7", 5814,
         351.5, 351.2, 350.0,  # OUT of tolerance (< 360 min)
         1.2, 0, 0.8, 0.5, 0.3, 0.2,
         datetime(2024, 2, 2, 12, 0), "36/0"),
        ("F CYL1015", "UNION ELECTRIC",
         datetime(2024, 3, 11, 7, 0), datetime(2024, 3, 11, 9, 45),
         "36/0", "F5", 5821,
         411.0, 410.8, 410.2,  # IN tolerance (360-420)
         0.8, 0, 0.0, 0.6, 0.6, 0.0,
         datetime(2024, 3, 11, 9, 45), "36/2"),
    ]
    return spark.createDataFrame(data, schema)


def get_silver_profiles_rectification(spark: SparkSession) -> DataFrame:
    """Points de profil avant/après rectification — 6 rows (2 par opération).

    Edge case: row 5 has Position=None (47.5 % NULL in prod).
    """
    schema = StructType([
        StructField("Numero_Cylindre", StringType()),
        StructField("Numero_Montage", IntegerType()),
        StructField("Profil_Apres_Rectification__Index", IntegerType()),
        StructField("Profil_Apres_Rectification_Position_Cylindre_mm", DoubleType()),
        StructField("Profil_Apres_Rectification__Rectification", DoubleType()),
        StructField("Profil_Apres_Rectification__Deviation", DoubleType()),
        StructField("Profil_Avant_Rectification__Index", IntegerType()),
        StructField("Profil_Avant_Rectification_Position_Cylindre_mm", DoubleType()),
        StructField("Profil_Avant_Rectification__Rectification", DoubleType()),
        StructField("Profil_Avant_Rectification__Deviation", DoubleType()),
    ])
    data = [
        # CYL1013 / 5823 — 2 points
        ("F CYL1013", 5823, 0, 10.5, 0.002, -0.001, 0, 10.5, 0.001, 0.003),
        ("F CYL1013", 5823, 1, 50.0, 0.001, 0.000, 1, 50.0, 0.002, 0.001),
        # CYL1014 / 5814 — 2 points
        ("F CYL1014", 5814, 0, 15.0, 0.003, -0.002, 0, 15.0, 0.002, 0.004),
        ("F CYL1014", 5814, 1, 55.0, 0.002, 0.001, 1, 55.0, 0.003, 0.002),
        # CYL1015 / 5821 — 2 points (row 5 has Position=None)
        ("F CYL1015", 5821, 0, 12.0, 0.001, 0.000, 0, 12.0, 0.001, 0.001),
        ("F CYL1015", 5821, 1, None, 0.001, 0.000, 1, None, 0.001, 0.001),
    ]
    return spark.createDataFrame(data, schema)


def get_silver_stands(spark: SparkSession) -> DataFrame:
    """Référentiel cages nettoyé — 3 rows.

    Renamed columns: LocalDisplayText → Stand_Name,
    GlobalDisplayText → Stand_Global_Name, SAPCode → Stand_SAP_Code,
    BusinessId → Stand_Business_Id.
    """
    schema = StructType([
        StructField("Id", IntegerType()),
        StructField("Stand_Name", StringType()),
        StructField("Stand_Global_Name", StringType()),
        StructField("Stand_SAP_Code", StringType()),
        StructField("Stand_Business_Id", StringType()),
        StructField("IsActive", BooleanType()),
        StructField("Reversible", BooleanType()),
        StructField("StandCategoryId", IntegerType()),
        StructField("StandTypeId", IntegerType()),
        StructField("MinDiameterWorkingRollTop", DecimalType(8, 3)),
        StructField("MaxDiameterWorkingRollTop", DecimalType(8, 3)),
        StructField("MinDiameterWorkingRollBottom", DecimalType(8, 3)),
        StructField("MaxDiameterWorkingRollBottom", DecimalType(8, 3)),
        StructField("MinDiameterBackupRollTop", DecimalType(8, 3)),
        StructField("MaxDiameterBackupRollTop", DecimalType(8, 3)),
        StructField("MinDiameterBackupRollBottom", DecimalType(8, 3)),
        StructField("MaxDiameterBackupRollBottom", DecimalType(8, 3)),
        StructField("MinDiameterIntermediaryRollTop", DecimalType(8, 3)),
        StructField("MaxDiameterIntermediaryRollTop", DecimalType(8, 3)),
        StructField("MinDiameterIntermediaryRollBottom", DecimalType(8, 3)),
        StructField("MaxDiameterIntermediaryRollBottom", DecimalType(8, 3)),
        StructField("MaxDiffDiamWorkingRoll", DecimalType(8, 3)),
        StructField("MaxDiffDiamBackupRoll", DecimalType(8, 3)),
        StructField("MaxDiffDiamIntermediaryRoll", DecimalType(8, 3)),
        StructField("MaxDiamBottomRolls", DecimalType(8, 3)),
        StructField("MinDiamBottomRolls", DecimalType(8, 3)),
        StructField("PassLineTheorical", DecimalType(8, 3)),
        StructField("PassLineADim", DecimalType(8, 3)),
        StructField("PassLineToleranceMin", DecimalType(8, 3)),
        StructField("PassLineToleranceMax", DecimalType(8, 3)),
        StructField("TypeOfShim", BooleanType()),
        StructField("ShimRuleId", IntegerType()),
        StructField("MinWRDiameterBackupChanging", DecimalType(8, 3)),
    ])
    data = [
        (1, "F3", "Cage F3", "SAP_F3", "FOHRMS13", True, False, 1, 1,
         Decimal("360.000"), Decimal("420.000"), Decimal("360.000"), Decimal("420.000"),
         Decimal("1200.000"), Decimal("1400.000"), Decimal("1200.000"), Decimal("1400.000"),
         Decimal("300.000"), Decimal("400.000"), Decimal("300.000"), Decimal("400.000"),
         Decimal("1.000"), Decimal("2.000"), Decimal("1.500"),
         Decimal("420.000"), Decimal("360.000"),
         Decimal("500.000"), Decimal("250.000"), Decimal("-0.500"), Decimal("0.500"),
         False, 1, None),
        (2, "F7", "Cage F7", "SAP_F7", "FOHRMS17", True, True, 1, 1,
         Decimal("360.000"), Decimal("420.000"), Decimal("360.000"), Decimal("420.000"),
         Decimal("1200.000"), Decimal("1400.000"), Decimal("1200.000"), Decimal("1400.000"),
         Decimal("300.000"), Decimal("400.000"), Decimal("300.000"), Decimal("400.000"),
         Decimal("1.000"), Decimal("2.000"), Decimal("1.500"),
         Decimal("420.000"), Decimal("360.000"),
         Decimal("500.000"), Decimal("250.000"), Decimal("-0.500"), Decimal("0.500"),
         True, 1, None),
        (3, "F5", "Cage F5", "SAP_F5", "FOHRMS15", True, False, 2, 2,
         Decimal("360.000"), Decimal("420.000"), Decimal("360.000"), Decimal("420.000"),
         Decimal("1200.000"), Decimal("1400.000"), Decimal("1200.000"), Decimal("1400.000"),
         Decimal("300.000"), Decimal("400.000"), Decimal("300.000"), Decimal("400.000"),
         Decimal("1.000"), Decimal("2.000"), Decimal("1.500"),
         Decimal("420.000"), Decimal("360.000"),
         Decimal("500.000"), Decimal("250.000"), Decimal("-0.500"), Decimal("0.500"),
         False, None, None),
    ]
    return spark.createDataFrame(data, schema)


def get_silver_mounts(spark: SparkSession) -> DataFrame:
    """Référentiel montages nettoyé — 3 rows (Id=None row filtered out).

    TonCoilToProduce and TonCoilProduced cast from DECIMAL to DOUBLE.
    """
    schema = StructType([
        StructField("Id", IntegerType()),
        StructField("DateOfCreation", TimestampType()),
        StructField("PlannedStartDateOfMount", TimestampType()),
        StructField("PlannedEndDateOfMount", TimestampType()),
        StructField("RealStartDate", TimestampType()),
        StructField("RealEndDate", TimestampType()),
        StructField("IsValidated", BooleanType()),
        StructField("IsRealized", BooleanType()),
        StructField("TonCoilToProduce", DoubleType()),
        StructField("TonCoilProduced", DoubleType()),
        StructField("NbFurnaces", IntegerType()),
        StructField("PlannedCadency", IntegerType()),
        StructField("RealCadency", IntegerType()),
        StructField("Guidelines", StringType()),
        StructField("NumLastCoil", StringType()),
        StructField("ProductionId", IntegerType()),
        StructField("Mount_Parent_Id", IntegerType()),
    ])
    data = [
        (5823, datetime(2024, 1, 15), datetime(2024, 1, 14), datetime(2024, 1, 20),
         datetime(2024, 1, 15), datetime(2024, 1, 19),
         True, True, 1500.0, 1420.5,
         3, 120, 115, "Standard run", "COIL-9981", 1001, None),
        (5814, datetime(2024, 2, 1), datetime(2024, 1, 30), datetime(2024, 2, 10),
         datetime(2024, 2, 1), None,
         None, False, 2000.0, None,
         2, 100, None, None, None, 1002, None),
        (5821, datetime(2024, 3, 10), datetime(2024, 3, 9), datetime(2024, 3, 15),
         datetime(2024, 3, 10), datetime(2024, 3, 14),
         True, True, 1800.0, 1750.0,
         4, 110, 108, "High-speed campaign", "COIL-10234", 1003, None),
    ]
    return spark.createDataFrame(data, schema)


def get_silver_manufacturers(spark: SparkSession) -> DataFrame:
    """Référentiel fabricants nettoyé — 3 rows.

    Renamed columns: LocalDisplayText → Manufacturer_Name,
    GlobalDisplayText → Manufacturer_Global_Name,
    SAPCode → Manufacturer_SAP_Code.
    StartDateOfValidity / EndDateOfValidity remain 100 % NULL.
    """
    schema = StructType([
        StructField("Id", IntegerType()),
        StructField("Manufacturer_Name", StringType()),
        StructField("Manufacturer_SAP_Code", StringType()),
        StructField("Manufacturer_Global_Name", StringType()),
        StructField("IsRollManufacturer", BooleanType()),
        StructField("IsBearingManufacturer", BooleanType()),
        StructField("IsGrindWheelManufacturer", BooleanType()),
        StructField("IsChockManufacturer", BooleanType()),
        StructField("StartDateOfValidity", TimestampType()),
        StructField("EndDateOfValidity", TimestampType()),
        StructField("IsMachineManufacturer", BooleanType()),
    ])
    data = [
        (1, "Akers", "SAP_AK", "AKERS CHINA",
         True, False, False, False, None, None, False),
        (2, "Vesuvius", "SAP_VE", "VESUVIUS",
         True, True, False, False, None, None, False),
        (3, "Union Elec", "SAP_UE", "UNION ELECTRIC",
         True, False, True, False, None, None, False),
    ]
    return spark.createDataFrame(data, schema)


def get_silver_machines(spark: SparkSession) -> DataFrame:
    """Référentiel rectifieuses nettoyé — 3 rows.

    Renamed columns: LocalDisplayText → Machine_Name,
    GlobalDisplayText → Machine_Global_Name,
    SAPCode → Machine_SAP_Code.
    SerialNumber / RollMinDiamCapability / RollMinLengthCapability stay NULL.
    """
    schema = StructType([
        StructField("Id", IntegerType()),
        StructField("Machine_Name", StringType()),
        StructField("Machine_Global_Name", StringType()),
        StructField("Machine_SAP_Code", StringType()),
        StructField("SerialNumber", StringType()),
        StructField("AllRollsAccepted", BooleanType()),
        StructField("IsBusy", BooleanType()),
        StructField("IsActive", BooleanType()),
        StructField("InitSideMeasurement", BooleanType()),
        StructField("AutomaticCommunication", BooleanType()),
        StructField("OperationTypeId", IntegerType()),
        StructField("ManufacturerId", IntegerType()),
        StructField("RollMaxDiamCapability", DecimalType(8, 3)),
        StructField("RollMinDiamCapability", DecimalType(8, 3)),
        StructField("RollMaxLengthCapability", DecimalType(7, 2)),
        StructField("RollMinLengthCapability", DecimalType(7, 2)),
        StructField("WheelMaxExtDiamCapability", DecimalType(8, 3)),
        StructField("WheelMinExtDiamCapability", DecimalType(8, 3)),
        StructField("WheelMaxIntDiamCapability", DecimalType(8, 3)),
        StructField("WheelMinIntDiamCapability", DecimalType(8, 3)),
        StructField("WheelMaxWidthCapability", DecimalType(7, 2)),
        StructField("WheelMinWidthCapability", DecimalType(7, 2)),
    ])
    data = [
        (1, "36/0", "Rectifieuse 36/0", "Rectifieuse 1", None,
         True, False, True, True, True, 1, 1,
         Decimal("800.000"), None, Decimal("2500.00"), None,
         Decimal("500.000"), Decimal("300.000"), Decimal("200.000"), Decimal("100.000"),
         Decimal("80.00"), Decimal("30.00")),
        (2, "36/1", "Rectifieuse 36/1", "Rectifieuse 2", None,
         True, False, True, True, True, 1, 1,
         Decimal("800.000"), None, Decimal("2500.00"), None,
         Decimal("500.000"), Decimal("300.000"), Decimal("200.000"), Decimal("100.000"),
         Decimal("80.00"), Decimal("30.00")),
        (3, "36/2", "Rectifieuse 36/2", "Rectifieuse 3", None,
         True, True, True, False, True, 1, 2,
         Decimal("750.000"), None, Decimal("2400.00"), None,
         Decimal("450.000"), Decimal("280.000"), Decimal("190.000"), Decimal("90.000"),
         Decimal("75.00"), Decimal("28.00")),
    ]
    return spark.createDataFrame(data, schema)


def get_silver_cylinders(spark: SparkSession) -> DataFrame:
    """Données maîtres cylindres nettoyées — 3 rows.

    Renamed: BusinessItemIdentifier → Numero_Cylindre.
    Casts: LifeDuration / InitalPrice / SAPMinimeterValue → DOUBLE.
    """
    schema = StructType([
        StructField("Id", IntegerType()),
        StructField("Numero_Cylindre", StringType()),
        StructField("DateReception", TimestampType()),
        StructField("DatePurchase", TimestampType()),
        StructField("DateDeliveryPlanned", TimestampType()),
        StructField("DateLastModification", TimestampType()),
        StructField("InitalPrice", DoubleType()),
        StructField("SAPMinimeterValue", DoubleType()),
        StructField("LifeDuration", DoubleType()),
        StructField("ApprovedBy", IntegerType()),
        StructField("ItemCategoryId", IntegerType()),
        StructField("RollShopId", IntegerType()),
        StructField("LocationId", IntegerType()),
        StructField("SetId", IntegerType()),
        StructField("ManufacturerId", IntegerType()),
        StructField("HasClaim", BooleanType()),
        StructField("IsActive", BooleanType()),
        StructField("SAPMaterialNumber", StringType()),
        StructField("SAPPurchaseOrder", StringType()),
        StructField("SAPEquipmentNumber", StringType()),
        StructField("SAPSerialNumber", StringType()),
        StructField("SAPCodeItemFamily", StringType()),
        StructField("SupplierItemIdentifier", StringType()),
        StructField("PurchasingReference", StringType()),
        StructField("OldIdentifier", StringType()),
        StructField("DrawingReference", StringType()),
        StructField("DrawingRevisionReference", StringType()),
        StructField("LocalLabelMaterialNumber", StringType()),
        StructField("GlobalLabelMaterialNumber", StringType()),
    ])
    data = [
        (101, "F CYL1013", datetime(2023, 6, 15), datetime(2023, 5, 1),
         datetime(2023, 6, 10), datetime(2024, 1, 20),
         25000.0, 360.0, 5000.0,
         1, 10, 1, 1, None, 1,
         False, True,
         "MAT001", "PO-2023-001", "EQ-1013", None,
         "FAM01", "SUP001", "PUR001", "OLD001", "DRW001", "REV-A",
         "CYL-LOC-1013", "CYL-GLO-1013"),
        (102, "F CYL1014", datetime(2023, 7, 20), None,
         None, datetime(2024, 2, 15),
         28000.0, 365.0, 4500.0,
         1, 10, 1, None, None, 2,
         True, True,
         "MAT002", None, "EQ-1014", None,
         "FAM01", None, None, None, None, None,
         "CYL-LOC-1014", "CYL-GLO-1014"),
        (103, "F CYL1015", datetime(2023, 9, 1), None,
         None, datetime(2024, 3, 5),
         22000.0, None, None,  # SAPMinimeterValue=None, LifeDuration=None
         1, 10, 1, None, None, 3,
         False, False,
         "MAT003", None, "EQ-1015", None,
         "FAM02", None, None, None, None, None,
         "CYL-LOC-1015", "CYL-GLO-1015"),
    ]
    return spark.createDataFrame(data, schema)


def get_silver_operations_enriched(spark: SparkSession) -> DataFrame:
    """Table de faits dénormalisée — 3 rows.

    Joins silver_profiles_operations with 5 reference tables (LEFT JOIN).
    Adds calculated columns: Wear_Per_Ton, Remaining_Life_Pct,
    Diameter_Within_Stand_Tolerance.

    Row 2 (F CYL1014): Diameter_Within_Stand_Tolerance = False
      → 350.0 < MinDiameterWorkingRollTop (360.0)
    Row 3 (F CYL1015): LifeDuration=None → Remaining_Life_Pct=None
    """
    schema = StructType([
        # --- from silver_profiles_operations ---
        StructField("Numero_Cylindre", StringType()),
        StructField("Fabricant", StringType()),
        StructField("Date_Debut_Operation", TimestampType()),
        StructField("Date_Fin_Operation", TimestampType()),
        StructField("Rectifieuse", StringType()),
        StructField("Cage_Associee", StringType()),
        StructField("Numero_Montage", IntegerType()),
        StructField("Diametre_Centre_Rectification_Precedente", DoubleType()),
        StructField("Diametre_Centre_Avant_Operation", DoubleType()),
        StructField("Diametre_Centre_Apres_Operation", DoubleType()),
        StructField("Usure_Totale", DoubleType()),
        StructField("Usure_Normale", IntegerType()),
        StructField("Usure_Anormale", DoubleType()),
        StructField("Rectification_Totale", DoubleType()),
        StructField("Rectification_Normale", DoubleType()),
        StructField("Rectification_Anormale", DoubleType()),
        StructField("Date_Profil_Apres_Rectification", TimestampType()),
        StructField("Rectifieuse_Precedente", StringType()),
        # --- from silver_mounts (LEFT JOIN on Numero_Montage = Id) ---
        StructField("TonCoilToProduce", DoubleType()),
        StructField("TonCoilProduced", DoubleType()),
        StructField("RealStartDate", TimestampType()),
        StructField("RealEndDate", TimestampType()),
        StructField("RealCadency", IntegerType()),
        # --- from silver_stands (LEFT JOIN on Cage_Associee = Stand_Name) ---
        StructField("MinDiameterWorkingRollTop", DecimalType(8, 3)),
        StructField("MaxDiameterWorkingRollTop", DecimalType(8, 3)),
        StructField("Stand_Business_Id", StringType()),
        StructField("PassLineTheorical", DecimalType(8, 3)),
        # --- from silver_manufacturers (LEFT JOIN Fabricant = Manufacturer_Global_Name) ---
        StructField("Manufacturer_SAP_Code", StringType()),
        StructField("IsRollManufacturer", BooleanType()),
        # --- from silver_machines (LEFT JOIN Rectifieuse = Machine_Name) ---
        StructField("Machine_Global_Name", StringType()),
        StructField("RollMaxDiamCapability", DecimalType(8, 3)),
        StructField("RollMinDiamCapability", DecimalType(8, 3)),
        # --- from silver_cylinders (LEFT JOIN Numero_Cylindre = Numero_Cylindre) ---
        StructField("LifeDuration", DoubleType()),
        StructField("HasClaim", BooleanType()),
        StructField("Cylinder_IsActive", BooleanType()),
        StructField("SAPEquipmentNumber", StringType()),
        # --- calculated ---
        StructField("Wear_Per_Ton", DoubleType()),
        StructField("Remaining_Life_Pct", DoubleType()),
        StructField("Diameter_Within_Stand_Tolerance", BooleanType()),
    ])
    data = [
        # Row 1: F CYL1013 — normal, in tolerance
        ("F CYL1013", "AKERS CHINA",
         datetime(2024, 1, 16, 8, 0), datetime(2024, 1, 16, 10, 30),
         "36/2", "F3", 5823,
         396.0, 396.0, 395.5,
         0.5, 0, 0.0, 0.3, 0.3, 0.0,
         datetime(2024, 1, 16, 10, 30), "36/1",
         # mounts
         1500.0, 1420.5, datetime(2024, 1, 15), datetime(2024, 1, 19), 115,
         # stands
         Decimal("360.000"), Decimal("420.000"), "FOHRMS13", Decimal("500.000"),
         # manufacturers
         "SAP_AK", True,
         # machines
         "Rectifieuse 36/2", Decimal("750.000"), None,
         # cylinders
         5000.0, False, True, "EQ-1013",
         # calculated: Wear_Per_Ton = 0.5/1420.5, Remaining = (1-0.3/5000)*100
         0.5 / 1420.5, (1.0 - 0.3 / 5000.0) * 100.0, True),
        # Row 2: F CYL1014 — OUT of tolerance (350 < 360), TonCoilProduced=None
        ("F CYL1014", "VESUVIUS",
         datetime(2024, 2, 2, 9, 0), datetime(2024, 2, 2, 12, 0),
         "36/1", "F7", 5814,
         351.5, 351.2, 350.0,
         1.2, 0, 0.8, 0.5, 0.3, 0.2,
         datetime(2024, 2, 2, 12, 0), "36/0",
         # mounts (TonCoilProduced=None)
         2000.0, None, datetime(2024, 2, 1), None, None,
         # stands
         Decimal("360.000"), Decimal("420.000"), "FOHRMS17", Decimal("500.000"),
         # manufacturers
         "SAP_VE", True,
         # machines
         "Rectifieuse 36/1", Decimal("800.000"), None,
         # cylinders
         4500.0, True, True, "EQ-1014",
         # calculated: Wear_Per_Ton=None (div by None), Remaining=(1-0.5/4500)*100
         None, (1.0 - 0.5 / 4500.0) * 100.0, False),
        # Row 3: F CYL1015 — in tolerance, LifeDuration=None
        ("F CYL1015", "UNION ELECTRIC",
         datetime(2024, 3, 11, 7, 0), datetime(2024, 3, 11, 9, 45),
         "36/0", "F5", 5821,
         411.0, 410.8, 410.2,
         0.8, 0, 0.0, 0.6, 0.6, 0.0,
         datetime(2024, 3, 11, 9, 45), "36/2",
         # mounts
         1800.0, 1750.0, datetime(2024, 3, 10), datetime(2024, 3, 14), 108,
         # stands
         Decimal("360.000"), Decimal("420.000"), "FOHRMS15", Decimal("500.000"),
         # manufacturers
         "SAP_UE", True,
         # machines
         "Rectifieuse 36/0", Decimal("800.000"), None,
         # cylinders (LifeDuration=None, IsActive=False)
         None, False, False, "EQ-1015",
         # calculated: Wear_Per_Ton=0.8/1750, Remaining=None (LifeDuration=None)
         0.8 / 1750.0, None, True),
    ]
    return spark.createDataFrame(data, schema)


# ===================================================================
#  CONVENIENCE
# ===================================================================

def get_all_mocks(spark: SparkSession) -> dict[str, DataFrame]:
    """Return every mock DataFrame keyed by table name.

    >>> mocks = get_all_mocks(spark)
    >>> mocks["raw_stands"].show()
    """
    return {
        # Bronze
        "raw_stands":     get_raw_stands(spark),
        "raw_mounts":     get_raw_mounts(spark),
        "raw_manufacters": get_raw_manufacters(spark),
        "raw_machines":   get_raw_machines(spark),
        "raw_sapitems":   get_raw_sapitems(spark),
        "raw_profiles":   get_raw_profiles(spark),
        # Silver
        "silver_profiles_operations":  get_silver_profiles_operations(spark),
        "silver_profiles_rectification": get_silver_profiles_rectification(spark),
        "silver_stands":       get_silver_stands(spark),
        "silver_mounts":       get_silver_mounts(spark),
        "silver_manufacturers": get_silver_manufacturers(spark),
        "silver_machines":     get_silver_machines(spark),
        "silver_cylinders":    get_silver_cylinders(spark),
        "silver_operations_enriched": get_silver_operations_enriched(spark),
    }
