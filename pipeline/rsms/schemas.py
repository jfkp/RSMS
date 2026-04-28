"""PySpark StructType schema definitions for all RSMS tables."""

from pyspark.sql.types import *

from pyspark.sql.types import *

def get_stand_schema():
    return StructType([
        StructField("Id", IntegerType(), False),
        StructField("LocalDisplayText", StringType(), False),
        StructField("MinDiameterWorkingRollTop", DecimalType(8, 3), True),
        StructField("PassLineToleranceMin", DecimalType(8, 3), True),
        StructField("MaxDiameterWorkingRollTop", DecimalType(8, 3), True),
        StructField("IsActive", BooleanType(), False),
        StructField("MaxDiffDiamBackupRoll", DecimalType(8, 3), True),
        StructField("MaxDiffDiamIntermediaryRoll", DecimalType(8, 3), True),
        StructField("MaxDiffDiamWorkingRoll", DecimalType(8, 3), True),
        StructField("SAPCode", StringType(), False),
        StructField("GlobalDisplayText", StringType(), False),
        StructField("BusinessId", StringType(), False),
        StructField("PassLineToleranceMax", DecimalType(8, 3), True),
        StructField("PassLineADim", DecimalType(8, 3), True),
        StructField("PassLineTheorical", DecimalType(8, 3), True),
        StructField("MaxDiamBottomRolls", DecimalType(8, 3), True),
        StructField("StandCategoryId", IntegerType(), False),
        StructField("MinDiameterBackupRollTop", DecimalType(8, 3), True),
        StructField("MinDiameterIntermediaryRollTop", DecimalType(8, 3), True),
        StructField("MaxDiameterBackupRollTop", DecimalType(8, 3), True),
        StructField("MaxDiameterIntermediaryRollTop", DecimalType(8, 3), True),
        StructField("TypeOfShim", BooleanType(), False),
        StructField("ShimRuleId", IntegerType(), True),
        StructField("Reversible", BooleanType(), False),
        StructField("MinDiameterWorkingRollBottom", DecimalType(8, 3), True),
        StructField("MaxDiameterWorkingRollBottom", DecimalType(8, 3), True),
        StructField("MinDiameterBackupRollBottom", DecimalType(8, 3), True),
        StructField("MinDiameterIntermediaryRollBottom", DecimalType(8, 3), True),
        StructField("MaxDiameterBackupRollBottom", DecimalType(8, 3), True),
        StructField("MaxDiameterIntermediaryRollBottom", DecimalType(8, 3), True),
        StructField("MinDiamBottomRolls", DecimalType(8, 3), True),
        StructField("MinWRDiameterBackupChanging", DecimalType(8, 3), True),
        StructField("StandTypeId", IntegerType(), False)
    ])


def get_mount_schema():
    return StructType([
        StructField("Id", IntegerType(), False),
        StructField("DateOfCreation", TimestampType(), False),
        StructField("RealEndDate", TimestampType(), True),
        StructField("RealStartDate", TimestampType(), True),
        StructField("PlannedEndDateOfMount", TimestampType(), True),
        StructField("PlannedStartDateOfMount", TimestampType(), True),
        StructField("IsValidated", BooleanType(), True),
        StructField("TonCoilToProduce", DecimalType(12, 2), False),
        StructField("NbFurnaces", IntegerType(), True),
        StructField("PlannedCadency", IntegerType(), True),
        StructField("Guidelines", StringType(), True),
        StructField("RealCadency", IntegerType(), True),
        StructField("TonCoilProduced", DecimalType(12, 2), True),
        StructField("NumLastCoil", StringType(), True),
        StructField("ProductionId", IntegerType(), False),
        StructField("Mount_Parent_Id", IntegerType(), True),
        StructField("IsRealized", BooleanType(), False)
    ])


def get_manufacturer_schema():
    return StructType([
        StructField("Id", IntegerType(), False),
        StructField("LocalDisplayText", StringType(), False),
        StructField("SAPCode", StringType(), True),
        StructField("GlobalDisplayText", StringType(), False),
        StructField("IsRollManufacturer", BooleanType(), False),
        StructField("IsBearingManufacturer", BooleanType(), False),
        StructField("IsGrindWheelManufacturer", BooleanType(), False),
        StructField("IsChockManufacturer", BooleanType(), False),
        StructField("StartDateOfValidity", TimestampType(), True),
        StructField("EndDateOfValidity", TimestampType(), True),
        StructField("IsMachineManufacturer", BooleanType(), False)
    ])


def get_machine_schema():
    return StructType([
        StructField("Id", IntegerType(), False),
        StructField("AllRollsAccepted", BooleanType(), False),
        StructField("LocalDisplayText", StringType(), False),
        StructField("IsBusy", BooleanType(), False),
        StructField("RollMaxDiamCapability", DecimalType(8, 3), True),
        StructField("RollMaxLengthCapability", DecimalType(7, 2), True),
        StructField("WheelMaxExtDiamCapability", DecimalType(8, 3), True),
        StructField("WheelMaxIntDiamCapability", DecimalType(8, 3), True),
        StructField("WheelMaxWidthCapability", DecimalType(7, 2), True),
        StructField("IsActive", BooleanType(), False),
        StructField("GlobalDisplayText", StringType(), False),
        StructField("SAPCode", StringType(), False),
        StructField("OperationTypeId", IntegerType(), True),
        StructField("RollMinDiamCapability", DecimalType(8, 3), True),
        StructField("RollMinLengthCapability", DecimalType(7, 2), True),
        StructField("WheelMinExtDiamCapability", DecimalType(8, 3), True),
        StructField("WheelMinIntDiamCapability", DecimalType(8, 3), True),
        StructField("WheelMinWidthCapability", DecimalType(7, 2), True),
        StructField("InitSideMeasurement", BooleanType(), True),
        StructField("AutomaticCommunication", BooleanType(), True),
        StructField("SerialNumber", StringType(), True),
        StructField("ManufacturerId", IntegerType(), False)
    ])


def get_Sapitem_schema():
    return StructType([
        StructField("DateReception", TimestampType(), False),
        StructField("ApprovedBy", IntegerType(), True),
        StructField("InitalPrice", DecimalType(9, 2), False),
        StructField("SAPMaterialNumber", StringType(), True),
        StructField("SAPPurchaseOrder", StringType(), True),
        StructField("LocalLabelMaterialNumber", StringType(), False),
        StructField("DatePurchase", TimestampType(), True),
        StructField("DateDeliveryPlanned", TimestampType(), True),
        StructField("DateLastModification", TimestampType(), True),
        StructField("SupplierItemIdentifier", StringType(), False),
        StructField("PurchasingReference", StringType(), False),
        StructField("SAPEquipmentNumber", StringType(), False),
        StructField("SAPMinimeterValue", DecimalType(8, 3), True),
        StructField("Id", IntegerType(), False),
        StructField("LifeDuration", DecimalType(9, 1), True),
        StructField("GlobalLabelMaterialNumber", StringType(), False),
        StructField("OldIdentifier", StringType(), True),
        StructField("ItemCategoryId", IntegerType(), False),
        StructField("RollShopId", IntegerType(), False),
        StructField("LocationId", IntegerType(), True),
        StructField("SetId", IntegerType(), True),
        StructField("SAPSerialNumber", StringType(), True),
        StructField("Drawing", StringType(), True),
        StructField("DrawingRevision", StringType(), True),
        StructField("SAPCodeItemFamily", StringType(), True),
        StructField("ManufacturerId", IntegerType(), False),
        StructField("BusinessItemIdentifier", StringType(), False),
        StructField("HasClaim", BooleanType(), False),
        StructField("IsActive", BooleanType(), False)
    ])


def get_cylinder_operation_schema():
    return StructType([
        StructField("Numéro_Cylindre", StringType(), True),
        StructField("Fabricant", StringType(), True),
        StructField("Date_Début_Opération", TimestampType(), True),
        StructField("Date_Fin_Opération", TimestampType(), True),
        StructField("Rectifieuse", StringType(), True),
        StructField("Cage_Associée", StringType(), True),
        StructField("Numéro_Montage", StringType(), True),
        StructField("Diamètre_Centre_Rectification_Précédente", DoubleType(), True),
        StructField("Diamètre_Centre_Avant_Opération", DoubleType(), True),
        StructField("Diamètre_Centre_Après_Opération", DoubleType(), True),
        StructField("Usure_Totale", DoubleType(), True),
        StructField("Usure_Normale", DoubleType(), True),
        StructField("Usure_Anormale", DoubleType(), True),
        StructField("Rectification_Totale", DoubleType(), True),
        StructField("Rectification_Normale", DoubleType(), True),
        StructField("Rectification_Anormale", DoubleType(), True),
        StructField("Date_Profil_Après_Rectification", TimestampType(), True),
        StructField("Profil_Après_Rectification_Index", IntegerType(), True),
        StructField("Profil_Après_Rectification_Position_Cylindre_(mm)", DoubleType(), True),
        StructField("Profil_Après_Rectification_Rectification", DoubleType(), True),
        StructField("Profil_Après_Rectification_Déviation", DoubleType(), True),
        StructField("Date_Profil_Avant_Rectification", TimestampType(), True),
        StructField("Profil_Avant_Rectification_Index", IntegerType(), True),
        StructField("Profil_Avant_Rectification_Position_Cylindre_(mm)", DoubleType(), True),
        StructField("Profil_Avant_Rectification_Rectification", DoubleType(), True),
        StructField("Profil_Avant_Rectification_Déviation", DoubleType(), True),
        StructField("Rectifieuse_Précédente", StringType(), True)
    ])
