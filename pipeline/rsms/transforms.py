"""Silver and Gold transformation functions."""

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from rsms._spark import get_spark
from rsms.utils import remove_Dups, handle_NULLs


def _dedup_by_key(df, partition_col, order_cols):
    """Deduplique un DataFrame en gardant la ligne la plus recente par cle metier.

    Utilise ROW_NUMBER() OVER (PARTITION BY partition_col ORDER BY order_cols DESC)
    et ne garde que rank = 1.

    Args:
        df: DataFrame source
        partition_col: Colonne de cle metier (ex: 'Numero_Cylindre')
        order_cols: Liste de colonnes pour le tri DESC (ex: ['DateLastModification', 'Id'])

    Returns:
        DataFrame deduplique (1 ligne par cle metier)
    """
    window_spec = Window.partitionBy(partition_col).orderBy(
        *[F.col(c).desc() for c in order_cols]
    )
    return (df
        .withColumn("_rn", F.row_number().over(window_spec))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def transform_stands(df):
    """Silver transformations for stands reference table."""
    df = remove_Dups(df)
    fill_cols = [c for c in df.columns if c != "Id"]
    df = handle_NULLs(df, fill_cols)
    df = (df
        .withColumnRenamed("LocalDisplayText", "Stand_Name")
        .withColumnRenamed("GlobalDisplayText", "Stand_Global_Name")
        .withColumnRenamed("BusinessId", "Stand_Business_Id")
        .withColumnRenamed("SAPCode", "Stand_SAP_Code")
    )
    # Dedup sur cle metier : 1 ligne par Stand_Name (garde le plus recent Id)
    df = _dedup_by_key(df, "Stand_Name", ["Id"])
    return df


def transform_mounts(df):
    """Silver transformations for mounts reference table."""
    df = remove_Dups(df)
    fill_cols = [c for c, t in df.dtypes if t != "timestamp" and c != "Id"]
    df = handle_NULLs(df, fill_cols)
    df = (df
        .withColumn("TonCoilToProduce", F.col("TonCoilToProduce").cast("double"))
        .withColumn("TonCoilProduced", F.col("TonCoilProduced").cast("double"))
    )
    # Mounts : Id est deja la cle metier, pas de dedup supplementaire necessaire
    return df


def transform_manufacturers(df):
    """Silver transformations for manufacturers reference table."""
    df = remove_Dups(df)
    fill_cols = [c for c, t in df.dtypes if t != "timestamp" and c != "Id"]
    df = handle_NULLs(df, fill_cols)
    df = (df
        .withColumnRenamed("LocalDisplayText", "Manufacturer_Name")
        .withColumnRenamed("GlobalDisplayText", "Manufacturer_Global_Name")
        .withColumnRenamed("SAPCode", "Manufacturer_SAP_Code")
    )
    # Dedup sur cle metier : 1 ligne par Manufacturer_Global_Name (garde le plus recent Id)
    df = _dedup_by_key(df, "Manufacturer_Global_Name", ["Id"])
    return df


def transform_machines(df):
    """Silver transformations for machines reference table."""
    df = remove_Dups(df)
    fill_cols = [c for c in df.columns if c != "Id"]
    df = handle_NULLs(df, fill_cols)
    df = (df
        .withColumnRenamed("LocalDisplayText", "Machine_Name")
        .withColumnRenamed("GlobalDisplayText", "Machine_Global_Name")
        .withColumnRenamed("SAPCode", "Machine_SAP_Code")
    )
    # Dedup sur cle metier : 1 ligne par Machine_Name (garde le plus recent Id)
    df = _dedup_by_key(df, "Machine_Name", ["Id"])
    return df


def transform_cylinders(df):
    """Silver transformations for cylinders (SAP items) reference table."""
    df = remove_Dups(df)
    fill_cols = [c for c, t in df.dtypes if t != "timestamp" and c != "Id"]
    df = handle_NULLs(df, fill_cols)
    df = (df
        .withColumn("LifeDuration", F.col("LifeDuration").cast("double"))
        .withColumn("InitalPrice", F.col("InitalPrice").cast("double"))
        .withColumn("SAPMinimeterValue", F.col("SAPMinimeterValue").cast("double"))
        .withColumnRenamed("BusinessItemIdentifier", "Numero_Cylindre")
    )
    # Dedup sur cle metier : 1 ligne par Numero_Cylindre
    # Priorite : DateLastModification la plus recente, puis Id le plus eleve
    df = _dedup_by_key(df, "Numero_Cylindre", ["DateLastModification", "Id"])
    return df


def make_transform_enriched(catalog):
    """Factory: returns a transform function for the enriched operations table.

    The returned function reads the latest silver reference tables and joins
    them with the incoming batch of silver_profiles_operations.

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')

    Returns:
        Callable(DataFrame) -> DataFrame
    """
    spark = get_spark()
    cat = catalog

    def _transform(batch_df):
        # Read latest reference tables as batch
        df_mounts = spark.read.table(f"{cat}.silver.silver_mounts")
        df_stands = spark.read.table(f"{cat}.silver.silver_stands")
        df_manuf = spark.read.table(f"{cat}.silver.silver_manufacturers")
        df_machines = spark.read.table(f"{cat}.silver.silver_machines")
        df_cylinders = spark.read.table(f"{cat}.silver.silver_cylinders")

        # Select relevant columns from each reference table
        df_mounts_sel = df_mounts.select(
            F.col("Id").alias("Mount_Id"),
            "RealStartDate", "RealEndDate",
            "PlannedCadency", "RealCadency",
            "TonCoilToProduce", "TonCoilProduced",
            "NbFurnaces", "IsRealized"
        )
        df_stands_sel = df_stands.select(
            "Stand_Name", "Stand_Business_Id",
            "MinDiameterWorkingRollTop", "MaxDiameterWorkingRollTop",
            "MinDiameterWorkingRollBottom", "MaxDiameterWorkingRollBottom",
            "MaxDiffDiamWorkingRoll",
            "PassLineTheorical", "PassLineToleranceMin", "PassLineToleranceMax",
            "StandCategoryId", "Reversible"
        )
        df_manuf_sel = df_manuf.select(
            "Manufacturer_Global_Name", "Manufacturer_SAP_Code",
            "IsRollManufacturer", "IsBearingManufacturer",
            "IsGrindWheelManufacturer", "IsChockManufacturer"
        )
        df_machines_sel = df_machines.select(
            "Machine_Name", "Machine_Global_Name",
            "RollMaxDiamCapability", "RollMinDiamCapability",
            "RollMaxLengthCapability", "RollMinLengthCapability",
            "IsActive"
        ).withColumnRenamed("IsActive", "Machine_IsActive")
        df_cylinders_sel = df_cylinders.select(
            "Numero_Cylindre", "LifeDuration",
            "SAPEquipmentNumber", "SAPMaterialNumber", "SAPSerialNumber",
            "ManufacturerId",
            F.col("IsActive").alias("Cylinder_IsActive"), "HasClaim"
        ).withColumnRenamed("Numero_Cylindre", "Cyl_Numero_Cylindre")

        # Build enriched table with left joins
        df_enriched = (batch_df
            .join(df_mounts_sel, batch_df.Numero_Montage == df_mounts_sel.Mount_Id, "left")
            .drop("Mount_Id")
            .join(df_stands_sel, batch_df.Cage_Associee == df_stands_sel.Stand_Name, "left")
            .drop("Stand_Name")
            .join(df_manuf_sel, batch_df.Fabricant == df_manuf_sel.Manufacturer_Global_Name, "left")
            .drop("Manufacturer_Global_Name")
            .join(df_machines_sel, batch_df.Rectifieuse == df_machines_sel.Machine_Name, "left")
            .drop("Machine_Name")
            .join(df_cylinders_sel, batch_df.Numero_Cylindre == df_cylinders_sel.Cyl_Numero_Cylindre, "left")
            .drop("Cyl_Numero_Cylindre")
        )

        # Add computed columns
        # Remaining_Life_Pct: cumulative rectification per cylinder (chronological)
        # NOTE: Correct when batch contains full cylinder history (trigger availableNow
        #       after checkpoint cleanup). For incremental, a post-MERGE recalc is needed.
        w_cumul = Window.partitionBy("Numero_Cylindre").orderBy("Date_Debut_Operation")

        df_enriched = (df_enriched
            .withColumn("Wear_Per_Ton",
                F.when(F.col("TonCoilProduced") > 0,
                       F.round(F.col("Usure_Totale") / F.col("TonCoilProduced"), 6)))
            .withColumn("_cumul_rectification",
                F.sum("Rectification_Totale").over(w_cumul))
            .withColumn("Remaining_Life_Pct",
                F.when((F.col("LifeDuration").isNotNull()) & (F.col("LifeDuration") > 0),
                       F.round((1 - F.col("_cumul_rectification") / F.col("LifeDuration")) * 100, 2)))
            .drop("_cumul_rectification")
            .withColumn("Diameter_Within_Stand_Tolerance",
                F.when(
                    F.col("MinDiameterWorkingRollTop").isNotNull() & F.col("MaxDiameterWorkingRollTop").isNotNull(),
                    (F.col("Diametre_Centre_Apres_Operation") >= F.col("MinDiameterWorkingRollTop").cast("double"))
                    & (F.col("Diametre_Centre_Apres_Operation") <= F.col("MaxDiameterWorkingRollTop").cast("double"))
                ))
        )
        return df_enriched

    return _transform


# =============================================================================
# GOLD TRANSFORM FUNCTIONS — Schema en etoile (dimensions + faits)
# =============================================================================

def transform_dim_date(batch_df):
    """Extrait les dates distinctes des 3 colonnes timestamp et calcule les composantes.

    Returns:
        DataFrame avec: date_id (YYYYMMDD), date_complete, annee, mois, jour,
        trimestre, jour_semaine, semaine.
    """
    return (
        batch_df.select(F.to_date("Date_Debut_Operation").alias("date_complete"))
        .union(batch_df.select(F.to_date("Date_Fin_Operation")))
        .union(batch_df.select(F.to_date("Date_Profil_Apres_Rectification")))
        .filter(F.col("date_complete").isNotNull())
        .distinct()
        .withColumn("date_id",
            F.year("date_complete") * 10000 + F.month("date_complete") * 100 + F.dayofmonth("date_complete"))
        .withColumn("annee", F.year("date_complete"))
        .withColumn("mois", F.month("date_complete"))
        .withColumn("jour", F.dayofmonth("date_complete"))
        .withColumn("trimestre", F.quarter("date_complete"))
        .withColumn("jour_semaine", F.dayofweek("date_complete"))
        .withColumn("semaine", F.weekofyear("date_complete"))
    )


def transform_dim_time(batch_df):
    """Extrait les triplets (heure, minute, seconde) distincts des 3 colonnes timestamp.

    Returns:
        DataFrame avec: time_id (secondes depuis minuit), heure, minute, seconde.
    """
    return (
        batch_df.select(
            F.hour("Date_Debut_Operation").alias("heure"),
            F.minute("Date_Debut_Operation").alias("minute"),
            F.second("Date_Debut_Operation").alias("seconde")
        )
        .union(batch_df.select(
            F.hour("Date_Fin_Operation"),
            F.minute("Date_Fin_Operation"),
            F.second("Date_Fin_Operation")
        ))
        .union(batch_df.select(
            F.hour("Date_Profil_Apres_Rectification"),
            F.minute("Date_Profil_Apres_Rectification"),
            F.second("Date_Profil_Apres_Rectification")
        ))
        .filter(F.col("heure").isNotNull())
        .distinct()
        .withColumn("time_id", F.col("heure") * 3600 + F.col("minute") * 60 + F.col("seconde"))
    )


def make_transform_fact_operations(catalog, target_schema="gold"):
    """Factory: retourne une fonction de transformation pour fact_profiles_operations.

    Joint le micro-batch aux dimensions dim_date + dim_time (broadcast)
    via 6 LEFT JOINs (3 date + 3 temps), et selectionne colonnes metier + FK.

    Args:
        catalog: Nom Unity Catalog (ex: 'fe_med_prd')
        target_schema: Schema des dimensions (defaut: 'gold')

    Returns:
        Callable(DataFrame) -> DataFrame
    """
    def _transform(batch_df):
        spark = get_spark()
        dim_date = spark.table(f"{catalog}.{target_schema}.dim_date")
        dim_time = spark.table(f"{catalog}.{target_schema}.dim_time")

        return (
            batch_df.alias("o")
            .join(F.broadcast(dim_date).alias("d1"),
                  F.to_date(F.col("o.Date_Debut_Operation")) == F.col("d1.date_complete"), "left")
            .join(F.broadcast(dim_date).alias("d2"),
                  F.to_date(F.col("o.Date_Fin_Operation")) == F.col("d2.date_complete"), "left")
            .join(F.broadcast(dim_date).alias("d3"),
                  F.to_date(F.col("o.Date_Profil_Apres_Rectification")) == F.col("d3.date_complete"), "left")
            .join(F.broadcast(dim_time).alias("t1"),
                  (F.hour(F.col("o.Date_Debut_Operation")) == F.col("t1.heure")) &
                  (F.minute(F.col("o.Date_Debut_Operation")) == F.col("t1.minute")) &
                  (F.second(F.col("o.Date_Debut_Operation")) == F.col("t1.seconde")), "left")
            .join(F.broadcast(dim_time).alias("t2"),
                  (F.hour(F.col("o.Date_Fin_Operation")) == F.col("t2.heure")) &
                  (F.minute(F.col("o.Date_Fin_Operation")) == F.col("t2.minute")) &
                  (F.second(F.col("o.Date_Fin_Operation")) == F.col("t2.seconde")), "left")
            .join(F.broadcast(dim_time).alias("t3"),
                  (F.hour(F.col("o.Date_Profil_Apres_Rectification")) == F.col("t3.heure")) &
                  (F.minute(F.col("o.Date_Profil_Apres_Rectification")) == F.col("t3.minute")) &
                  (F.second(F.col("o.Date_Profil_Apres_Rectification")) == F.col("t3.seconde")), "left")
            .select(
                F.col("o.Numero_Cylindre"), F.col("o.Fabricant"), F.col("o.Rectifieuse"),
                F.col("o.Cage_Associee"), F.col("o.Numero_Montage"),
                F.col("o.Diametre_Centre_Rectification_Precedente"),
                F.col("o.Diametre_Centre_Avant_Operation"),
                F.col("o.Diametre_Centre_Apres_Operation"),
                F.col("o.Usure_Totale"), F.col("o.Usure_Normale"), F.col("o.Usure_Anormale"),
                F.col("o.Rectification_Totale"), F.col("o.Rectification_Normale"),
                F.col("o.Rectification_Anormale"), F.col("o.Rectifieuse_Precedente"),
                F.col("d1.date_id").alias("date_debut_id"),
                F.col("d2.date_id").alias("date_fin_id"),
                F.col("d3.date_id").alias("date_profil_apres_rect_id"),
                F.col("t1.time_id").alias("time_debut_id"),
                F.col("t2.time_id").alias("time_fin_id"),
                F.col("t3.time_id").alias("time_profil_apres_rect_id"),
            )
        )

    return _transform


def transform_fact_rectification(batch_df):
    """Selection des colonnes profil de rectification (pass-through)."""
    return batch_df.select(
        "Numero_Cylindre", "Numero_Montage",
        "Profil_Apres_Rectification__Index",
        "Profil_Apres_Rectification_Position_Cylindre_mm",
        "Profil_Apres_Rectification__Rectification",
        "Profil_Apres_Rectification__Deviation",
        "Profil_Avant_Rectification__Index",
        "Profil_Avant_Rectification_Position_Cylindre_mm",
        "Profil_Avant_Rectification__Rectification",
        "Profil_Avant_Rectification__Deviation",
    )
