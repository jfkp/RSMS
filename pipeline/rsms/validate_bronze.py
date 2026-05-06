"""Bronze validation functions: match rates, cardinality, coherence, duplicate file detection."""

from pyspark.sql import functions as F
from rsms._spark import get_spark


def validate_bronze_match_rates(catalog):
    """A) Match rates: raw_profiles vs 5 bronze reference tables.

    Checks that every distinct key in raw_profiles finds a match in the
    corresponding reference table (sapitems, manufacters, machines, stands, mounts).

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')

    Returns:
        DataFrame with columns: relation, join_key, total_keys, matched, unmatched, match_pct
    """
    spark = get_spark()
    cat = catalog
    return spark.sql(f"""
    WITH profiles_distinct AS (
      SELECT DISTINCT Numero_Cylindre, Fabricant, Rectifieuse, Cage_Associee, Numero_Montage
      FROM {cat}.bronze.raw_profiles WHERE Numero_Cylindre IS NOT NULL
    ),
    rel_sapitems AS (
      SELECT '1. profiles \u2192 sapitems' AS relation, 'Numero_Cylindre = BusinessItemIdentifier' AS join_key,
        COUNT(DISTINCT p.Numero_Cylindre) AS total_keys,
        COUNT(DISTINCT CASE WHEN s.BusinessItemIdentifier IS NOT NULL THEN p.Numero_Cylindre END) AS matched,
        COUNT(DISTINCT CASE WHEN s.BusinessItemIdentifier IS NULL THEN p.Numero_Cylindre END) AS unmatched
      FROM profiles_distinct p LEFT JOIN {cat}.bronze.raw_sapitems s ON p.Numero_Cylindre = s.BusinessItemIdentifier
    ),
    rel_manufacters AS (
      SELECT '2. profiles \u2192 manufacters' AS relation, 'Fabricant = GlobalDisplayText' AS join_key,
        COUNT(DISTINCT p.Fabricant) AS total_keys,
        COUNT(DISTINCT CASE WHEN m.GlobalDisplayText IS NOT NULL THEN p.Fabricant END) AS matched,
        COUNT(DISTINCT CASE WHEN m.GlobalDisplayText IS NULL THEN p.Fabricant END) AS unmatched
      FROM profiles_distinct p LEFT JOIN {cat}.bronze.raw_manufacters m ON p.Fabricant = m.GlobalDisplayText
    ),
    rel_machines AS (
      SELECT '3. profiles \u2192 machines' AS relation, 'Rectifieuse = LocalDisplayText' AS join_key,
        COUNT(DISTINCT p.Rectifieuse) AS total_keys,
        COUNT(DISTINCT CASE WHEN mc.LocalDisplayText IS NOT NULL THEN p.Rectifieuse END) AS matched,
        COUNT(DISTINCT CASE WHEN mc.LocalDisplayText IS NULL THEN p.Rectifieuse END) AS unmatched
      FROM profiles_distinct p LEFT JOIN {cat}.bronze.raw_machines mc ON p.Rectifieuse = mc.LocalDisplayText
    ),
    rel_stands AS (
      SELECT '4. profiles \u2192 stands' AS relation, 'Cage_Associee = LocalDisplayText' AS join_key,
        COUNT(DISTINCT p.Cage_Associee) AS total_keys,
        COUNT(DISTINCT CASE WHEN st.LocalDisplayText IS NOT NULL THEN p.Cage_Associee END) AS matched,
        COUNT(DISTINCT CASE WHEN st.LocalDisplayText IS NULL THEN p.Cage_Associee END) AS unmatched
      FROM profiles_distinct p LEFT JOIN {cat}.bronze.raw_stands st ON p.Cage_Associee = st.LocalDisplayText
    ),
    rel_mounts AS (
      SELECT '5. profiles \u2192 mounts' AS relation, 'Numero_Montage = Id' AS join_key,
        COUNT(DISTINCT p.Numero_Montage) AS total_keys,
        COUNT(DISTINCT CASE WHEN mt.Id IS NOT NULL THEN p.Numero_Montage END) AS matched,
        COUNT(DISTINCT CASE WHEN mt.Id IS NULL THEN p.Numero_Montage END) AS unmatched
      FROM profiles_distinct p LEFT JOIN {cat}.bronze.raw_mounts mt ON p.Numero_Montage = mt.Id
    )
    SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) AS match_pct FROM rel_sapitems
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM rel_manufacters
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM rel_machines
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM rel_stands
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM rel_mounts
    ORDER BY relation
    """)


def validate_bronze_cardinality(catalog):
    """B) Cardinality: key uniqueness in each bronze table.

    Checks whether join keys are unique (1:1) or have duplicates (1:N).

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')

    Returns:
        DataFrame with columns: table_name, column_name, total_rows, distinct_keys, status
    """
    spark = get_spark()
    cat = catalog
    return spark.sql(f"""
    WITH sapitems_pk AS (
      SELECT 'raw_sapitems' AS table_name, 'BusinessItemIdentifier' AS column_name,
        COUNT(*) AS total_rows, COUNT(DISTINCT BusinessItemIdentifier) AS distinct_keys
      FROM {cat}.bronze.raw_sapitems
    ),
    manufacters_pk AS (
      SELECT 'raw_manufacters', 'GlobalDisplayText', COUNT(*), COUNT(DISTINCT GlobalDisplayText)
      FROM {cat}.bronze.raw_manufacters
    ),
    machines_pk AS (
      SELECT 'raw_machines', 'LocalDisplayText', COUNT(*), COUNT(DISTINCT LocalDisplayText)
      FROM {cat}.bronze.raw_machines
    ),
    stands_pk AS (
      SELECT 'raw_stands', 'LocalDisplayText', COUNT(*), COUNT(DISTINCT LocalDisplayText)
      FROM {cat}.bronze.raw_stands
    ),
    mounts_pk AS (
      SELECT 'raw_mounts', 'Id', COUNT(*), COUNT(DISTINCT Id)
      FROM {cat}.bronze.raw_mounts
    ),
    profiles_cyl AS (
      SELECT 'raw_profiles', 'Numero_Cylindre', COUNT(*), COUNT(DISTINCT Numero_Cylindre)
      FROM {cat}.bronze.raw_profiles WHERE Numero_Cylindre IS NOT NULL
    ),
    profiles_mtg AS (
      SELECT 'raw_profiles', 'Numero_Montage', COUNT(*), COUNT(DISTINCT Numero_Montage)
      FROM {cat}.bronze.raw_profiles WHERE Numero_Montage IS NOT NULL
    )
    SELECT table_name, column_name, total_rows, distinct_keys,
      CASE WHEN total_rows = distinct_keys THEN 'UNIQUE (1:1)' ELSE 'DOUBLONS (1:N)' END AS status
    FROM (
      SELECT * FROM sapitems_pk UNION ALL SELECT * FROM manufacters_pk UNION ALL SELECT * FROM machines_pk
      UNION ALL SELECT * FROM stands_pk UNION ALL SELECT * FROM mounts_pk
      UNION ALL SELECT * FROM profiles_cyl UNION ALL SELECT * FROM profiles_mtg
    ) ORDER BY table_name, column_name
    """)


def validate_bronze_coherence(catalog):
    """C) Manufacturer coherence: direct path vs indirect path (via sapitems).

    Verifies that the manufacturer assigned directly in raw_profiles (Fabricant)
    matches the one resolved indirectly via raw_sapitems.ManufacturerId.

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')

    Returns:
        Tuple (df_detail, df_summary):
        - df_detail: per-cylinder coherence status
        - df_summary: aggregated match rate (for audit_match_rates)
    """
    spark = get_spark()
    cat = catalog
    df_detail = spark.sql(f"""
    SELECT DISTINCT
      p.Numero_Cylindre,
      p.Fabricant AS fabricant_direct,
      m_direct.Id AS manufact_id_direct,
      s.ManufacturerId AS manufact_id_sapitems,
      m_indirect.GlobalDisplayText AS fabricant_via_sapitems,
      CASE WHEN m_direct.Id = s.ManufacturerId THEN 'COHERENT' ELSE 'INCOHERENT' END AS status
    FROM {cat}.bronze.raw_profiles p
    LEFT JOIN {cat}.bronze.raw_manufacters m_direct ON p.Fabricant = m_direct.GlobalDisplayText
    LEFT JOIN {cat}.bronze.raw_sapitems s ON p.Numero_Cylindre = s.BusinessItemIdentifier
    LEFT JOIN {cat}.bronze.raw_manufacters m_indirect ON s.ManufacturerId = m_indirect.Id
    WHERE p.Numero_Cylindre IS NOT NULL
    """)

    df_summary = df_detail.agg(
        F.lit('coherence_fabricant').alias('relation'),
        F.lit('direct vs indirect (sapitems)').alias('join_key'),
        F.countDistinct('Numero_Cylindre').alias('total_keys'),
        F.sum(F.when(F.col('status') == 'COHERENT', 1).otherwise(0)).alias('matched'),
        F.sum(F.when(F.col('status') != 'COHERENT', 1).otherwise(0)).alias('unmatched')
    ).withColumn(
        'match_pct',
        F.when(F.col('total_keys') > 0,
               F.round(F.col('matched') * 100.0 / F.col('total_keys'), 1)
        ).otherwise(F.lit(None))
    )

    return df_detail, df_summary


def validate_bronze_duplicate_files(catalog):
    """D) Detection de fichiers charges en double dans raw_profiles.

    Detecte si le meme fichier source a ete charge plusieurs fois dans le bronze,
    en comparant le nombre de lignes par _source_filename. Un fichier charge N fois
    aura N fois plus de lignes que sa taille reelle.

    Emet un WARNING si des doublons sont detectes.

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')

    Returns:
        Tuple (df_duplicates, has_duplicates):
        - df_duplicates: DataFrame avec colonnes: _source_filename, total_rows, distinct_rows, nb_chargements, status
        - has_duplicates: Boolean, True si au moins un fichier est charge en double
    """
    spark = get_spark()
    cat = catalog

    df_duplicates = spark.sql(f"""
    WITH file_stats AS (
      SELECT
        _source_filename,
        COUNT(*) AS total_rows,
        COUNT(DISTINCT
          CONCAT_WS('|',
            COALESCE(CAST(Profil_Apres_Rectification__Index AS STRING), ''),
            COALESCE(CAST(Profil_Apres_Rectification_Position_Cylindre_mm AS STRING), ''),
            COALESCE(CAST(Profil_Apres_Rectification__Rectification AS STRING), ''),
            COALESCE(CAST(Profil_Avant_Rectification__Index AS STRING), ''),
            COALESCE(CAST(Profil_Avant_Rectification_Position_Cylindre_mm AS STRING), '')
          )
        ) AS distinct_rows
      FROM {cat}.bronze.raw_profiles
      GROUP BY _source_filename
    )
    SELECT
      _source_filename,
      total_rows,
      distinct_rows,
      CASE WHEN distinct_rows > 0 THEN ROUND(total_rows * 1.0 / distinct_rows, 0) ELSE 0 END AS nb_chargements,
      CASE
        WHEN total_rows > distinct_rows THEN 'WARNING: FICHIER CHARGE EN DOUBLE'
        ELSE 'OK'
      END AS status
    FROM file_stats
    ORDER BY nb_chargements DESC, _source_filename
    """)

    # Emettre un warning si des doublons sont detectes
    has_duplicates = df_duplicates.filter(F.col("status") != "OK").count() > 0

    if has_duplicates:
        print("\n\u26a0\ufe0f  WARNING: Fichier(s) charge(s) en double dans raw_profiles!")
        print("  Le MERGE au silver protege contre les doublons downstream,")
        print("  mais le bronze contient des donnees redondantes.")
        df_duplicates.filter(F.col("status") != "OK").show(truncate=False)
    else:
        print("\u2713 Aucun fichier charge en double dans raw_profiles.")

    return df_duplicates, has_duplicates
