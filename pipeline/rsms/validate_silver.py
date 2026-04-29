"""Silver validation functions: match rates, cardinality, relationships, enrichment."""

from rsms._spark import get_spark


def validate_silver_match_rates(catalog):
    """A) Match rates: silver_profiles_operations vs 5 reference tables.

    Checks that every distinct key in operations finds a match in the
    corresponding reference table (cylinders, manufacturers, machines, stands, mounts).

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')

    Returns:
        DataFrame with columns: relation, join_key, total_keys, matched, unmatched, match_pct
    """
    spark = get_spark()
    cat = catalog
    return spark.sql(f"""
    WITH ops AS (
      SELECT DISTINCT Numero_Cylindre, Fabricant, Rectifieuse, Cage_Associee, Numero_Montage
      FROM {cat}.silver.silver_profiles_operations WHERE Numero_Cylindre IS NOT NULL
    ),
    rel_cyl AS (
      SELECT '1. ops \u2192 cylinders' AS relation, 'Numero_Cylindre = Numero_Cylindre' AS join_key,
        COUNT(DISTINCT o.Numero_Cylindre) AS total_keys,
        COUNT(DISTINCT CASE WHEN c.Numero_Cylindre IS NOT NULL THEN o.Numero_Cylindre END) AS matched,
        COUNT(DISTINCT CASE WHEN c.Numero_Cylindre IS NULL THEN o.Numero_Cylindre END) AS unmatched
      FROM ops o LEFT JOIN {cat}.silver.silver_cylinders c ON o.Numero_Cylindre = c.Numero_Cylindre
    ),
    rel_manuf AS (
      SELECT '2. ops \u2192 manufacturers' AS relation, 'Fabricant = Manufacturer_Global_Name' AS join_key,
        COUNT(DISTINCT o.Fabricant) AS total_keys,
        COUNT(DISTINCT CASE WHEN m.Manufacturer_Global_Name IS NOT NULL THEN o.Fabricant END) AS matched,
        COUNT(DISTINCT CASE WHEN m.Manufacturer_Global_Name IS NULL THEN o.Fabricant END) AS unmatched
      FROM ops o LEFT JOIN {cat}.silver.silver_manufacturers m ON o.Fabricant = m.Manufacturer_Global_Name
    ),
    rel_mach AS (
      SELECT '3. ops \u2192 machines' AS relation, 'Rectifieuse = Machine_Name' AS join_key,
        COUNT(DISTINCT o.Rectifieuse) AS total_keys,
        COUNT(DISTINCT CASE WHEN mc.Machine_Name IS NOT NULL THEN o.Rectifieuse END) AS matched,
        COUNT(DISTINCT CASE WHEN mc.Machine_Name IS NULL THEN o.Rectifieuse END) AS unmatched
      FROM ops o LEFT JOIN {cat}.silver.silver_machines mc ON o.Rectifieuse = mc.Machine_Name
    ),
    rel_stand AS (
      SELECT '4. ops \u2192 stands' AS relation, 'Cage_Associee = Stand_Name' AS join_key,
        COUNT(DISTINCT o.Cage_Associee) AS total_keys,
        COUNT(DISTINCT CASE WHEN st.Stand_Name IS NOT NULL THEN o.Cage_Associee END) AS matched,
        COUNT(DISTINCT CASE WHEN st.Stand_Name IS NULL THEN o.Cage_Associee END) AS unmatched
      FROM ops o LEFT JOIN {cat}.silver.silver_stands st ON o.Cage_Associee = st.Stand_Name
    ),
    rel_mount AS (
      SELECT '5. ops \u2192 mounts' AS relation, 'Numero_Montage = Id' AS join_key,
        COUNT(DISTINCT o.Numero_Montage) AS total_keys,
        COUNT(DISTINCT CASE WHEN mt.Id IS NOT NULL THEN o.Numero_Montage END) AS matched,
        COUNT(DISTINCT CASE WHEN mt.Id IS NULL THEN o.Numero_Montage END) AS unmatched
      FROM ops o LEFT JOIN {cat}.silver.silver_mounts mt ON o.Numero_Montage = mt.Id
    )
    SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) AS match_pct FROM rel_cyl
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM rel_manuf
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM rel_mach
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM rel_stand
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM rel_mount
    ORDER BY relation
    """)


def validate_silver_cardinality(catalog):
    """B) Cardinality: key uniqueness in each silver table.

    Checks whether join keys are unique (1:1) or have duplicates (1:N).

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')

    Returns:
        DataFrame with columns: table_name, column_name, total_rows, distinct_keys, status
    """
    spark = get_spark()
    cat = catalog
    return spark.sql(f"""
    WITH cyl_pk AS (
      SELECT 'silver_cylinders' AS table_name, 'Numero_Cylindre' AS column_name,
        COUNT(*) AS total_rows, COUNT(DISTINCT Numero_Cylindre) AS distinct_keys
      FROM {cat}.silver.silver_cylinders
    ),
    manuf_pk AS (
      SELECT 'silver_manufacturers', 'Manufacturer_Global_Name',
        COUNT(*), COUNT(DISTINCT Manufacturer_Global_Name)
      FROM {cat}.silver.silver_manufacturers
    ),
    mach_pk AS (
      SELECT 'silver_machines', 'Machine_Name',
        COUNT(*), COUNT(DISTINCT Machine_Name)
      FROM {cat}.silver.silver_machines
    ),
    stand_pk AS (
      SELECT 'silver_stands', 'Stand_Name',
        COUNT(*), COUNT(DISTINCT Stand_Name)
      FROM {cat}.silver.silver_stands
    ),
    mount_pk AS (
      SELECT 'silver_mounts', 'Id',
        COUNT(*), COUNT(DISTINCT Id)
      FROM {cat}.silver.silver_mounts
    ),
    ops_cyl AS (
      SELECT 'silver_profiles_operations', 'Numero_Cylindre',
        COUNT(*), COUNT(DISTINCT Numero_Cylindre)
      FROM {cat}.silver.silver_profiles_operations WHERE Numero_Cylindre IS NOT NULL
    ),
    ops_mtg AS (
      SELECT 'silver_profiles_operations', 'Numero_Montage',
        COUNT(*), COUNT(DISTINCT Numero_Montage)
      FROM {cat}.silver.silver_profiles_operations WHERE Numero_Montage IS NOT NULL
    ),
    rect_pk AS (
      SELECT 'silver_profiles_rectification', '(Numero_Cylindre, Numero_Montage)',
        COUNT(*), COUNT(DISTINCT CONCAT(Numero_Cylindre, '|', Numero_Montage))
      FROM {cat}.silver.silver_profiles_rectification WHERE Numero_Cylindre IS NOT NULL
    )
    SELECT table_name, column_name, total_rows, distinct_keys,
      CASE WHEN total_rows = distinct_keys THEN 'UNIQUE (1:1)' ELSE 'DOUBLONS (1:N)' END AS status
    FROM (
      SELECT * FROM cyl_pk UNION ALL SELECT * FROM manuf_pk UNION ALL SELECT * FROM mach_pk
      UNION ALL SELECT * FROM stand_pk UNION ALL SELECT * FROM mount_pk
      UNION ALL SELECT * FROM ops_cyl UNION ALL SELECT * FROM ops_mtg UNION ALL SELECT * FROM rect_pk
    ) ORDER BY table_name, column_name
    """)


def validate_silver_relationships(catalog):
    """C) Bidirectional relationship: rectification <-> operations.

    Checks that every composite key (Numero_Cylindre, Numero_Montage) in
    rectification exists in operations and vice versa.

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')

    Returns:
        DataFrame with columns: direction, total_keys, matched, orphans, match_pct
    """
    spark = get_spark()
    cat = catalog
    return spark.sql(f"""
    WITH rect_keys AS (
      SELECT DISTINCT Numero_Cylindre, Numero_Montage
      FROM {cat}.silver.silver_profiles_rectification WHERE Numero_Cylindre IS NOT NULL
    ),
    ops_keys AS (
      SELECT DISTINCT Numero_Cylindre, Numero_Montage
      FROM {cat}.silver.silver_profiles_operations WHERE Numero_Cylindre IS NOT NULL
    )
    SELECT
      'rectification \u2192 operations' AS direction,
      COUNT(*) AS total_keys,
      COUNT(CASE WHEN o.Numero_Cylindre IS NOT NULL THEN 1 END) AS matched,
      COUNT(CASE WHEN o.Numero_Cylindre IS NULL THEN 1 END) AS orphans,
      ROUND(COUNT(CASE WHEN o.Numero_Cylindre IS NOT NULL THEN 1 END) * 100.0 / NULLIF(COUNT(*), 0), 1) AS match_pct
    FROM rect_keys r
    LEFT JOIN ops_keys o ON r.Numero_Cylindre = o.Numero_Cylindre AND r.Numero_Montage = o.Numero_Montage
    UNION ALL
    SELECT
      'operations \u2192 rectification',
      COUNT(*),
      COUNT(CASE WHEN r.Numero_Cylindre IS NOT NULL THEN 1 END),
      COUNT(CASE WHEN r.Numero_Cylindre IS NULL THEN 1 END),
      ROUND(COUNT(CASE WHEN r.Numero_Cylindre IS NOT NULL THEN 1 END) * 100.0 / NULLIF(COUNT(*), 0), 1)
    FROM ops_keys o
    LEFT JOIN rect_keys r ON o.Numero_Cylindre = r.Numero_Cylindre AND o.Numero_Montage = r.Numero_Montage
    """)


def validate_silver_inter_references(catalog):
    """D) Inter-reference relationships: machines/cylinders -> manufacturers.

    Checks that ManufacturerId in machines and cylinders resolves to a
    valid manufacturer Id.

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')

    Returns:
        DataFrame with columns: relation, join_key, total_keys, matched, unmatched, match_pct
    """
    spark = get_spark()
    cat = catalog
    return spark.sql(f"""
    WITH mach_to_manuf AS (
      SELECT
        'silver_machines \u2192 silver_manufacturers' AS relation,
        'ManufacturerId = Id' AS join_key,
        COUNT(DISTINCT mc.ManufacturerId) AS total_keys,
        COUNT(DISTINCT CASE WHEN m.Id IS NOT NULL THEN mc.ManufacturerId END) AS matched,
        COUNT(DISTINCT CASE WHEN m.Id IS NULL THEN mc.ManufacturerId END) AS unmatched
      FROM {cat}.silver.silver_machines mc
      LEFT JOIN {cat}.silver.silver_manufacturers m ON mc.ManufacturerId = m.Id
      WHERE mc.ManufacturerId IS NOT NULL AND mc.ManufacturerId != 0
    ),
    cyl_to_manuf AS (
      SELECT
        'silver_cylinders \u2192 silver_manufacturers' AS relation,
        'ManufacturerId = Id' AS join_key,
        COUNT(DISTINCT c.ManufacturerId) AS total_keys,
        COUNT(DISTINCT CASE WHEN m.Id IS NOT NULL THEN c.ManufacturerId END) AS matched,
        COUNT(DISTINCT CASE WHEN m.Id IS NULL THEN c.ManufacturerId END) AS unmatched
      FROM {cat}.silver.silver_cylinders c
      LEFT JOIN {cat}.silver.silver_manufacturers m ON c.ManufacturerId = m.Id
      WHERE c.ManufacturerId IS NOT NULL AND c.ManufacturerId != 0
    )
    SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) AS match_pct FROM mach_to_manuf
    UNION ALL
    SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM cyl_to_manuf
    """)


def validate_silver_enrichment(catalog):
    """E) Enrichment completeness: NULL % per join in silver_operations_enriched.

    Checks how many rows have NULL values for columns that come from each
    reference table join. High NULL % indicates a join issue.

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')

    Returns:
        DataFrame with NULL counts and percentages per join source
    """
    spark = get_spark()
    cat = catalog
    return spark.sql(f"""
    SELECT
      COUNT(*) AS total_rows,
      SUM(CASE WHEN TonCoilProduced IS NULL THEN 1 ELSE 0 END) AS null_mount_join,
      ROUND(SUM(CASE WHEN TonCoilProduced IS NULL THEN 1 ELSE 0 END) * 100.0 / NULLIF(COUNT(*), 0), 1) AS pct_null_mount,
      SUM(CASE WHEN Stand_Business_Id IS NULL THEN 1 ELSE 0 END) AS null_stand_join,
      ROUND(SUM(CASE WHEN Stand_Business_Id IS NULL THEN 1 ELSE 0 END) * 100.0 / NULLIF(COUNT(*), 0), 1) AS pct_null_stand,
      SUM(CASE WHEN Manufacturer_SAP_Code IS NULL THEN 1 ELSE 0 END) AS null_manuf_join,
      ROUND(SUM(CASE WHEN Manufacturer_SAP_Code IS NULL THEN 1 ELSE 0 END) * 100.0 / NULLIF(COUNT(*), 0), 1) AS pct_null_manuf,
      SUM(CASE WHEN Machine_Global_Name IS NULL THEN 1 ELSE 0 END) AS null_machine_join,
      ROUND(SUM(CASE WHEN Machine_Global_Name IS NULL THEN 1 ELSE 0 END) * 100.0 / NULLIF(COUNT(*), 0), 1) AS pct_null_machine,
      SUM(CASE WHEN LifeDuration IS NULL THEN 1 ELSE 0 END) AS null_cylinder_join,
      ROUND(SUM(CASE WHEN LifeDuration IS NULL THEN 1 ELSE 0 END) * 100.0 / NULLIF(COUNT(*), 0), 1) AS pct_null_cylinder,
      SUM(CASE WHEN Wear_Per_Ton IS NULL THEN 1 ELSE 0 END) AS null_wear_per_ton,
      SUM(CASE WHEN Remaining_Life_Pct IS NULL THEN 1 ELSE 0 END) AS null_remaining_life,
      SUM(CASE WHEN Diameter_Within_Stand_Tolerance IS NULL THEN 1 ELSE 0 END) AS null_tolerance_flag
    FROM {cat}.silver.silver_operations_enriched
    """)
