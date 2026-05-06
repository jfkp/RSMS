"""Gold validation functions: view existence, key uniqueness, metric sanity,
referential integrity, completeness, NULL propagation, freshness,
cross-view consistency, and outlier detection.

All functions return DataFrames matching existing audit table schemas
so they can be persisted via save_audit() with layer='gold'.
"""

from rsms._spark import get_spark


# =============================================================================
#  A) Existence des vues
# =============================================================================

def validate_gold_views_exist(catalog):
    """A) View existence: chaque vue gold doit contenir des donnees.

    Retourne un DataFrame compatible avec audit_cardinality
    (table_name, column_name, total_rows, distinct_keys, status).

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')

    Returns:
        DataFrame with columns: table_name, column_name, total_rows, distinct_keys, status
    """
    spark = get_spark()
    cat = catalog
    return spark.sql(f"""
    WITH counts AS (
      SELECT 'vw_gold_operations' AS table_name, COUNT(*) AS total_rows
      FROM {cat}.gold.vw_gold_operations
      UNION ALL
      SELECT 'vw_gold_profiles', COUNT(*)
      FROM {cat}.gold.vw_gold_profiles
      UNION ALL
      SELECT 'vw_gold_wear_by_stand', COUNT(*)
      FROM {cat}.gold.vw_gold_wear_by_stand
      UNION ALL
      SELECT 'vw_gold_wear_by_manufacturer', COUNT(*)
      FROM {cat}.gold.vw_gold_wear_by_manufacturer
      UNION ALL
      SELECT 'vw_gold_cylinder_lifecycle', COUNT(*)
      FROM {cat}.gold.vw_gold_cylinder_lifecycle
      UNION ALL
      SELECT 'vw_gold_mount_production', COUNT(*)
      FROM {cat}.gold.vw_gold_mount_production
      UNION ALL
      SELECT 'vw_gold_tolerance_violations', COUNT(*)
      FROM {cat}.gold.vw_gold_tolerance_violations
      UNION ALL
      SELECT 'vw_gold_machine_performance', COUNT(*)
      FROM {cat}.gold.vw_gold_machine_performance
    )
    SELECT
      table_name,
      '*' AS column_name,
      total_rows,
      total_rows AS distinct_keys,
      CASE WHEN total_rows > 0 THEN 'NON_VIDE' ELSE 'VIDE' END AS status
    FROM counts
    ORDER BY table_name
    """)


# =============================================================================
#  B) Unicite des cles
# =============================================================================

def validate_gold_uniqueness(catalog):
    """B) Key uniqueness: chaque vue agregee doit avoir des cles uniques.

    Retourne un DataFrame compatible avec audit_cardinality
    (table_name, column_name, total_rows, distinct_keys, status).

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')

    Returns:
        DataFrame with columns: table_name, column_name, total_rows, distinct_keys, status
    """
    spark = get_spark()
    cat = catalog
    return spark.sql(f"""
    WITH ops_key AS (
      SELECT 'vw_gold_operations' AS table_name, '(Numero_Cylindre, Numero_Montage)' AS column_name,
        COUNT(*) AS total_rows,
        COUNT(DISTINCT CONCAT(Numero_Cylindre, '|', CAST(Numero_Montage AS STRING))) AS distinct_keys
      FROM {cat}.gold.vw_gold_operations
    ),
    profiles_key AS (
      SELECT 'vw_gold_profiles', '(Numero_Cylindre, Numero_Montage, Index)',
        COUNT(*),
        COUNT(DISTINCT CONCAT(Numero_Cylindre, '|', CAST(Numero_Montage AS STRING), '|', CAST(Profil_Apres_Rectification__Index AS STRING)))
      FROM {cat}.gold.vw_gold_profiles
    ),
    wear_stand AS (
      SELECT 'vw_gold_wear_by_stand', 'Cage_Associee',
        COUNT(*), COUNT(DISTINCT Cage_Associee)
      FROM {cat}.gold.vw_gold_wear_by_stand
    ),
    wear_manuf AS (
      SELECT 'vw_gold_wear_by_manufacturer', 'Fabricant',
        COUNT(*), COUNT(DISTINCT Fabricant)
      FROM {cat}.gold.vw_gold_wear_by_manufacturer
    ),
    lifecycle AS (
      SELECT 'vw_gold_cylinder_lifecycle', 'Numero_Cylindre',
        COUNT(*), COUNT(DISTINCT Numero_Cylindre)
      FROM {cat}.gold.vw_gold_cylinder_lifecycle
    ),
    mount_prod AS (
      SELECT 'vw_gold_mount_production', 'Numero_Montage',
        COUNT(*), COUNT(DISTINCT Numero_Montage)
      FROM {cat}.gold.vw_gold_mount_production
    ),
    machine_perf AS (
      SELECT 'vw_gold_machine_performance', 'Rectifieuse',
        COUNT(*), COUNT(DISTINCT Rectifieuse)
      FROM {cat}.gold.vw_gold_machine_performance
    )
    SELECT table_name, column_name, total_rows, distinct_keys,
      CASE WHEN total_rows = distinct_keys THEN 'UNIQUE (1:1)' ELSE 'DOUBLONS (1:N)' END AS status
    FROM (
      SELECT * FROM ops_key
      UNION ALL SELECT * FROM profiles_key
      UNION ALL SELECT * FROM wear_stand
      UNION ALL SELECT * FROM wear_manuf
      UNION ALL SELECT * FROM lifecycle
      UNION ALL SELECT * FROM mount_prod
      UNION ALL SELECT * FROM machine_perf
    ) ORDER BY table_name
    """)


# =============================================================================
#  C) Coherence des metriques metier
# =============================================================================

def validate_gold_metrics(catalog):
    """C) Metric sanity: verifie les contraintes metier sur les vues gold.

    Checks:
    - nb_operations > 0 (wear_by_stand)
    - avg_usure_totale >= 0 (wear_by_stand)
    - usure_cumulee >= 0 (cylinder_lifecycle)
    - remaining_life_pct in [0, 200] (cylinder_lifecycle)
    - tolerance_violations logique (ecart_vs_min < 0 OR ecart_vs_max < 0)

    Retourne un DataFrame compatible avec audit_match_rates
    (relation, join_key, total_keys, matched, unmatched, match_pct).

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')

    Returns:
        DataFrame with columns: relation, join_key, total_keys, matched, unmatched, match_pct
    """
    spark = get_spark()
    cat = catalog
    return spark.sql(f"""
    WITH check_nb_ops AS (
      SELECT
        '1. wear_by_stand: nb_operations > 0' AS relation,
        'nb_operations > 0' AS join_key,
        COUNT(*) AS total_keys,
        SUM(CASE WHEN nb_operations > 0 THEN 1 ELSE 0 END) AS matched,
        SUM(CASE WHEN nb_operations <= 0 THEN 1 ELSE 0 END) AS unmatched
      FROM {cat}.gold.vw_gold_wear_by_stand
    ),
    check_avg_usure AS (
      SELECT
        '2. wear_by_stand: avg_usure_totale >= 0' AS relation,
        'avg_usure_totale >= 0' AS join_key,
        COUNT(*) AS total_keys,
        SUM(CASE WHEN avg_usure_totale >= 0 OR avg_usure_totale IS NULL THEN 1 ELSE 0 END) AS matched,
        SUM(CASE WHEN avg_usure_totale < 0 THEN 1 ELSE 0 END) AS unmatched
      FROM {cat}.gold.vw_gold_wear_by_stand
    ),
    check_usure_cum AS (
      SELECT
        '3. cylinder_lifecycle: usure_cumulee >= 0' AS relation,
        'usure_cumulee >= 0' AS join_key,
        COUNT(*) AS total_keys,
        SUM(CASE WHEN usure_cumulee >= 0 OR usure_cumulee IS NULL THEN 1 ELSE 0 END) AS matched,
        SUM(CASE WHEN usure_cumulee IS NOT NULL AND usure_cumulee < 0 THEN 1 ELSE 0 END) AS unmatched
      FROM {cat}.gold.vw_gold_cylinder_lifecycle
    ),
    check_remaining_life AS (
      SELECT
        '4. cylinder_lifecycle: remaining_life_pct in [0, 200]' AS relation,
        'remaining_life_pct BETWEEN 0 AND 200' AS join_key,
        COUNT(*) AS total_keys,
        SUM(CASE WHEN remaining_life_pct IS NULL OR (remaining_life_pct >= 0 AND remaining_life_pct <= 200) THEN 1 ELSE 0 END) AS matched,
        SUM(CASE WHEN remaining_life_pct IS NOT NULL AND (remaining_life_pct < 0 OR remaining_life_pct > 200) THEN 1 ELSE 0 END) AS unmatched
      FROM {cat}.gold.vw_gold_cylinder_lifecycle
    ),
    check_tolerance AS (
      SELECT
        '5. tolerance_violations: logique metier valide' AS relation,
        'ecart_vs_min < 0 OR ecart_vs_max < 0' AS join_key,
        COUNT(*) AS total_keys,
        SUM(CASE WHEN ecart_vs_min < 0 OR ecart_vs_max < 0 THEN 1 ELSE 0 END) AS matched,
        SUM(CASE WHEN ecart_vs_min >= 0 AND ecart_vs_max >= 0 THEN 1 ELSE 0 END) AS unmatched
      FROM {cat}.gold.vw_gold_tolerance_violations
    )
    SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) AS match_pct FROM check_nb_ops
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM check_avg_usure
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM check_usure_cum
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM check_remaining_life
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM check_tolerance
    ORDER BY relation
    """)


# =============================================================================
#  D) Integrite referentielle (gold -> silver)
# =============================================================================

def validate_gold_referential_integrity(catalog):
    """D) Referential integrity: les cles des vues gold doivent exister en silver.

    Verifie que les valeurs de cles (Cage_Associee, Fabricant, Rectifieuse,
    Numero_Cylindre, Numero_Montage) dans les vues gold existent dans les
    tables de reference silver correspondantes.

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')

    Returns:
        DataFrame with columns: relation, join_key, total_keys, matched, unmatched, match_pct
    """
    spark = get_spark()
    cat = catalog
    return spark.sql(f"""
    WITH fk_cage AS (
      SELECT
        '1. wear_by_stand -> silver_stands' AS relation,
        'Cage_Associee = Stand_Name' AS join_key,
        COUNT(DISTINCT g.Cage_Associee) AS total_keys,
        COUNT(DISTINCT CASE WHEN s.Stand_Name IS NOT NULL THEN g.Cage_Associee END) AS matched,
        COUNT(DISTINCT CASE WHEN s.Stand_Name IS NULL THEN g.Cage_Associee END) AS unmatched
      FROM {cat}.gold.vw_gold_wear_by_stand g
      LEFT JOIN {cat}.silver.silver_stands s ON g.Cage_Associee = s.Stand_Name
    ),
    fk_fabricant AS (
      SELECT
        '2. wear_by_manufacturer -> silver_manufacturers' AS relation,
        'Fabricant = Manufacturer_Global_Name' AS join_key,
        COUNT(DISTINCT g.Fabricant) AS total_keys,
        COUNT(DISTINCT CASE WHEN m.Manufacturer_Global_Name IS NOT NULL THEN g.Fabricant END) AS matched,
        COUNT(DISTINCT CASE WHEN m.Manufacturer_Global_Name IS NULL THEN g.Fabricant END) AS unmatched
      FROM {cat}.gold.vw_gold_wear_by_manufacturer g
      LEFT JOIN {cat}.silver.silver_manufacturers m ON g.Fabricant = m.Manufacturer_Global_Name
    ),
    fk_machine AS (
      SELECT
        '3. machine_performance -> silver_machines' AS relation,
        'Rectifieuse = Machine_Name' AS join_key,
        COUNT(DISTINCT g.Rectifieuse) AS total_keys,
        COUNT(DISTINCT CASE WHEN mc.Machine_Name IS NOT NULL THEN g.Rectifieuse END) AS matched,
        COUNT(DISTINCT CASE WHEN mc.Machine_Name IS NULL THEN g.Rectifieuse END) AS unmatched
      FROM {cat}.gold.vw_gold_machine_performance g
      LEFT JOIN {cat}.silver.silver_machines mc ON g.Rectifieuse = mc.Machine_Name
    ),
    fk_cylindre AS (
      SELECT
        '4. cylinder_lifecycle -> silver_cylinders' AS relation,
        'Numero_Cylindre = Numero_Cylindre' AS join_key,
        COUNT(DISTINCT g.Numero_Cylindre) AS total_keys,
        COUNT(DISTINCT CASE WHEN c.Numero_Cylindre IS NOT NULL THEN g.Numero_Cylindre END) AS matched,
        COUNT(DISTINCT CASE WHEN c.Numero_Cylindre IS NULL THEN g.Numero_Cylindre END) AS unmatched
      FROM {cat}.gold.vw_gold_cylinder_lifecycle g
      LEFT JOIN {cat}.silver.silver_cylinders c ON g.Numero_Cylindre = c.Numero_Cylindre
    ),
    fk_montage AS (
      SELECT
        '5. mount_production -> silver_mounts' AS relation,
        'Numero_Montage = Id' AS join_key,
        COUNT(DISTINCT g.Numero_Montage) AS total_keys,
        COUNT(DISTINCT CASE WHEN mt.Id IS NOT NULL THEN g.Numero_Montage END) AS matched,
        COUNT(DISTINCT CASE WHEN mt.Id IS NULL THEN g.Numero_Montage END) AS unmatched
      FROM {cat}.gold.vw_gold_mount_production g
      LEFT JOIN {cat}.silver.silver_mounts mt ON g.Numero_Montage = mt.Id
    )
    SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) AS match_pct FROM fk_cage
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM fk_fabricant
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM fk_machine
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM fk_cylindre
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM fk_montage
    ORDER BY relation
    """)


# =============================================================================
#  E) Completude (couverture gold vs silver)
# =============================================================================

def validate_gold_completeness(catalog):
    """E) Completeness: les vues gold couvrent toutes les cles presentes en silver.

    Compare le nombre de cles distinctes entre les vues gold et la table source
    silver_operations_enriched. Un ecart signale une perte lors de l'agregation.

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')

    Returns:
        DataFrame with columns: relation, join_key, total_keys, matched, unmatched, match_pct
    """
    spark = get_spark()
    cat = catalog
    return spark.sql(f"""
    WITH silver_cages AS (
      SELECT DISTINCT Cage_Associee FROM {cat}.silver.silver_operations_enriched
      WHERE Cage_Associee IS NOT NULL
    ),
    gold_cages AS (
      SELECT DISTINCT Cage_Associee FROM {cat}.gold.vw_gold_wear_by_stand
    ),
    cov_cage AS (
      SELECT
        '1. Couverture cages (silver -> gold)' AS relation,
        'Cage_Associee' AS join_key,
        COUNT(*) AS total_keys,
        COUNT(CASE WHEN g.Cage_Associee IS NOT NULL THEN 1 END) AS matched,
        COUNT(CASE WHEN g.Cage_Associee IS NULL THEN 1 END) AS unmatched
      FROM silver_cages s LEFT JOIN gold_cages g ON s.Cage_Associee = g.Cage_Associee
    ),
    silver_fabricants AS (
      SELECT DISTINCT Fabricant FROM {cat}.silver.silver_operations_enriched
      WHERE Fabricant IS NOT NULL
    ),
    gold_fabricants AS (
      SELECT DISTINCT Fabricant FROM {cat}.gold.vw_gold_wear_by_manufacturer
    ),
    cov_fab AS (
      SELECT
        '2. Couverture fabricants (silver -> gold)' AS relation,
        'Fabricant' AS join_key,
        COUNT(*) AS total_keys,
        COUNT(CASE WHEN g.Fabricant IS NOT NULL THEN 1 END) AS matched,
        COUNT(CASE WHEN g.Fabricant IS NULL THEN 1 END) AS unmatched
      FROM silver_fabricants s LEFT JOIN gold_fabricants g ON s.Fabricant = g.Fabricant
    ),
    silver_cylindres AS (
      SELECT DISTINCT Numero_Cylindre FROM {cat}.silver.silver_operations_enriched
      WHERE Numero_Cylindre IS NOT NULL
    ),
    gold_cylindres AS (
      SELECT DISTINCT Numero_Cylindre FROM {cat}.gold.vw_gold_cylinder_lifecycle
    ),
    cov_cyl AS (
      SELECT
        '3. Couverture cylindres (silver -> gold)' AS relation,
        'Numero_Cylindre' AS join_key,
        COUNT(*) AS total_keys,
        COUNT(CASE WHEN g.Numero_Cylindre IS NOT NULL THEN 1 END) AS matched,
        COUNT(CASE WHEN g.Numero_Cylindre IS NULL THEN 1 END) AS unmatched
      FROM silver_cylindres s LEFT JOIN gold_cylindres g ON s.Numero_Cylindre = g.Numero_Cylindre
    ),
    silver_montages AS (
      SELECT DISTINCT Numero_Montage FROM {cat}.silver.silver_operations_enriched
      WHERE Numero_Montage IS NOT NULL
    ),
    gold_montages AS (
      SELECT DISTINCT Numero_Montage FROM {cat}.gold.vw_gold_mount_production
    ),
    cov_mtg AS (
      SELECT
        '4. Couverture montages (silver -> gold)' AS relation,
        'Numero_Montage' AS join_key,
        COUNT(*) AS total_keys,
        COUNT(CASE WHEN g.Numero_Montage IS NOT NULL THEN 1 END) AS matched,
        COUNT(CASE WHEN g.Numero_Montage IS NULL THEN 1 END) AS unmatched
      FROM silver_montages s LEFT JOIN gold_montages g ON s.Numero_Montage = g.Numero_Montage
    ),
    silver_machines AS (
      SELECT DISTINCT Rectifieuse FROM {cat}.silver.silver_operations_enriched
      WHERE Rectifieuse IS NOT NULL
    ),
    gold_machines AS (
      SELECT DISTINCT Rectifieuse FROM {cat}.gold.vw_gold_machine_performance
    ),
    cov_mach AS (
      SELECT
        '5. Couverture rectifieuses (silver -> gold)' AS relation,
        'Rectifieuse' AS join_key,
        COUNT(*) AS total_keys,
        COUNT(CASE WHEN g.Rectifieuse IS NOT NULL THEN 1 END) AS matched,
        COUNT(CASE WHEN g.Rectifieuse IS NULL THEN 1 END) AS unmatched
      FROM silver_machines s LEFT JOIN gold_machines g ON s.Rectifieuse = g.Rectifieuse
    )
    SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) AS match_pct FROM cov_cage
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM cov_fab
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM cov_cyl
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM cov_mtg
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM cov_mach
    ORDER BY relation
    """)


# =============================================================================
#  F) Propagation de NULLs
# =============================================================================

def validate_gold_null_propagation(catalog):
    """F) NULL propagation: detecte les colonnes critiques avec trop de NULLs.

    Un taux de NULL eleve dans les vues gold signale un probleme de jointure
    en amont (silver). Seuil d'alerte implicite: unmatched = nb NULLs.

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')

    Returns:
        DataFrame with columns: relation, join_key, total_keys, matched, unmatched, match_pct
    """
    spark = get_spark()
    cat = catalog
    return spark.sql(f"""
    WITH null_wear_stand AS (
      SELECT
        '1. wear_by_stand: avg_usure_totale NOT NULL' AS relation,
        'avg_usure_totale IS NOT NULL' AS join_key,
        COUNT(*) AS total_keys,
        SUM(CASE WHEN avg_usure_totale IS NOT NULL THEN 1 ELSE 0 END) AS matched,
        SUM(CASE WHEN avg_usure_totale IS NULL THEN 1 ELSE 0 END) AS unmatched
      FROM {cat}.gold.vw_gold_wear_by_stand
    ),
    null_lifecycle_usure AS (
      SELECT
        '2. cylinder_lifecycle: usure_cumulee NOT NULL' AS relation,
        'usure_cumulee IS NOT NULL' AS join_key,
        COUNT(*) AS total_keys,
        SUM(CASE WHEN usure_cumulee IS NOT NULL THEN 1 ELSE 0 END) AS matched,
        SUM(CASE WHEN usure_cumulee IS NULL THEN 1 ELSE 0 END) AS unmatched
      FROM {cat}.gold.vw_gold_cylinder_lifecycle
    ),
    null_lifecycle_remaining AS (
      SELECT
        '3. cylinder_lifecycle: remaining_life_pct NOT NULL' AS relation,
        'remaining_life_pct IS NOT NULL' AS join_key,
        COUNT(*) AS total_keys,
        SUM(CASE WHEN remaining_life_pct IS NOT NULL THEN 1 ELSE 0 END) AS matched,
        SUM(CASE WHEN remaining_life_pct IS NULL THEN 1 ELSE 0 END) AS unmatched
      FROM {cat}.gold.vw_gold_cylinder_lifecycle
    ),
    null_mount_tonnage AS (
      SELECT
        '4. mount_production: tonnage_produit NOT NULL' AS relation,
        'tonnage_produit IS NOT NULL' AS join_key,
        COUNT(*) AS total_keys,
        SUM(CASE WHEN tonnage_produit IS NOT NULL THEN 1 ELSE 0 END) AS matched,
        SUM(CASE WHEN tonnage_produit IS NULL THEN 1 ELSE 0 END) AS unmatched
      FROM {cat}.gold.vw_gold_mount_production
    ),
    null_machine_avg AS (
      SELECT
        '5. machine_performance: avg_rectification_totale NOT NULL' AS relation,
        'avg_rectification_totale IS NOT NULL' AS join_key,
        COUNT(*) AS total_keys,
        SUM(CASE WHEN avg_rectification_totale IS NOT NULL THEN 1 ELSE 0 END) AS matched,
        SUM(CASE WHEN avg_rectification_totale IS NULL THEN 1 ELSE 0 END) AS unmatched
      FROM {cat}.gold.vw_gold_machine_performance
    )
    SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) AS match_pct FROM null_wear_stand
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM null_lifecycle_usure
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM null_lifecycle_remaining
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM null_mount_tonnage
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM null_machine_avg
    ORDER BY relation
    """)


# =============================================================================
#  G) Fraicheur des donnees
# =============================================================================

def validate_gold_freshness(catalog, max_days=30):
    """G) Data freshness: verifie que les donnees gold sont recentes.

    Verifie que le MAX des timestamps dans vw_gold_operations est inferieur
    a max_days jours. Un ecart important signale un pipeline bloque.

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')
        max_days: Seuil en jours (defaut: 30)

    Returns:
        DataFrame with columns: relation, join_key, total_keys, matched, unmatched, match_pct
    """
    spark = get_spark()
    cat = catalog
    return spark.sql(f"""
    WITH freshness AS (
      SELECT
        MAX(Date_Debut_Operation) AS max_date_debut,
        MAX(Date_Fin_Operation) AS max_date_fin,
        DATEDIFF(CURRENT_DATE(), MAX(Date_Debut_Operation)) AS days_since_debut,
        DATEDIFF(CURRENT_DATE(), MAX(Date_Fin_Operation)) AS days_since_fin
      FROM {cat}.gold.vw_gold_operations
    )
    SELECT
      '1. Fraicheur Date_Debut_Operation' AS relation,
      CONCAT('max_date = ', COALESCE(CAST(max_date_debut AS STRING), 'NULL')) AS join_key,
      1 AS total_keys,
      CASE WHEN days_since_debut <= {max_days} THEN 1 ELSE 0 END AS matched,
      CASE WHEN days_since_debut > {max_days} OR days_since_debut IS NULL THEN 1 ELSE 0 END AS unmatched,
      CASE WHEN days_since_debut <= {max_days} THEN 100.0 ELSE 0.0 END AS match_pct
    FROM freshness
    UNION ALL
    SELECT
      '2. Fraicheur Date_Fin_Operation' AS relation,
      CONCAT('max_date = ', COALESCE(CAST(max_date_fin AS STRING), 'NULL')) AS join_key,
      1 AS total_keys,
      CASE WHEN days_since_fin <= {max_days} THEN 1 ELSE 0 END AS matched,
      CASE WHEN days_since_fin > {max_days} OR days_since_fin IS NULL THEN 1 ELSE 0 END AS unmatched,
      CASE WHEN days_since_fin <= {max_days} THEN 100.0 ELSE 0.0 END AS match_pct
    FROM freshness
    """)


# =============================================================================
#  H) Coherence inter-vues
# =============================================================================

def validate_gold_cross_view_consistency(catalog):
    """H) Cross-view consistency: les agregats doivent etre coherents entre vues.

    Verifie que:
    - SUM(nb_operations) dans wear_by_stand = COUNT(*) dans vw_gold_operations
    - SUM(nb_operations) dans wear_by_manufacturer = COUNT(*) dans vw_gold_operations
    - nb cylindres dans lifecycle = nb cylindres distincts dans vw_gold_operations

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')

    Returns:
        DataFrame with columns: relation, join_key, total_keys, matched, unmatched, match_pct
    """
    spark = get_spark()
    cat = catalog
    return spark.sql(f"""
    WITH base_counts AS (
      SELECT
        COUNT(*) AS total_ops,
        COUNT(DISTINCT Numero_Cylindre) AS distinct_cylindres,
        COUNT(DISTINCT Numero_Montage) AS distinct_montages
      FROM {cat}.gold.vw_gold_operations
    ),
    sum_stand AS (
      SELECT COALESCE(SUM(nb_operations), 0) AS sum_ops
      FROM {cat}.gold.vw_gold_wear_by_stand
    ),
    sum_manuf AS (
      SELECT COALESCE(SUM(nb_operations), 0) AS sum_ops
      FROM {cat}.gold.vw_gold_wear_by_manufacturer
    ),
    count_lifecycle AS (
      SELECT COUNT(*) AS nb_cyl FROM {cat}.gold.vw_gold_cylinder_lifecycle
    ),
    count_mount AS (
      SELECT COUNT(*) AS nb_mtg FROM {cat}.gold.vw_gold_mount_production
    )
    SELECT
      '1. SUM(nb_ops) wear_by_stand = COUNT(*) vw_gold_operations' AS relation,
      CONCAT(CAST(s.sum_ops AS STRING), ' vs ', CAST(b.total_ops AS STRING)) AS join_key,
      b.total_ops AS total_keys,
      CASE WHEN s.sum_ops = b.total_ops THEN b.total_ops ELSE s.sum_ops END AS matched,
      ABS(b.total_ops - s.sum_ops) AS unmatched,
      ROUND(LEAST(s.sum_ops, b.total_ops) * 100.0 / NULLIF(GREATEST(s.sum_ops, b.total_ops), 0), 1) AS match_pct
    FROM base_counts b, sum_stand s
    UNION ALL
    SELECT
      '2. SUM(nb_ops) wear_by_manufacturer = COUNT(*) vw_gold_operations',
      CONCAT(CAST(m.sum_ops AS STRING), ' vs ', CAST(b.total_ops AS STRING)),
      b.total_ops,
      CASE WHEN m.sum_ops = b.total_ops THEN b.total_ops ELSE m.sum_ops END,
      ABS(b.total_ops - m.sum_ops),
      ROUND(LEAST(m.sum_ops, b.total_ops) * 100.0 / NULLIF(GREATEST(m.sum_ops, b.total_ops), 0), 1)
    FROM base_counts b, sum_manuf m
    UNION ALL
    SELECT
      '3. COUNT lifecycle = distinct cylindres vw_gold_operations',
      CONCAT(CAST(lc.nb_cyl AS STRING), ' vs ', CAST(b.distinct_cylindres AS STRING)),
      b.distinct_cylindres,
      CASE WHEN lc.nb_cyl = b.distinct_cylindres THEN b.distinct_cylindres ELSE lc.nb_cyl END,
      ABS(b.distinct_cylindres - lc.nb_cyl),
      ROUND(LEAST(lc.nb_cyl, b.distinct_cylindres) * 100.0 / NULLIF(GREATEST(lc.nb_cyl, b.distinct_cylindres), 0), 1)
    FROM base_counts b, count_lifecycle lc
    UNION ALL
    SELECT
      '4. COUNT mount_production = distinct montages vw_gold_operations',
      CONCAT(CAST(mp.nb_mtg AS STRING), ' vs ', CAST(b.distinct_montages AS STRING)),
      b.distinct_montages,
      CASE WHEN mp.nb_mtg = b.distinct_montages THEN b.distinct_montages ELSE mp.nb_mtg END,
      ABS(b.distinct_montages - mp.nb_mtg),
      ROUND(LEAST(mp.nb_mtg, b.distinct_montages) * 100.0 / NULLIF(GREATEST(mp.nb_mtg, b.distinct_montages), 0), 1)
    FROM base_counts b, count_mount mp
    """)


# =============================================================================
#  I) Detection d'outliers (domaine de valeurs)
# =============================================================================

def validate_gold_outliers(catalog):
    """I) Outlier detection: detecte les valeurs physiquement impossibles.

    Checks:
    - Diametres negatifs dans tolerance_violations
    - Tonnage > 10000t par montage (seuil physique)
    - Usure par tonne > 10 mm/t (physiquement impossible)
    - Diametre > 1000 mm (hors domaine cylindre laminoir)
    - nb_montages > 100 par cylindre (suspect)

    Args:
        catalog: Unity Catalog name (e.g., 'fe_med_prd')

    Returns:
        DataFrame with columns: relation, join_key, total_keys, matched, unmatched, match_pct
    """
    spark = get_spark()
    cat = catalog
    return spark.sql(f"""
    WITH check_diam_negatif AS (
      SELECT
        '1. tolerance_violations: diametre > 0' AS relation,
        'Diametre_Centre_Apres_Operation > 0' AS join_key,
        COUNT(*) AS total_keys,
        SUM(CASE WHEN Diametre_Centre_Apres_Operation > 0 THEN 1 ELSE 0 END) AS matched,
        SUM(CASE WHEN Diametre_Centre_Apres_Operation <= 0 THEN 1 ELSE 0 END) AS unmatched
      FROM {cat}.gold.vw_gold_tolerance_violations
    ),
    check_tonnage AS (
      SELECT
        '2. mount_production: tonnage_produit <= 10000' AS relation,
        'tonnage_produit <= 10000t (seuil physique)' AS join_key,
        COUNT(*) AS total_keys,
        SUM(CASE WHEN tonnage_produit IS NULL OR tonnage_produit <= 10000 THEN 1 ELSE 0 END) AS matched,
        SUM(CASE WHEN tonnage_produit > 10000 THEN 1 ELSE 0 END) AS unmatched
      FROM {cat}.gold.vw_gold_mount_production
    ),
    check_usure_per_ton AS (
      SELECT
        '3. mount_production: avg_wear_per_ton <= 10 mm/t' AS relation,
        'avg_wear_per_ton <= 10 (seuil physique)' AS join_key,
        COUNT(*) AS total_keys,
        SUM(CASE WHEN avg_wear_per_ton IS NULL OR avg_wear_per_ton <= 10 THEN 1 ELSE 0 END) AS matched,
        SUM(CASE WHEN avg_wear_per_ton > 10 THEN 1 ELSE 0 END) AS unmatched
      FROM {cat}.gold.vw_gold_mount_production
      WHERE avg_wear_per_ton IS NOT NULL
    ),
    check_diam_max AS (
      SELECT
        '4. tolerance_violations: diametre <= 1000 mm' AS relation,
        'Diametre_Centre_Apres_Operation <= 1000' AS join_key,
        COUNT(*) AS total_keys,
        SUM(CASE WHEN Diametre_Centre_Apres_Operation <= 1000 THEN 1 ELSE 0 END) AS matched,
        SUM(CASE WHEN Diametre_Centre_Apres_Operation > 1000 THEN 1 ELSE 0 END) AS unmatched
      FROM {cat}.gold.vw_gold_tolerance_violations
    ),
    check_nb_montages AS (
      SELECT
        '5. cylinder_lifecycle: nb_montages <= 100' AS relation,
        'nb_montages <= 100 (seuil suspect)' AS join_key,
        COUNT(*) AS total_keys,
        SUM(CASE WHEN nb_montages IS NULL OR nb_montages <= 100 THEN 1 ELSE 0 END) AS matched,
        SUM(CASE WHEN nb_montages > 100 THEN 1 ELSE 0 END) AS unmatched
      FROM {cat}.gold.vw_gold_cylinder_lifecycle
    )
    SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) AS match_pct FROM check_diam_negatif
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM check_tonnage
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM check_usure_per_ton
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM check_diam_max
    UNION ALL SELECT *, ROUND(matched * 100.0 / NULLIF(total_keys, 0), 1) FROM check_nb_montages
    ORDER BY relation
    """)
