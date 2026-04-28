-- =============================================================================
-- Gold Layer — Lakeflow SDP Pipeline
-- Vues analytiques agrégées pour dashboards et rapports dans ${rsms_catalog}.gold
-- Lectures cross-pipeline : ${rsms_catalog}.silver.silver_X
-- ${rsms_catalog} est résolu via la configuration pipeline (databricks.yml).
-- =============================================================================

-- Vue complète de toutes les opérations et profils de rectification pour tous les cylindres.
-- INNER JOIN entre métadonnées d'opérations et points de mesure sur (Numero_Cylindre, Numero_Montage).
-- Note : (Numero_Cylindre, Numero_Montage) est supposé être une clé naturelle dans operations.
CREATE OR REFRESH MATERIALIZED VIEW vw_cylinder_all(
  CONSTRAINT not_empty EXPECT (Numero_Cylindre IS NOT NULL)
)
COMMENT 'Gold — Toutes les opérations + profils de rectification, tous cylindres'
AS
SELECT
  o.Numero_Cylindre,
  o.Numero_Montage,
  o.Fabricant,
  o.Cage_Associee,
  o.Rectifieuse,
  o.Rectifieuse_Precedente,
  o.Date_Debut_Operation,
  o.Date_Fin_Operation,
  o.Date_Profil_Apres_Rectification,
  o.Diametre_Centre_Rectification_Precedente,
  o.Diametre_Centre_Avant_Operation,
  o.Diametre_Centre_Apres_Operation,
  o.Usure_Totale,
  o.Usure_Normale,
  o.Usure_Anormale,
  o.Rectification_Totale,
  o.Rectification_Normale,
  o.Rectification_Anormale,
  r.Profil_Apres_Rectification_Index,
  r.Profil_Apres_Rectification_Position_Cylindre_mm,
  r.Profil_Apres_Rectification_Rectification,
  r.Profil_Apres_Rectification_Deviation,
  r.Profil_Avant_Rectification_Index,
  r.Profil_Avant_Rectification_Position_Cylindre_mm,
  r.Profil_Avant_Rectification_Rectification,
  r.Profil_Avant_Rectification_Deviation
FROM ${rsms_catalog}.silver.silver_profiles_operations o
INNER JOIN ${rsms_catalog}.silver.silver_profiles_rectification r
  ON o.Numero_Cylindre = r.Numero_Cylindre
  AND o.Numero_Montage = r.Numero_Montage;

-- Métriques d'usure agrégées par cage du laminoir.
-- Indicateurs : usure totale/normale/anormale, rectification, taux d'usure par tonne,
-- et nombre d'opérations dans/hors tolérance de diamètre.
CREATE OR REFRESH MATERIALIZED VIEW vw_gold_wear_by_stand(
  CONSTRAINT nb_operations_positive EXPECT (nb_operations > 0)
)
COMMENT 'Gold — Usure moyenne par cage (stand)'
AS
SELECT
  Cage_Associee,
  COUNT(*) AS nb_operations,
  ROUND(AVG(Usure_Totale), 4) AS avg_usure_totale,
  ROUND(AVG(Usure_Normale), 4) AS avg_usure_normale,
  ROUND(AVG(Usure_Anormale), 4) AS avg_usure_anormale,
  ROUND(AVG(Rectification_Totale), 4) AS avg_rectification_totale,
  ROUND(AVG(Wear_Per_Ton), 6) AS avg_wear_per_ton,
  COUNT_IF(Diameter_Within_Stand_Tolerance = true) AS in_tolerance,
  COUNT_IF(Diameter_Within_Stand_Tolerance = false) AS out_of_tolerance
FROM ${rsms_catalog}.silver.silver_operations_enriched
GROUP BY Cage_Associee;

-- Comparaison de l'usure par fabricant de cylindres.
-- Permet d'identifier les fabricants dont les cylindres s'usent le plus/moins.
CREATE OR REFRESH MATERIALIZED VIEW vw_gold_wear_by_manufacturer(
  CONSTRAINT nb_operations_positive EXPECT (nb_operations > 0)
)
COMMENT 'Gold — Usure moyenne par fabricant'
AS
SELECT
  Fabricant,
  COUNT(*) AS nb_operations,
  ROUND(AVG(Usure_Totale), 4) AS avg_usure_totale,
  ROUND(AVG(Wear_Per_Ton), 6) AS avg_wear_per_ton,
  ROUND(AVG(Rectification_Totale), 4) AS avg_rectification,
  COUNT(DISTINCT Numero_Cylindre) AS nb_cylindres
FROM ${rsms_catalog}.silver.silver_operations_enriched
GROUP BY Fabricant;

-- Résumé du cycle de vie complet par cylindre.
-- Utilise ROW_NUMBER pour extraire les valeurs de la DERNIÈRE opération (Remaining_Life_Pct,
-- dernier diamètre) au lieu de any_value qui retourne une valeur arbitraire.
-- Les métriques cumulées (usure, rectification) sont agrégées sur toutes les opérations.
CREATE OR REFRESH MATERIALIZED VIEW vw_gold_cylinder_lifecycle(
  CONSTRAINT remaining_life_valid EXPECT (
    Remaining_Life_Pct IS NULL
    OR (Remaining_Life_Pct >= 0 AND Remaining_Life_Pct <= 200)
  )
)
COMMENT 'Gold — Cycle de vie complet par cylindre'
AS
WITH agg AS (
  SELECT
    Numero_Cylindre,
    COUNT(*) AS nb_operations,
    ROUND(SUM(Usure_Totale), 4) AS usure_cumulee,
    ROUND(SUM(Rectification_Totale), 4) AS rectification_cumulee,
    ROUND(AVG(Wear_Per_Ton), 6) AS avg_wear_per_ton,
    MIN(Date_Debut_Operation) AS premiere_operation,
    MAX(Date_Fin_Operation) AS derniere_operation
  FROM ${rsms_catalog}.silver.silver_operations_enriched
  GROUP BY Numero_Cylindre
),
latest AS (
  SELECT
    Numero_Cylindre,
    Fabricant,
    LifeDuration,
    Remaining_Life_Pct,
    Diametre_Centre_Apres_Operation AS dernier_diametre
  FROM (
    SELECT *,
      ROW_NUMBER() OVER (
        PARTITION BY Numero_Cylindre
        ORDER BY Date_Fin_Operation DESC
      ) AS rn
    FROM ${rsms_catalog}.silver.silver_operations_enriched
  )
  WHERE rn = 1
)
SELECT
  a.Numero_Cylindre,
  a.nb_operations,
  l.Fabricant,
  l.LifeDuration,
  a.usure_cumulee,
  a.rectification_cumulee,
  a.avg_wear_per_ton,
  a.premiere_operation,
  a.derniere_operation,
  l.Remaining_Life_Pct,
  l.dernier_diametre
FROM agg a
JOIN latest l ON a.Numero_Cylindre = l.Numero_Cylindre;

-- Résumé de production par montage (campagne).
-- Indicateurs : nombre d'opérations, tonnage prévu/produit, usure moyenne,
-- nombre de cylindres utilisés, et période du montage.
CREATE OR REFRESH MATERIALIZED VIEW vw_gold_mount_production(
  CONSTRAINT not_empty EXPECT (Numero_Montage IS NOT NULL)
)
COMMENT 'Gold — Production et usure par montage'
AS
SELECT
  Numero_Montage,
  COUNT(*) AS nb_operations,
  any_value(Cage_Associee) AS Cage_Associee,
  any_value(TonCoilProduced) AS TonCoilProduced,
  any_value(TonCoilToProduce) AS TonCoilToProduce,
  ROUND(AVG(Usure_Totale), 4) AS avg_usure,
  COUNT(DISTINCT Numero_Cylindre) AS nb_cylindres,
  MIN(Date_Debut_Operation) AS debut,
  MAX(Date_Fin_Operation) AS fin
FROM ${rsms_catalog}.silver.silver_operations_enriched
GROUP BY Numero_Montage;

-- Performance par rectifieuse : nombre d'opérations, rectification moyenne
-- (totale, normale, anormale), nombre de cylindres traités et cages desservies,
-- et période d'activité.
CREATE OR REFRESH MATERIALIZED VIEW vw_gold_machine_performance(
  CONSTRAINT not_empty EXPECT (Rectifieuse IS NOT NULL)
)
COMMENT 'Gold — Performance par rectifieuse (machine)'
AS
SELECT
  Rectifieuse,
  COUNT(*) AS nb_operations,
  ROUND(AVG(Rectification_Totale), 4) AS avg_rectification,
  ROUND(AVG(Rectification_Normale), 4) AS avg_rectification_normale,
  ROUND(AVG(Rectification_Anormale), 4) AS avg_rectification_anormale,
  COUNT(DISTINCT Numero_Cylindre) AS nb_cylindres,
  COUNT(DISTINCT Cage_Associee) AS nb_cages,
  MIN(Date_Debut_Operation) AS premiere_operation,
  MAX(Date_Fin_Operation) AS derniere_operation
FROM ${rsms_catalog}.silver.silver_operations_enriched
GROUP BY Rectifieuse;
