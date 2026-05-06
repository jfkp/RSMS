-- =============================================================================
-- Gold Layer — Lakeflow SDP Pipeline
-- Schéma étoile (dimensions + faits) + vues analytiques agrégées
-- dans ${rsms_catalog}.gold
-- Lectures cross-pipeline : ${rsms_catalog}.silver.silver_X
-- ${rsms_catalog} est résolu via la configuration pipeline (databricks.yml).
-- =============================================================================

-- ═══════════════════════════════════════════════════════════════════════════════
-- DIMENSIONS — Tables temporelles partagées (conformed dimensions)
-- ═══════════════════════════════════════════════════════════════════════════════

-- Dimension date : dates distinctes extraites des 3 colonnes timestamp d'opérations.
-- Clé : date_id (YYYYMMDD entier). Composantes : année, mois, jour, trimestre, semaine.
CREATE OR REFRESH MATERIALIZED VIEW dim_date(
  CONSTRAINT date_id_not_null EXPECT (date_id IS NOT NULL)
)
COMMENT 'Gold — Dimension date : dates distinctes + composantes temporelles'
AS
WITH all_dates AS (
  SELECT to_date(Date_Debut_Operation) AS date_complete
  FROM ${rsms_catalog}.silver.silver_profiles_operations
  UNION
  SELECT to_date(Date_Fin_Operation)
  FROM ${rsms_catalog}.silver.silver_profiles_operations
  UNION
  SELECT to_date(Date_Profil_Apres_Rectification)
  FROM ${rsms_catalog}.silver.silver_profiles_operations
)
SELECT
  date_complete,
  year(date_complete) * 10000 + month(date_complete) * 100 + day(date_complete) AS date_id,
  year(date_complete) AS annee,
  month(date_complete) AS mois,
  day(date_complete) AS jour,
  quarter(date_complete) AS trimestre,
  dayofweek(date_complete) AS jour_semaine,
  weekofyear(date_complete) AS semaine
FROM all_dates
WHERE date_complete IS NOT NULL;

-- Dimension temps : triplets (heure, minute, seconde) distincts.
-- Clé : time_id (secondes depuis minuit).
CREATE OR REFRESH MATERIALIZED VIEW dim_time(
  CONSTRAINT time_id_not_null EXPECT (time_id IS NOT NULL)
)
COMMENT 'Gold — Dimension temps : triplets (heure, minute, seconde) distincts'
AS
WITH all_times AS (
  SELECT hour(Date_Debut_Operation) AS heure, minute(Date_Debut_Operation) AS mn, second(Date_Debut_Operation) AS sec
  FROM ${rsms_catalog}.silver.silver_profiles_operations
  UNION
  SELECT hour(Date_Fin_Operation), minute(Date_Fin_Operation), second(Date_Fin_Operation)
  FROM ${rsms_catalog}.silver.silver_profiles_operations
  UNION
  SELECT hour(Date_Profil_Apres_Rectification), minute(Date_Profil_Apres_Rectification), second(Date_Profil_Apres_Rectification)
  FROM ${rsms_catalog}.silver.silver_profiles_operations
)
SELECT
  heure,
  mn AS minute,
  sec AS seconde,
  heure * 3600 + mn * 60 + sec AS time_id
FROM all_times
WHERE heure IS NOT NULL;

-- ═══════════════════════════════════════════════════════════════════════════════
-- TABLES DE FAIT — Star schema core
-- ═══════════════════════════════════════════════════════════════════════════════

-- Fait opérations : 1 ligne par opération, 6 FK vers dim_date + dim_time
-- (3 dates × 2 granularités date/heure).
CREATE OR REFRESH MATERIALIZED VIEW fact_profiles_operations(
  CONSTRAINT has_cylinder EXPECT (Numero_Cylindre IS NOT NULL) ON VIOLATION FAIL UPDATE,
  CONSTRAINT has_montage EXPECT (Numero_Montage IS NOT NULL) ON VIOLATION FAIL UPDATE
)
COMMENT 'Gold — Fait : 1 ligne par opération, 6 FK vers dim_date + dim_time'
AS
SELECT
  o.Numero_Cylindre, o.Fabricant, o.Rectifieuse,
  o.Cage_Associee, o.Numero_Montage,
  o.Rectifieuse_Precedente,
  o.Date_Debut_Operation, o.Date_Fin_Operation,
  o.Date_Profil_Apres_Rectification,
  o.Diametre_Centre_Rectification_Precedente,
  o.Diametre_Centre_Avant_Operation,
  o.Diametre_Centre_Apres_Operation,
  o.Usure_Totale, o.Usure_Normale, o.Usure_Anormale,
  o.Rectification_Totale, o.Rectification_Normale,
  o.Rectification_Anormale,
  -- 6 FK vers dimensions
  d1.date_id AS date_debut_id,
  d2.date_id AS date_fin_id,
  d3.date_id AS date_profil_apres_rect_id,
  t1.time_id AS time_debut_id,
  t2.time_id AS time_fin_id,
  t3.time_id AS time_profil_apres_rect_id
FROM ${rsms_catalog}.silver.silver_profiles_operations o
LEFT JOIN dim_date d1 ON to_date(o.Date_Debut_Operation) = d1.date_complete
LEFT JOIN dim_date d2 ON to_date(o.Date_Fin_Operation) = d2.date_complete
LEFT JOIN dim_date d3 ON to_date(o.Date_Profil_Apres_Rectification) = d3.date_complete
LEFT JOIN dim_time t1 ON hour(o.Date_Debut_Operation) = t1.heure
  AND minute(o.Date_Debut_Operation) = t1.minute
  AND second(o.Date_Debut_Operation) = t1.seconde
LEFT JOIN dim_time t2 ON hour(o.Date_Fin_Operation) = t2.heure
  AND minute(o.Date_Fin_Operation) = t2.minute
  AND second(o.Date_Fin_Operation) = t2.seconde
LEFT JOIN dim_time t3 ON hour(o.Date_Profil_Apres_Rectification) = t3.heure
  AND minute(o.Date_Profil_Apres_Rectification) = t3.minute
  AND second(o.Date_Profil_Apres_Rectification) = t3.seconde;

-- Fait profils de rectification : 1 ligne par point de mesure.
-- FK vers fact_profiles_operations via (Numero_Cylindre, Numero_Montage).
CREATE OR REFRESH MATERIALIZED VIEW fact_profiles_rectification(
  CONSTRAINT has_cylinder EXPECT (Numero_Cylindre IS NOT NULL) ON VIOLATION FAIL UPDATE,
  CONSTRAINT has_montage EXPECT (Numero_Montage IS NOT NULL) ON VIOLATION FAIL UPDATE,
  CONSTRAINT has_index EXPECT (Profil_Apres_Rectification_Index IS NOT NULL)
)
COMMENT 'Gold — Fait : 1 ligne par point de mesure profil. FK vers fact_profiles_operations.'
AS
SELECT
  Numero_Cylindre,
  Numero_Montage,
  Profil_Apres_Rectification_Index,
  Profil_Apres_Rectification_Position_Cylindre_mm,
  Profil_Apres_Rectification_Rectification,
  Profil_Apres_Rectification_Deviation,
  Profil_Avant_Rectification_Index,
  Profil_Avant_Rectification_Position_Cylindre_mm,
  Profil_Avant_Rectification_Rectification,
  Profil_Avant_Rectification_Deviation
FROM ${rsms_catalog}.silver.silver_profiles_rectification;

-- ═══════════════════════════════════════════════════════════════════════════════
-- VUES ANALYTIQUES — Lectures directes depuis silver (pas de multiplication 1:N)
-- ═══════════════════════════════════════════════════════════════════════════════

-- Vue opérations : 1 ligne par opération (remplace vw_cylinder_all qui causait 1:N).
-- Pas de join avec rectification → pas de multiplication.
CREATE OR REFRESH MATERIALIZED VIEW vw_gold_operations(
  CONSTRAINT not_empty EXPECT (Numero_Cylindre IS NOT NULL)
)
COMMENT 'Gold — 1 ligne par opération (Numero_Cylindre, Numero_Montage). Remplace vw_cylinder_all.'
AS
SELECT
  Numero_Cylindre,
  Numero_Montage,
  Fabricant,
  Cage_Associee,
  Rectifieuse,
  Rectifieuse_Precedente,
  Date_Debut_Operation,
  Date_Fin_Operation,
  Date_Profil_Apres_Rectification,
  Diametre_Centre_Rectification_Precedente,
  Diametre_Centre_Avant_Operation,
  Diametre_Centre_Apres_Operation,
  Usure_Totale,
  Usure_Normale,
  Usure_Anormale,
  Rectification_Totale,
  Rectification_Normale,
  Rectification_Anormale
FROM ${rsms_catalog}.silver.silver_profiles_operations
ORDER BY Numero_Cylindre, Date_Debut_Operation;

-- Vue profils : 1 ligne par point de mesure profil.
-- FK vers vw_gold_operations via (Numero_Cylindre, Numero_Montage).
CREATE OR REFRESH MATERIALIZED VIEW vw_gold_profiles(
  CONSTRAINT has_index EXPECT (Profil_Apres_Rectification_Index IS NOT NULL)
)
COMMENT 'Gold — 1 ligne par point de mesure profil. FK vers vw_gold_operations.'
AS
SELECT
  Numero_Cylindre,
  Numero_Montage,
  Profil_Apres_Rectification_Index,
  Profil_Apres_Rectification_Position_Cylindre_mm,
  Profil_Apres_Rectification_Rectification,
  Profil_Apres_Rectification_Deviation,
  Profil_Avant_Rectification_Index,
  Profil_Avant_Rectification_Position_Cylindre_mm,
  Profil_Avant_Rectification_Rectification,
  Profil_Avant_Rectification_Deviation
FROM ${rsms_catalog}.silver.silver_profiles_rectification
ORDER BY Numero_Cylindre, Numero_Montage, Profil_Apres_Rectification_Index;

-- Vue violations de tolérance : opérations hors tolérance de diamètre.
-- Calcule ecart_vs_min et ecart_vs_max pour analyse des dérives.
CREATE OR REFRESH MATERIALIZED VIEW vw_gold_tolerance_violations(
  CONSTRAINT has_violation EXPECT (ecart_vs_min < 0 OR ecart_vs_max < 0)
)
COMMENT 'Gold — Opérations hors tolérance (Diameter_Within_Stand_Tolerance = false)'
AS
SELECT
  Numero_Cylindre, Fabricant, Cage_Associee, Numero_Montage, Rectifieuse,
  Date_Debut_Operation, Date_Fin_Operation,
  Diametre_Centre_Avant_Operation, Diametre_Centre_Apres_Operation,
  ROUND(CAST(MinDiameterWorkingRollTop AS DOUBLE), 3) AS tolerance_min,
  ROUND(CAST(MaxDiameterWorkingRollTop AS DOUBLE), 3) AS tolerance_max,
  Usure_Totale, Usure_Anormale,
  Rectification_Totale, Rectification_Anormale,
  Machine_Global_Name AS rectifieuse_nom,
  RollMinDiamCapability AS capacite_min_rectifieuse,
  RollMaxDiamCapability AS capacite_max_rectifieuse,
  ROUND(Diametre_Centre_Apres_Operation - CAST(MinDiameterWorkingRollTop AS DOUBLE), 3) AS ecart_vs_min,
  ROUND(Diametre_Centre_Apres_Operation - CAST(MaxDiameterWorkingRollTop AS DOUBLE), 3) AS ecart_vs_max
FROM ${rsms_catalog}.silver.silver_operations_enriched
WHERE Diameter_Within_Stand_Tolerance = false
ORDER BY Date_Debut_Operation DESC;

-- ═══════════════════════════════════════════════════════════════════════════════
-- VUES AGRÉGÉES — Métriques par dimension d'analyse (ENRICHIES — alignées classic)
-- ═══════════════════════════════════════════════════════════════════════════════

-- Métriques d'usure agrégées par cage du laminoir.
-- Enrichi : Stand_Business_Id, nb_cylindres, avg_rectification_anormale,
-- nb_hors_tolerance, premiere/derniere_operation.
CREATE OR REFRESH MATERIALIZED VIEW vw_gold_wear_by_stand(
  CONSTRAINT nb_operations_positive EXPECT (nb_operations > 0)
)
COMMENT 'Gold — Usure moyenne par cage (stand) — enrichi'
AS
SELECT
  Cage_Associee,
  Stand_Business_Id,
  COUNT(*) AS nb_operations,
  COUNT(DISTINCT Numero_Cylindre) AS nb_cylindres,
  ROUND(AVG(Usure_Totale), 4) AS avg_usure_totale,
  ROUND(AVG(Usure_Normale), 4) AS avg_usure_normale,
  ROUND(AVG(Usure_Anormale), 4) AS avg_usure_anormale,
  ROUND(AVG(Rectification_Totale), 4) AS avg_rectification_totale,
  ROUND(AVG(Rectification_Anormale), 4) AS avg_rectification_anormale,
  ROUND(AVG(Wear_Per_Ton), 8) AS avg_wear_per_ton,
  COUNT_IF(Diameter_Within_Stand_Tolerance = false) AS nb_hors_tolerance,
  MIN(Date_Debut_Operation) AS premiere_operation,
  MAX(Date_Fin_Operation) AS derniere_operation
FROM ${rsms_catalog}.silver.silver_operations_enriched
GROUP BY Cage_Associee, Stand_Business_Id
ORDER BY Cage_Associee;

-- Comparaison de l'usure par fabricant de cylindres.
-- Enrichi : Manufacturer_SAP_Code, IsRollManufacturer, avg_usure_normale/anormale,
-- avg_remaining_life_pct, avg_life_duration, nb_reclamations.
CREATE OR REFRESH MATERIALIZED VIEW vw_gold_wear_by_manufacturer(
  CONSTRAINT nb_operations_positive EXPECT (nb_operations > 0)
)
COMMENT 'Gold — Usure moyenne par fabricant — enrichi (SAP, réclamations, durée de vie)'
AS
SELECT
  Fabricant,
  any_value(Manufacturer_SAP_Code) AS Manufacturer_SAP_Code,
  any_value(IsRollManufacturer) AS IsRollManufacturer,
  COUNT(*) AS nb_operations,
  COUNT(DISTINCT Numero_Cylindre) AS nb_cylindres,
  ROUND(AVG(Usure_Totale), 4) AS avg_usure_totale,
  ROUND(AVG(Usure_Normale), 4) AS avg_usure_normale,
  ROUND(AVG(Usure_Anormale), 4) AS avg_usure_anormale,
  ROUND(AVG(Rectification_Totale), 4) AS avg_rectification_totale,
  ROUND(AVG(Rectification_Anormale), 4) AS avg_rectification_anormale,
  ROUND(AVG(Wear_Per_Ton), 8) AS avg_wear_per_ton,
  ROUND(AVG(LifeDuration), 1) AS avg_life_duration,
  ROUND(AVG(Remaining_Life_Pct), 2) AS avg_remaining_life_pct,
  COUNT_IF(HasClaim = true) AS nb_reclamations,
  MIN(Date_Debut_Operation) AS premiere_operation,
  MAX(Date_Fin_Operation) AS derniere_operation
FROM ${rsms_catalog}.silver.silver_operations_enriched
GROUP BY Fabricant
ORDER BY nb_operations DESC;

-- Résumé du cycle de vie complet par cylindre.
-- Enrichi : Cylinder_IsActive, HasClaim, nb_cages, nb_rectifieuses, nb_montages,
-- diametre_min/max, nb_hors_tolerance.
CREATE OR REFRESH MATERIALIZED VIEW vw_gold_cylinder_lifecycle(
  CONSTRAINT remaining_life_valid EXPECT (
    Remaining_Life_Pct IS NULL
    OR (Remaining_Life_Pct >= 0 AND Remaining_Life_Pct <= 200)
  )
)
COMMENT 'Gold — Cycle de vie complet par cylindre — enrichi (cages, rectifieuses, diamètres)'
AS
SELECT
  Numero_Cylindre,
  any_value(Fabricant) AS Fabricant,
  any_value(Cylinder_IsActive) AS Cylinder_IsActive,
  any_value(HasClaim) AS HasClaim,
  any_value(LifeDuration) AS LifeDuration,
  COUNT(*) AS nb_operations,
  COUNT(DISTINCT Cage_Associee) AS nb_cages_utilisees,
  COUNT(DISTINCT Rectifieuse) AS nb_rectifieuses,
  COUNT(DISTINCT Numero_Montage) AS nb_montages,
  ROUND(SUM(Usure_Totale), 4) AS usure_cumulee,
  ROUND(SUM(Rectification_Totale), 4) AS rectification_cumulee,
  ROUND(AVG(Usure_Totale), 4) AS avg_usure_par_operation,
  ROUND(AVG(Wear_Per_Ton), 8) AS avg_wear_per_ton,
  MIN(Diametre_Centre_Apres_Operation) AS diametre_min_atteint,
  MAX(Diametre_Centre_Avant_Operation) AS diametre_max_observe,
  ROUND(MIN(Remaining_Life_Pct), 2) AS Remaining_Life_Pct,
  LAST_VALUE(Diametre_Centre_Apres_Operation) IGNORE NULLS AS dernier_diametre,
  COUNT_IF(Diameter_Within_Stand_Tolerance = false) AS nb_hors_tolerance,
  MIN(Date_Debut_Operation) AS premiere_operation,
  MAX(Date_Fin_Operation) AS derniere_operation
FROM (
  SELECT * FROM ${rsms_catalog}.silver.silver_operations_enriched
  ORDER BY Date_Fin_Operation
)
GROUP BY Numero_Cylindre
ORDER BY nb_operations DESC;

-- Résumé de production par montage (campagne).
-- Enrichi : dates réelles, cadences, NbFurnaces, IsRealized, avg_wear_per_ton, nb_hors_tolerance.
CREATE OR REFRESH MATERIALIZED VIEW vw_gold_mount_production(
  CONSTRAINT not_empty EXPECT (Numero_Montage IS NOT NULL)
)
COMMENT 'Gold — Production et usure par montage — enrichi (cadences, fours, réalisation)'
AS
SELECT
  Numero_Montage,
  any_value(Cage_Associee) AS Cage_Associee,
  any_value(RealStartDate) AS date_debut_montage,
  any_value(RealEndDate) AS date_fin_montage,
  any_value(TonCoilToProduce) AS tonnage_prevu,
  any_value(TonCoilProduced) AS tonnage_produit,
  any_value(PlannedCadency) AS cadence_prevue,
  any_value(RealCadency) AS cadence_reelle,
  any_value(NbFurnaces) AS nb_fours,
  any_value(IsRealized) AS montage_realise,
  COUNT(*) AS nb_operations,
  COUNT(DISTINCT Numero_Cylindre) AS nb_cylindres,
  ROUND(AVG(Usure_Totale), 4) AS avg_usure_totale,
  ROUND(AVG(Rectification_Totale), 4) AS avg_rectification_totale,
  ROUND(AVG(Wear_Per_Ton), 8) AS avg_wear_per_ton,
  COUNT_IF(Diameter_Within_Stand_Tolerance = false) AS nb_hors_tolerance,
  MIN(Date_Debut_Operation) AS debut,
  MAX(Date_Fin_Operation) AS fin
FROM ${rsms_catalog}.silver.silver_operations_enriched
GROUP BY Numero_Montage
ORDER BY Numero_Montage DESC;

-- Performance par rectifieuse.
-- Enrichi : Machine_Global_Name, Machine_IsActive, capacités diamètre,
-- pct_rectification_anormale, nb_hors_tolerance.
CREATE OR REFRESH MATERIALIZED VIEW vw_gold_machine_performance(
  CONSTRAINT not_empty EXPECT (Rectifieuse IS NOT NULL)
)
COMMENT 'Gold — Performance par rectifieuse — enrichi (capacités, % anomalie, tolérance)'
AS
SELECT
  Rectifieuse,
  any_value(Machine_Global_Name) AS rectifieuse_nom,
  any_value(Machine_IsActive) AS rectifieuse_active,
  ROUND(CAST(any_value(RollMinDiamCapability) AS DOUBLE), 3) AS capacite_min_diametre,
  ROUND(CAST(any_value(RollMaxDiamCapability) AS DOUBLE), 3) AS capacite_max_diametre,
  COUNT(*) AS nb_operations,
  COUNT(DISTINCT Numero_Cylindre) AS nb_cylindres,
  COUNT(DISTINCT Cage_Associee) AS nb_cages,
  ROUND(AVG(Rectification_Totale), 4) AS avg_rectification,
  ROUND(AVG(Rectification_Normale), 4) AS avg_rectification_normale,
  ROUND(AVG(Rectification_Anormale), 4) AS avg_rectification_anormale,
  ROUND(AVG(Rectification_Anormale) / NULLIF(AVG(Rectification_Totale), 0) * 100, 2) AS pct_rectification_anormale,
  COUNT_IF(Diameter_Within_Stand_Tolerance = false) AS nb_hors_tolerance,
  MIN(Date_Debut_Operation) AS premiere_operation,
  MAX(Date_Fin_Operation) AS derniere_operation
FROM ${rsms_catalog}.silver.silver_operations_enriched
GROUP BY Rectifieuse
ORDER BY nb_operations DESC;
