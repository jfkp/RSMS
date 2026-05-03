-- =============================================================================
-- Silver Layer — Lakeflow SDP Pipeline
-- Données nettoyées, dédupliquées et enrichies dans ${rsms_catalog}.silver
-- Lectures cross-pipeline : ${rsms_catalog}.bronze.raw_X
-- Lectures intra-pipeline : référence directe silver_X
-- ${rsms_catalog} est résolu via la configuration pipeline (databricks.yml).
-- =============================================================================

-- Nettoyage du référentiel des cages : déduplication par clé métier (Stand_Name),
-- renommage des colonnes d'affichage (LocalDisplayText → Stand_Name, etc.)
-- et remplacement des NULL textuels par 'Unknown'.
-- QUALIFY ROW_NUMBER garde la ligne avec le plus grand Id pour chaque Stand_Name.
CREATE OR REFRESH MATERIALIZED VIEW silver_stands(
  CONSTRAINT id_not_zero EXPECT (Id != 0)
)
COMMENT 'Silver — Stands reference (dedup by Stand_Name, cleaned, renamed)'
AS SELECT
  * EXCEPT (LocalDisplayText, GlobalDisplayText, BusinessId, SAPCode),
  COALESCE(LocalDisplayText, 'Unknown') AS Stand_Name,
  COALESCE(GlobalDisplayText, 'Unknown') AS Stand_Global_Name,
  COALESCE(BusinessId, 'Unknown') AS Stand_Business_Id,
  COALESCE(SAPCode, 'Unknown') AS Stand_SAP_Code
FROM ${rsms_catalog}.bronze.raw_stands
WHERE Id IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY COALESCE(LocalDisplayText, 'Unknown') ORDER BY Id DESC) = 1;

-- Nettoyage du référentiel des montages : déduplication, filtrage Id null et non-numérique,
-- et cast des colonnes de tonnage (DECIMAL → DOUBLE) pour les calculs d'usure.
-- try_cast filtre les lignes corrompues (ex: Id = "F5 > 695 ,F6<745").
-- Note : Id est la clé naturelle de mounts, SELECT DISTINCT suffit.
CREATE OR REFRESH MATERIALIZED VIEW silver_mounts(
  CONSTRAINT id_not_zero EXPECT (Id != 0)
)
COMMENT 'Silver — Mounts reference (dedup, cleaned, cast)'
AS SELECT DISTINCT
  * EXCEPT (TonCoilToProduce, TonCoilProduced),
  CAST(TonCoilToProduce AS DOUBLE) AS TonCoilToProduce,
  CAST(TonCoilProduced AS DOUBLE) AS TonCoilProduced
FROM ${rsms_catalog}.bronze.raw_mounts
WHERE try_cast(Id AS INT) IS NOT NULL;

-- Nettoyage du référentiel des fabricants : déduplication par clé métier (Manufacturer_Global_Name),
-- renommage des colonnes d'affichage (LocalDisplayText → Manufacturer_Name, etc.)
-- et remplacement des NULL textuels par 'Unknown'.
-- QUALIFY ROW_NUMBER garde la ligne avec le plus grand Id pour chaque Manufacturer_Global_Name.
CREATE OR REFRESH MATERIALIZED VIEW silver_manufacturers(
  CONSTRAINT id_not_zero EXPECT (Id != 0)
)
COMMENT 'Silver — Manufacturers reference (dedup by Manufacturer_Global_Name, cleaned, renamed)'
AS SELECT
  * EXCEPT (LocalDisplayText, GlobalDisplayText, SAPCode),
  COALESCE(LocalDisplayText, 'Unknown') AS Manufacturer_Name,
  COALESCE(GlobalDisplayText, 'Unknown') AS Manufacturer_Global_Name,
  COALESCE(SAPCode, 'Unknown') AS Manufacturer_SAP_Code
FROM ${rsms_catalog}.bronze.raw_manufacters
WHERE Id IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY COALESCE(GlobalDisplayText, 'Unknown') ORDER BY Id DESC) = 1;

-- Nettoyage du référentiel des rectifieuses : déduplication par clé métier (Machine_Name),
-- renommage des colonnes d'affichage (LocalDisplayText → Machine_Name, etc.)
-- et remplacement des NULL textuels par 'Unknown'.
-- QUALIFY ROW_NUMBER garde la ligne avec le plus grand Id pour chaque Machine_Name.
CREATE OR REFRESH MATERIALIZED VIEW silver_machines(
  CONSTRAINT id_not_zero EXPECT (Id != 0)
)
COMMENT 'Silver — Machines reference (dedup by Machine_Name, cleaned, renamed)'
AS SELECT
  * EXCEPT (LocalDisplayText, GlobalDisplayText, SAPCode),
  COALESCE(LocalDisplayText, 'Unknown') AS Machine_Name,
  COALESCE(GlobalDisplayText, 'Unknown') AS Machine_Global_Name,
  COALESCE(SAPCode, 'Unknown') AS Machine_SAP_Code
FROM ${rsms_catalog}.bronze.raw_machines
WHERE Id IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY COALESCE(LocalDisplayText, 'Unknown') ORDER BY Id DESC) = 1;

-- Nettoyage des données maîtres SAP cylindres : déduplication par clé métier (Numero_Cylindre),
-- renommage BusinessItemIdentifier → Numero_Cylindre (clé de jointure principale),
-- et cast de LifeDuration, InitialPrice, SAPMinimeterValue en DOUBLE.
-- Note : InitalPrice corrigé en InitialPrice (typo source).
-- QUALIFY ROW_NUMBER garde la ligne avec le plus grand Id pour chaque Numero_Cylindre.
CREATE OR REFRESH MATERIALIZED VIEW silver_cylinders(
  CONSTRAINT id_not_zero EXPECT (Id != 0)
)
COMMENT 'Silver — Cylinders from SAP items (dedup by Numero_Cylindre, cleaned, renamed)'
AS SELECT
  * EXCEPT (BusinessItemIdentifier, LifeDuration, InitalPrice, SAPMinimeterValue),
  BusinessItemIdentifier AS Numero_Cylindre,
  CAST(LifeDuration AS DOUBLE) AS LifeDuration,
  CAST(InitalPrice AS DOUBLE) AS InitialPrice,
  CAST(SAPMinimeterValue AS DOUBLE) AS SAPMinimeterValue
FROM ${rsms_catalog}.bronze.raw_SAPitems
WHERE Id IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY BusinessItemIdentifier ORDER BY Id DESC) = 1;

-- Extraction des métadonnées d'opérations depuis les profils bruts (streaming).
-- Sélectionne les 18 colonnes de métadonnées (cylindre, fabricant, dates, usure, rectification...)
-- et filtre les lignes où les deux clés de jointure sont renseignées (AND, pas OR).
CREATE OR REFRESH STREAMING TABLE silver_profiles_operations(
  CONSTRAINT has_cylinder EXPECT (Numero_Cylindre IS NOT NULL),
  CONSTRAINT has_montage EXPECT (Numero_Montage IS NOT NULL)
)
COMMENT 'Silver — Operation metadata extracted from profile CSVs (streaming)'
AS SELECT
  Numero_Cylindre, Fabricant,
  Date_Debut_Operation, Date_Fin_Operation,
  Rectifieuse, Cage_Associee, Numero_Montage,
  Diametre_Centre_Rectification_Precedente,
  Diametre_Centre_Avant_Operation,
  Diametre_Centre_Apres_Operation,
  Usure_Totale, Usure_Normale, Usure_Anormale,
  Rectification_Totale, Rectification_Normale, Rectification_Anormale,
  Date_Profil_Apres_Rectification,
  Rectifieuse_Precedente
FROM STREAM(${rsms_catalog}.bronze.raw_profiles)
WHERE Numero_Cylindre IS NOT NULL
  AND Numero_Montage IS NOT NULL;

-- Extraction des points de mesure de profil (avant/après rectification) depuis les profils bruts.
-- Utilise un FLOW avec stream-stream join pour propager les métadonnées
-- (Numero_Cylindre, Numero_Montage) de la première ligne de chaque fichier
-- vers toutes les lignes de mesures du même fichier (_source_filename).
-- Filtre sur r : exclut les lignes d'en-tête (sans index de profil).
CREATE OR REFRESH STREAMING TABLE silver_profiles_rectification(
  CONSTRAINT has_cylinder EXPECT (Numero_Cylindre IS NOT NULL),
  CONSTRAINT has_montage EXPECT (Numero_Montage IS NOT NULL)
)
COMMENT 'Silver — Rectification profile measurements with cylinder/montage (streaming)';

CREATE FLOW rectification_with_metadata
AS INSERT INTO silver_profiles_rectification BY NAME
SELECT
  r.Profil_Apres_Rectification_Index,
  r.Profil_Apres_Rectification_Position_Cylindre_mm,
  r.Profil_Apres_Rectification_Rectification,
  r.Profil_Apres_Rectification_Deviation,
  r.Profil_Avant_Rectification_Index,
  r.Profil_Avant_Rectification_Position_Cylindre_mm,
  r.Profil_Avant_Rectification_Rectification,
  r.Profil_Avant_Rectification_Deviation,
  m.Numero_Cylindre,
  m.Numero_Montage
FROM STREAM(${rsms_catalog}.bronze.raw_profiles) r
INNER JOIN STREAM(${rsms_catalog}.bronze.raw_profiles) m
  ON r._source_filename = m._source_filename
WHERE m.Numero_Cylindre IS NOT NULL
  AND m.Numero_Montage IS NOT NULL
  AND r.Profil_Apres_Rectification_Index IS NOT NULL;

-- Table de faits dénormalisée : jointure des opérations de rectification avec les 5 référentiels silver.
-- LEFT JOINs : mounts (tonnage, cadence), stands (tolérances diamètre), manufacturers,
--              machines (capacités), cylinders (durée de vie SAP).
-- Colonnes calculées :
--   - Wear_Per_Ton : taux d'usure normalisé par tonne produite
--   - Remaining_Life_Pct : durée de vie restante estimée (%) — CUMULATIF par cylindre
--   - Diameter_Within_Stand_Tolerance : true si diamètre après opération dans les tolérances de la cage
CREATE OR REFRESH MATERIALIZED VIEW silver_operations_enriched(
  CONSTRAINT wear_per_ton_positive EXPECT (Wear_Per_Ton IS NULL OR Wear_Per_Ton >= 0),
  CONSTRAINT remaining_life_valid EXPECT (
    Remaining_Life_Pct IS NULL
    OR Remaining_Life_Pct <= 100
  )
)
COMMENT 'Silver — Operations enriched with stands, mounts, manufacturers, machines, cylinders'
AS
SELECT
  o.*,
  m.RealStartDate, m.RealEndDate,
  m.PlannedCadency, m.RealCadency,
  m.TonCoilToProduce, m.TonCoilProduced,
  m.NbFurnaces, m.IsRealized,
  s.Stand_Business_Id,
  s.MinDiameterWorkingRollTop, s.MaxDiameterWorkingRollTop,
  s.MinDiameterWorkingRollBottom, s.MaxDiameterWorkingRollBottom,
  s.MaxDiffDiamWorkingRoll,
  s.PassLineTheorical, s.PassLineToleranceMin, s.PassLineToleranceMax,
  s.StandCategoryId, s.Reversible,
  mf.Manufacturer_SAP_Code,
  mf.IsRollManufacturer, mf.IsBearingManufacturer,
  mf.IsGrindWheelManufacturer, mf.IsChockManufacturer,
  mc.Machine_Global_Name,
  mc.RollMaxDiamCapability, mc.RollMinDiamCapability,
  mc.RollMaxLengthCapability, mc.RollMinLengthCapability,
  mc.IsActive AS Machine_IsActive,
  cy.LifeDuration,
  cy.SAPEquipmentNumber, cy.SAPMaterialNumber, cy.SAPSerialNumber,
  cy.ManufacturerId,
  cy.IsActive AS Cylinder_IsActive, cy.HasClaim,
  CASE WHEN m.TonCoilProduced > 0
    THEN ROUND(o.Usure_Totale / m.TonCoilProduced, 6)
  END AS Wear_Per_Ton,
  CASE WHEN cy.LifeDuration IS NOT NULL AND cy.LifeDuration > 0
    THEN ROUND((1 - SUM(o.Rectification_Totale) OVER (
      PARTITION BY o.Numero_Cylindre
      ORDER BY o.Date_Debut_Operation
    ) / cy.LifeDuration) * 100, 2)
  END AS Remaining_Life_Pct,
  CASE WHEN s.MinDiameterWorkingRollTop IS NOT NULL AND s.MaxDiameterWorkingRollTop IS NOT NULL
    THEN o.Diametre_Centre_Apres_Operation >= CAST(s.MinDiameterWorkingRollTop AS DOUBLE)
         AND o.Diametre_Centre_Apres_Operation <= CAST(s.MaxDiameterWorkingRollTop AS DOUBLE)
  END AS Diameter_Within_Stand_Tolerance
FROM silver_profiles_operations o
LEFT JOIN silver_mounts m ON o.Numero_Montage = CAST(m.Id AS STRING)
LEFT JOIN silver_stands s ON o.Cage_Associee = s.Stand_Name
LEFT JOIN silver_manufacturers mf ON o.Fabricant = mf.Manufacturer_Global_Name
LEFT JOIN silver_machines mc ON o.Rectifieuse = mc.Machine_Name
LEFT JOIN silver_cylinders cy ON o.Numero_Cylindre = cy.Numero_Cylindre;
