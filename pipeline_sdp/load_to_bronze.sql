-- =============================================================================
-- Bronze Layer — Lakeflow SDP Pipeline
-- Ingestion des CSV depuis les Unity Catalog Volumes vers ${rsms_catalog}.bronze
-- Note : les CSV ont un espace en fin de dernière colonne (artefact d'export).
--        Chaque table renomme cette colonne pour supprimer l'espace.
-- ${rsms_catalog} = catalog cible des tables (peut etre fe_med_stg en staging).
-- ${rsms_volume_catalog} = catalog des Volumes source (toujours fe_med_prd).
-- ${rsms_volume_schema}, ${rsms_volume_ref}, ${rsms_volume_profiles},
-- ${rsms_landing_subfolder} sont resolus via la configuration pipeline.
-- =============================================================================

-- Ingestion batch du référentiel des cages (stands) depuis le fichier CSV.
-- Lecture via read_files() avec inférence de types. Expectation : Id non null.
-- Fix trailing space : StandTypeId  → StandTypeId
CREATE OR REFRESH MATERIALIZED VIEW raw_stands(
  CONSTRAINT id_not_null EXPECT (Id IS NOT NULL)
)
COMMENT 'Bronze — Stands reference (RSMS_Ref_Stands.csv)'
AS SELECT
  * EXCEPT (`StandTypeId `),
  `StandTypeId ` AS StandTypeId
FROM read_files(
  '/Volumes/${rsms_volume_catalog}/${rsms_volume_schema}/${rsms_volume_ref}/RSMS_Ref_Stands.csv',
  format => 'csv', header => true, delimiter => ';', inferColumnTypes => true
);

-- Ingestion batch du référentiel des montages (campagnes de production).
-- Expectations : Id non null et Id différent de 0.
-- Fix trailing space : IsRealized  → IsRealized
CREATE OR REFRESH MATERIALIZED VIEW raw_mounts(
  CONSTRAINT id_not_null EXPECT (Id IS NOT NULL),
  CONSTRAINT id_not_zero EXPECT (Id != 0 OR Id IS NULL)
)
COMMENT 'Bronze — Mounts reference (RSMS_Ref_Mounts.csv)'
AS SELECT
  * EXCEPT (`IsRealized `),
  `IsRealized ` AS IsRealized
FROM read_files(
  '/Volumes/${rsms_volume_catalog}/${rsms_volume_schema}/${rsms_volume_ref}/RSMS_Ref_Mounts.csv',
  format => 'csv', header => true, delimiter => ';', inferColumnTypes => true
);

-- Ingestion batch du référentiel des fabricants de cylindres et équipements.
-- Expectation : Id non null.
-- Fix trailing space : IsMachineManufacturer  → IsMachineManufacturer
CREATE OR REFRESH MATERIALIZED VIEW raw_manufacters(
  CONSTRAINT id_not_null EXPECT (Id IS NOT NULL)
)
COMMENT 'Bronze — Manufacturers reference (RSMS_Ref_Manufacturers.csv)'
AS SELECT
  * EXCEPT (`IsMachineManufacturer `),
  `IsMachineManufacturer ` AS IsMachineManufacturer
FROM read_files(
  '/Volumes/${rsms_volume_catalog}/${rsms_volume_schema}/${rsms_volume_ref}/RSMS_Ref_Manufacturers.csv',
  format => 'csv', header => true, delimiter => ';', inferColumnTypes => true
);

-- Ingestion batch du référentiel des rectifieuses (machines de rectification).
-- Expectation : Id non null.
-- Fix trailing space : ManufacturerId  → ManufacturerId
CREATE OR REFRESH MATERIALIZED VIEW raw_machines(
  CONSTRAINT id_not_null EXPECT (Id IS NOT NULL)
)
COMMENT 'Bronze — Machines reference (RSMS_Ref_Machines.csv)'
AS SELECT
  * EXCEPT (`ManufacturerId `),
  `ManufacturerId ` AS ManufacturerId
FROM read_files(
  '/Volumes/${rsms_volume_catalog}/${rsms_volume_schema}/${rsms_volume_ref}/RSMS_Ref_Machines.csv',
  format => 'csv', header => true, delimiter => ';', inferColumnTypes => true
);

-- Ingestion batch des données maîtres SAP des cylindres et équipements.
-- Expectation : Id non null.
-- Fix trailing space : IsActive  → IsActive
CREATE OR REFRESH MATERIALIZED VIEW raw_SAPitems(
  CONSTRAINT id_not_null EXPECT (Id IS NOT NULL)
)
COMMENT 'Bronze — SAP Items / Cylinders reference (RSMS_Ref_SAPItems.csv)'
AS SELECT
  * EXCEPT (`IsActive `),
  `IsActive ` AS IsActive
FROM read_files(
  '/Volumes/${rsms_volume_catalog}/${rsms_volume_schema}/${rsms_volume_ref}/RSMS_Ref_SAPItems.csv',
  format => 'csv', header => true, delimiter => ';', inferColumnTypes => true
);

-- Ingestion streaming des fichiers CSV de profils de rectification via Auto Loader.
-- Chaque fichier contient les mesures d'une opération de rectification pour un cylindre.
-- Les colonnes CSV ont des noms français avec accents et espaces — renommage explicite
-- pour correspondre au modèle de données silver (Numero_Cylindre, Usure_Totale, etc.).
-- TBLPROPERTIES column mapping requis car cloud_files() infère le schéma avec les noms
-- français originaux AVANT que les alias SELECT ne soient appliqués.
CREATE OR REFRESH STREAMING TABLE raw_profiles(
  CONSTRAINT has_source_file EXPECT (_source_filename IS NOT NULL)
)
COMMENT 'Bronze — Cylinder profile rectifications (Auto Loader)'
TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
AS SELECT
  `Numéro Cylindre` AS Numero_Cylindre,
  Fabricant,
  `Date Début Opération` AS Date_Debut_Operation,
  `Date Fin Opération` AS Date_Fin_Operation,
  Rectifieuse,
  `Cage Associée` AS Cage_Associee,
  `Numéro Montage` AS Numero_Montage,
  `Diamètre Centre Rectification Précédente` AS Diametre_Centre_Rectification_Precedente,
  `Diamètre Centre Avant Opération` AS Diametre_Centre_Avant_Operation,
  `Diamètre Centre Après Opération` AS Diametre_Centre_Apres_Operation,
  `Usure Totale` AS Usure_Totale,
  `Usure Normale` AS Usure_Normale,
  `Usure Anormale` AS Usure_Anormale,
  `Rectification Totale` AS Rectification_Totale,
  `Rectification Normale` AS Rectification_Normale,
  `Rectification Anormale` AS Rectification_Anormale,
  `Date Profil Après Rectification` AS Date_Profil_Apres_Rectification,
  `Profil Après Rectification : Index` AS Profil_Apres_Rectification_Index,
  `Profil Après Rectification: Position Cylindre (mm)` AS Profil_Apres_Rectification_Position_Cylindre_mm,
  `Profil Après Rectification : Rectification` AS Profil_Apres_Rectification_Rectification,
  `Profil Après Rectification : Déviation` AS Profil_Apres_Rectification_Deviation,
  `Profil Avant Rectification : Index` AS Profil_Avant_Rectification_Index,
  `Profil Avant Rectification: Position Cylindre (mm)` AS Profil_Avant_Rectification_Position_Cylindre_mm,
  `Profil Avant Rectification : Rectification` AS Profil_Avant_Rectification_Rectification,
  `Profil Avant Rectification : Déviation` AS Profil_Avant_Rectification_Deviation,
  `Rectifieuse Précédente` AS Rectifieuse_Precedente,
  _rescued_data,
  url_decode(_metadata.file_path) AS _source_file,
  regexp_replace(
    element_at(split(url_decode(_metadata.file_path), '/'), -1),
    '\\.[^.]+$', ''
  ) AS _source_filename
FROM cloud_files(
  '/Volumes/${rsms_volume_catalog}/${rsms_volume_schema}/${rsms_volume_profiles}/${rsms_landing_subfolder}',
  'csv',
  map(
    'header', 'true',
    'delimiter', ',',
    'pathGlobFilter', 'RSMS_Prof_*.csv',
    'inferColumnTypes', 'true',
    'cloudFiles.schemaEvolutionMode', 'addNewColumns',
    'rescuedDataColumn', '_rescued_data'
  )
);
