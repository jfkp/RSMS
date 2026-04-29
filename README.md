# RSMS — Documentation Projet

## Vue d'ensemble

Ce repository contient les **3 bundles Databricks** du projet RSMS, les pipelines **Azure DevOps** pour le CI/CD, et les **tests pytest**.

```
deployment/
├── azure-pipelines.yml              ← index / documentation
├── azure-pipelines-sdp.yml          ← pipeline Lakeflow SDP (SQL)
├── azure-pipelines-dlt.yml          ← pipeline Lakeflow DLT (Python)
├── azure-pipelines-classic.yml      ← pipeline Classic PySpark (Job)
└── azure-pipelines-tests.yml        ← pipeline Tests pytest
```

## Les 3 bundles

| Bundle | Dossier | Type | Source | Orchestration |
| --- | --- | --- | --- | --- |
| **SDP** | `pipeline_sdp/` | Lakeflow Spark Declarative Pipelines | 3 fichiers `.sql` + module `rsms/` (3 fichiers) | Job 6 tasks (infra_setup -> audit -> pipelines -> validation) |
| **DLT** | `pipeline_dlt/` | Lakeflow DLT (Python) | 3 notebooks Python + module `rsms/` (3 fichiers) | Job 6 tasks (infra_setup -> audit -> pipelines -> validation) |
| **Classic** | `pipeline/` | PySpark classique | 4 notebooks + package `rsms/` (13 modules) | Job multi-taches (6 tasks) |

### Architecture Medallion

```
Bronze (ingestion)  →  Silver (nettoyage)  →  Gold (analytics)
   6 tables               8 tables             7 vues
```

### Paramétrisation du catalog

Les 3 bundles sont **multi-environnement** : le catalog Unity Catalog (`fe_med_dev`, `fe_med_stg`, `fe_med_prd`) est paramétré et varie selon le target de déploiement (`dev`, `staging`, `prod`).

| Bundle | Mécanisme de paramétrisation | Accès dans le code |
| --- | --- | --- |
| **SDP** | Config keys `rsms_catalog` + `rsms_volume_*` + `rsms_landing_subfolder` dans `databricks.yml` | `${rsms_catalog}`, `${rsms_volume_catalog}`, etc. dans les fichiers SQL |
| **DLT** | Config keys `rsms_catalog` + `rsms_volume_*` + `rsms_landing_subfolder` dans `databricks.yml` | `spark.conf.get("rsms_catalog")`, `spark.conf.get("rsms_volume_catalog")`, etc. dans Python |
| **Classic** | Widget `catalog` direct dans `databricks.yml` → `base_parameters` des notebooks | `dbutils.widgets.get("catalog")` + `from rsms.catalog import ...` |

## Infrastructure Provisioning

### Module `rsms/infrastructure.py` (SDP/DLT)

Les pipelines SDP et DLT disposent d'un module minimal `rsms/` qui gere le provisioning de l'infrastructure Unity Catalog. Ce module est inclus dans le bundle via `sync: include: ["rsms/**"]`.

**6 fonctions idempotentes** :

| Fonction | Role | Privilege requis |
| --- | --- | --- |
| `create_storage_credential_if_not_exists()` | Cree le Storage Credential Azure Managed Identity | `CREATE STORAGE CREDENTIAL ON METASTORE` |
| `create_catalog_if_not_exists()` | Cree le Unity Catalog | `CREATE CATALOG ON METASTORE` |
| `create_external_location_if_not_exists()` | Cree une External Location | `CREATE EXTERNAL LOCATION ON METASTORE` |
| `create_external_volume_if_not_exists()` | Cree un External Volume | `CREATE EXTERNAL VOLUME ON SCHEMA` |
| `create_schema_if_not_exists()` | Cree un schema | `CREATE SCHEMA` |
| `ensure_infrastructure()` | Orchestre toutes les creations (catalog + 6 ext loc + schema + 2 volumes) | Combinaison |

### Orchestrateur : chaine de tasks

Les 3 jobs orchestrateurs suivent la meme chaine :

```
infra_setup ──▶ audit_setup ──▶ bronze ──▶ silver ──▶ gold ──▶ audit_validation
```

| Task | Notebook/Pipeline | Dependance | Description |
| --- | --- | --- | --- |
| `infra_setup` | `project_setup.ipynb` | — | Provisionne l'infrastructure (conditionnel) + verifie les volumes |
| `audit_setup` | `audit_setup.ipynb` | `infra_setup` | Cree le schema et les tables d'audit |
| `bronze/pipeline_bronze/dlt_bronze` | Pipeline SDP/DLT ou notebook | `audit_setup` | Ingestion Bronze |
| `silver/pipeline_silver/dlt_silver` | Pipeline SDP/DLT ou notebook | `bronze` | Transformation Silver |
| `gold/pipeline_gold/dlt_gold` | Pipeline SDP/DLT ou notebook | `silver` | Vues analytiques Gold |
| `audit_validation` | `audit_validation.ipynb` | `gold` | Controles qualite inter-tables |

### Comportement conditionnel

Le notebook `project_setup.ipynb` execute :
1. **Storage Credential** — uniquement si `azure_subscription_id`, `azure_resource_group` et `azure_access_connector_name` sont renseignes (non vides)
2. **ensure_infrastructure()** — cree catalog, 6 external locations, volume schema, 2 volumes (tout idempotent)
3. **Verification des Volumes** — echoue avec RuntimeError si les volumes sont inaccessibles

### Infrastructure prealable (admin one-time)

Ces ressources ne peuvent PAS etre creees par le pipeline (privileges insuffisants) :
* Storage Credential `landing` (Azure Managed Identity)
* External Locations (×6)
* External Volumes (×2)

Elles doivent etre creees par un **admin metastore** avant le premier deploiement.

## Full Refresh

### Concept

`full_refresh` controle si le pipeline retraite toutes les donnees depuis le debut ou seulement les nouvelles.

| Mode | `full_refresh` | Comportement |
| --- | --- | --- |
| **Incremental** (defaut) | `false` | Ne traite que les nouveaux fichiers (Auto Loader checkpoints conserves) |
| **Full Refresh** | `true` | Retraite tout depuis zero (checkpoints supprimes / pipelines reinitialises) |

### Implementation par type de pipeline

| Pipeline | Mecanisme | Effet |
| --- | --- | --- |
| **SDP/DLT** | `pipeline_task.full_refresh: ${var.full_refresh}` | Le moteur SDP/DLT supprime son etat interne et relit tout |
| **Classic** | `project_setup.ipynb` : `if full_refresh: clean_streaming_checkpoints(...)` | Supprime manuellement les checkpoints ADLS → Auto Loader retraite tout |

### Utilisation

```bash
# Via CLI (ponctuel)
databricks bundle run -t dev rsms_orchestrator --var full_refresh=true

# Via Azure DevOps Variable Group (temporaire)
# Modifier BUNDLE_VAR_full_refresh = true dans rsms-dev
# Lancer le pipeline
# Remettre a false immediatement apres
```

> **Important** : `full_refresh=true` ne s'applique qu'au run courant. Le run suivant (si non modifie) reprendra en mode incremental.

## Tests pytest

### Structure du dossier `pipeline/mocks/`

```
mocks/
├── conftest.py                      ← fixtures Spark (mock + real data)
├── mock_data.py                     ← données mock pour les unit tests
├── mock_audit.py                    ← données mock audit
├── __init__.py
├── test_transform_sample_data.py    ← unit tests (PySpark local, mock data)
├── test_real_bronze.py              ← intégration : valide les tables bronze
├── test_real_silver.py              ← intégration : valide les tables silver
├── test_real_gold.py                ← intégration : valide les vues gold
├── test_real_audit.py               ← intégration : valide les tables audit
├── pytest_md_report.py              ← plugin pytest : rapport Markdown + email
└── reports/
    ├── report_real_data.md          ← rapport des tests d'intégration
    └── report_mock_unit.md          ← rapport des tests unitaires
```

### Types de tests

| Type | Fichier(s) | Environnement | Données | Durée |
| --- | --- | --- | --- | --- |
| **Unit** | `test_transform_sample_data.py` | Agent CI/CD (PySpark local) | Mock (in-memory) | ~2 min |
| **Bronze** | `test_real_bronze.py` | Cluster Databricks | `fe_med_*.bronze.*` | ~5 min |
| **Silver** | `test_real_silver.py` | Cluster Databricks | `fe_med_*.silver.*` | ~5 min |
| **Gold** | `test_real_gold.py` | Cluster Databricks | `fe_med_*.gold.*` | ~5 min |
| **Audit** | `test_real_audit.py` | Cluster Databricks | `fe_med_*.audit_schema.*` | ~3 min |

## Prérequis Azure DevOps

### 1. Variable Groups

Créer **un Variable Group par environnement** dans Azure DevOps :
* `rsms-dev`
* `rsms-staging`
* `rsms-prod`

Chaque Variable Group doit contenir :

| Variable | Description | Exemple |
| --- | --- | --- |
| `DATABRICKS_HOST` | URL du workspace Databricks | `https://adb-123456.azuredatabricks.net` |
| `ARM_CLIENT_ID` | Client ID du Service Principal Azure | `xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx` |
| `ARM_CLIENT_SECRET` | Secret du Service Principal (marquer comme secret) | `***` |
| `ARM_TENANT_ID` | Tenant ID Azure AD | `xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx` |
| `DATABRICKS_SP_USER` | Username du SP dans le workspace (pour les tests) | `sp-rsms@arcelormittal.com` |
| `BUNDLE_VAR_catalog` | Catalog Unity Catalog cible | `fe_med_prd` |
| `BUNDLE_VAR_volume_catalog` | Catalog contenant les Volumes | `fe_med_prd` |
| `BUNDLE_VAR_volume_schema` | Schema des Volumes | `volume_schema` |
| `BUNDLE_VAR_volume_ref` | Volume referentiels | `rsms_ref` |
| `BUNDLE_VAR_volume_profiles` | Volume profils | `rsms_profiles` |
| `BUNDLE_VAR_landing_subfolder` | Sous-dossier profils (vide en prod) | `test` |
| `BUNDLE_VAR_checkpoint_storage_account` | Compte ADLS checkpoints | `dlsmedclumeditdlfeprd001` |
| `BUNDLE_VAR_checkpoint_container` | Container checkpoints | `checkpoints` |
| `BUNDLE_VAR_root_prefix` | Prefixe workspace | `/Workspace/Shared/.bundle` |
| `BUNDLE_VAR_node_type` | Type de VM | `Standard_DS3_v2` |
| `BUNDLE_VAR_spark_version` | Version Spark | `17.3.x-scala2.13` |
| `BUNDLE_VAR_ext_loc_checkpoints` | External Location checkpoints | `checkpoints` |
| `BUNDLE_VAR_ext_loc_bronze` | External Location bronze | `bronze` |
| `BUNDLE_VAR_ext_loc_silver` | External Location silver | `silver` |
| `BUNDLE_VAR_ext_loc_gold` | External Location gold | `gold` |
| `BUNDLE_VAR_ext_loc_landing_profiles` | External Location profils | `landing_rsms_profiles` |
| `BUNDLE_VAR_ext_loc_landing_refs` | External Location referentiels | `landing_rsms_refs` |
| `BUNDLE_VAR_storage_credential_name` | Nom du Storage Credential | `landing` |
| `BUNDLE_VAR_azure_subscription_id` | Azure Subscription ID (vide si pas de creation) | `` |
| `BUNDLE_VAR_azure_resource_group` | Resource Group Access Connector | `` |
| `BUNDLE_VAR_azure_access_connector_name` | Access Connector name | `` |
| `BUNDLE_VAR_full_refresh` | Full refresh mode (true/false) | `false` |

> **Sécurité** : Marquer `ARM_CLIENT_SECRET` comme **secret** dans Azure DevOps.

### 2. Environments

Créer **un Environment par environnement** dans Azure DevOps :
* `rsms-dev` — pas d'approval gate
* `rsms-staging` — approval gate recommandé
* `rsms-prod` — approval gate obligatoire

### 3. Authentification — Deux options

| Critère | Option A : Service Principal + Secret | Option B : Workload Identity Federation (WIF) |
| --- | --- | --- |
| **Sécurité** | Secret stocké dans Azure DevOps | Pas de secret — authentification par token OIDC |
| **Rotation** | Secret à renouveler (expiration 6-24 mois) | Aucune rotation nécessaire |
| **Configuration** | Simple (5 min) | Plus complexe initialement (15 min) |
| **Recommandation** | Dev / POC | **Production (recommandé)** |

### 4. Databricks CLI

Le CLI est installé automatiquement par chaque pipeline via :
```bash
curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh
```

## Configuration des pipelines Azure DevOps

| Pipeline name | YAML file | Déclencheur |
| --- | --- | --- |
| `RSMS-SDP` | `deployment/azure-pipelines-sdp.yml` | `pipeline_sdp/**` |
| `RSMS-DLT` | `deployment/azure-pipelines-dlt.yml` | `pipeline_dlt/**` |
| `RSMS-Classic` | `deployment/azure-pipelines-classic.yml` | `pipeline/**` |
| `RSMS-Tests` | `deployment/azure-pipelines-tests.yml` | `pipeline/mocks/**`, `pipeline/common/**` |

### Déclenchement automatique

| Événement | Branches | Comportement |
| --- | --- | --- |
| **Push** sur `main` ou `develop` | Validate + Deploy | Déploie automatiquement |
| **Pull Request** vers `main` | Validate uniquement | Vérifie la syntaxe du bundle |

## Stages d'exécution

```
┌──────────┐     ┌──────────┐     ┌──────────┐
│ Validate │────▶│  Deploy  │────▶│   Run    │
│          │     │          │     │(optionnel)│
└──────────┘     └──────────┘     └──────────┘
                  approval gate
                  (staging/prod)
```

| Stage | Description | Condition |
| --- | --- | --- |
| **Validate** | `databricks bundle validate` — vérifie la syntaxe YAML et les références | Toujours |
| **Deploy** | `databricks bundle deploy` — pousse les fichiers et crée/met à jour les ressources | Après Validate |
| **Run** | `databricks bundle run` — lance les pipelines/jobs Databricks | Si `runAfterDeploy = true` |

## Structure du repo Git

```
rsms/
├── deployment/                      ← CI/CD Azure DevOps
│   ├── azure-pipelines.yml          (index)
│   ├── azure-pipelines-sdp.yml
│   ├── azure-pipelines-dlt.yml
│   ├── azure-pipelines-classic.yml
│   └── azure-pipelines-tests.yml
│
├── pipeline_sdp/                    ← Bundle SDP (Lakeflow SQL)
│   ├── databricks.yml               (22 variables, 3 pipelines + 1 job orchestrateur)
│   ├── rsms/                        ← Module infrastructure minimal (3 fichiers)
│   │   ├── __init__.py              (re-exports)
│   │   ├── _spark.py                (get_spark, get_dbutils)
│   │   └── infrastructure.py        (ensure_infrastructure + 5 create_*_if_not_exists)
│   ├── project_setup                (notebook — infra provisioning + verify volumes)
│   ├── load_to_bronze.sql
│   ├── load_to_silver.sql
│   ├── load_to_gold.sql
│   ├── audit_setup                  (notebook)
│   ├── audit_validation             (notebook)
│   └── deploy_sdp                   (notebook)
│
├── pipeline_dlt/                    ← Bundle DLT (Lakeflow Python)
│   ├── databricks.yml               (22 variables, 3 pipelines + 1 job orchestrateur)
│   ├── rsms/                        ← Module infrastructure minimal (3 fichiers)
│   │   ├── __init__.py              (re-exports)
│   │   ├── _spark.py                (get_spark, get_dbutils)
│   │   └── infrastructure.py        (ensure_infrastructure + 5 create_*_if_not_exists)
│   ├── project_setup                (notebook — infra provisioning + verify volumes)
│   ├── load_to_bronze               (notebook)
│   ├── load_to_silver               (notebook)
│   ├── load_to_gold                 (notebook)
│   ├── audit_setup                  (notebook)
│   ├── audit_validation             (notebook)
│   └── deploy_dlt                   (notebook)
│
├── pipeline/                        ← Bundle Classic (PySpark Job)
│   ├── databricks.yml               (22 variables, 1 job multi-taches 6 tasks)
│   ├── rsms/                        ← Package Python complet (13 modules)
│   │   ├── __init__.py              (re-exports pour backward compat)
│   │   ├── _spark.py                (get_spark, get_dbutils)
│   │   ├── schemas.py               (StructType definitions)
│   │   ├── utils.py                 (DataFrame helpers)
│   │   ├── catalog.py               (infrastructure + schema/table creation)
│   │   ├── streaming.py             (checkpoint mgmt, monitoring)
│   │   ├── transforms.py            (silver transform functions)
│   │   ├── bronze.py                (Auto Loader, CSV loading)
│   │   ├── silver.py                (profiles split/join, stream_to_silver)
│   │   ├── gold.py                  (analytical views)
│   │   ├── audit.py                 (audit schema, save, finalize)
│   │   ├── validate_bronze.py       (bronze data quality checks)
│   │   └── validate_silver.py       (silver data quality checks)
│   ├── common/
│   │   ├── project_setup            (notebook — widgets + infra + schemas + full_refresh conditionnel)
│   │   └── utilities                (notebook, wrapper)
│   ├── mocks/                       ← Tests pytest
│   │   ├── conftest.py
│   │   ├── mock_data.py
│   │   ├── mock_audit.py
│   │   ├── test_*.py                (unit + integration tests)
│   │   ├── pytest_md_report.py
│   │   └── reports/
│   ├── load_to_bronze               (notebook)
│   ├── load_to_silver               (notebook)
│   ├── load_to_gold                 (notebook)
│   └── deploytest                   (notebook)
│
└── admin/                           ← (futur notebook infra_admin_setup)
```

## Variables par environnement

| Variable | dev | staging | prod |
| --- | --- | --- | --- |
| `catalog` | `fe_med_prd` | `fe_med_stg` | `fe_med_prd` |
| `volume_catalog` | `fe_med_prd` | `fe_med_prd` | `fe_med_prd` |
| `volume_schema` | `volume_schema` | `volume_schema` | `volume_schema` |
| `volume_ref` | `rsms_ref` | `rsms_ref` | `rsms_ref` |
| `volume_profiles` | `rsms_profiles` | `rsms_profiles` | `rsms_profiles` |
| `landing_subfolder` | `test` | `test` | `""` (vide) |
| `checkpoint_storage_account` | `dlsmedclumeditdlfeprd001` | `dlsmedclumeditdlfeprd001` | `dlsmedclumeditdlfeprd001` |
| `checkpoint_container` | `checkpoints` | `checkpoints` | `checkpoints` |
| `node_type` | `Standard_DS3_v2` | `Standard_DS3_v2` | `Standard_DS3_v2` |
| `spark_version` | `17.3.x-scala2.13` | `17.3.x-scala2.13` | `17.3.x-scala2.13` |
| `ext_loc_checkpoints` | `checkpoints` | `checkpoints` | `checkpoints` |
| `ext_loc_bronze` | `bronze` | `bronze` | `bronze` |
| `ext_loc_silver` | `silver` | `silver` | `silver` |
| `ext_loc_gold` | `gold` | `gold` | `gold` |
| `ext_loc_landing_profiles` | `landing_rsms_profiles` | `landing_rsms_profiles` | `landing_rsms_profiles` |
| `ext_loc_landing_refs` | `landing_rsms_refs` | `landing_rsms_refs` | `landing_rsms_refs` |
| `storage_credential_name` | `landing` | `landing` | `landing` |
| `azure_subscription_id` | `` | `` | `<uuid>` |
| `azure_resource_group` | `` | `` | `<rg-name>` |
| `azure_access_connector_name` | `` | `` | `<ac-name>` |
| `full_refresh` | `false` | `false` | `false` |
| `root_prefix` | `/Workspace/Shared/.bundle` | `/Workspace/Shared/.bundle` | `/Workspace/Shared/.bundle` |

> Les variables sont harmonisees entre les 3 bundles (22 variables identiques par `databricks.yml`).

## Commandes manuelles (Databricks CLI)

```bash
# Valider
cd pipeline_sdp
databricks bundle validate -t dev

# Déployer
databricks bundle deploy -t dev

# Exécuter (incremental)
databricks bundle run -t dev rsms_orchestrator

# Exécuter (full refresh)
databricks bundle run -t dev rsms_orchestrator --var full_refresh=true

# Détruire (dev uniquement)
databricks bundle destroy -t dev --auto-approve
```

## Troubleshooting

### Erreur : "Table already managed by another pipeline"
Supprimer l'ancien pipeline Databricks pour libérer la propriété, ou renommer les tables.

### Erreur : "Invalid characters in column names"
Ajouter `TBLPROPERTIES ('delta.columnMapping.mode' = 'name')` sur la table concernée.

### Erreur : "Authentication failed"
Vérifier `ARM_CLIENT_ID`, `ARM_CLIENT_SECRET`, `ARM_TENANT_ID` dans le Variable Group. Pour WIF, vérifier le Service Connection et le Federated Credential.

### ImportError depuis `rsms.*`
1. Vérifier que `rsms/` est synchronisé (`sync.include: rsms/**` dans `databricks.yml`)
2. Vérifier que la fonction existe dans le bon module
3. Vérifier que `sys.path` inclut le répertoire parent de `rsms/`

### `${rsms_catalog}` non résolu dans le SQL SDP
Vérifier que chaque pipeline dans `databricks.yml` a la section `configuration: rsms_catalog: ${var.catalog}`.

### Full refresh ne fonctionne pas (Classic)
Vérifier que `full_refresh: ${var.full_refresh}` est dans les `base_parameters` de la task `setup` et que le widget est résolu en booléen dans `project_setup.ipynb`.

### Erreur : "Your policy is out of budget"
La budget policy du workspace est épuisée. Demander à un admin de reset/augmenter le budget, ou déployer via CLI depuis un poste local (contourne la policy workspace).
