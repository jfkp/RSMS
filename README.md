# RSMS — Déploiement CI/CD avec Azure DevOps

## Vue d'ensemble

Ce dossier contient les pipelines Azure DevOps pour déployer les **3 bundles Databricks** et exécuter les **tests pytest** du projet RSMS .

```
deployment/
├── README.md                        ← ce fichier
├── azure-pipelines.yml              ← index / documentation
├── azure-pipelines-sdp.yml          ← pipeline Lakeflow SDP (SQL)
├── azure-pipelines-dlt.yml          ← pipeline Lakeflow DLT (Python)
├── azure-pipelines-classic.yml      ← pipeline Classic PySpark (Job)
└── azure-pipelines-tests.yml        ← pipeline Tests pytest
```

## Les 3 bundles

| Bundle | Dossier | Type | Source | Orchestration |
| --- | --- | --- | --- | --- |
| **SDP** | `pipeline_sdp/` | Lakeflow Spark Declarative Pipelines | 3 fichiers `.sql` | Lakeflow auto |
| **DLT** | `pipeline_dlt/` | Lakeflow DLT (ancien) | 3 notebooks Python | Lakeflow auto |
| **Classic** | `pipeline/` | PySpark classique | 4 notebooks + package `rsms/` (13 modules) | Job multi-taches (5 tasks) |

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

**SDP -- Detail** : Les fichiers SQL SDP ne peuvent pas appeler de fonctions Python. Toutes les references sont variabilisees via les config keys `rsms_*` definies dans `databricks.yml` :

```yaml
# pipeline_sdp/databricks.yml (extrait)
resources:
  pipelines:
    rsms_bronze:
      configuration:
        rsms_catalog: ${var.catalog}              # cross-pipeline SQL: ${rsms_catalog}
        rsms_volume_catalog: ${var.volume_catalog} # chemins Volumes
        rsms_volume_schema: ${var.volume_schema}
        rsms_volume_ref: ${var.volume_ref}
        rsms_volume_profiles: ${var.volume_profiles}
        rsms_landing_subfolder: ${var.landing_subfolder}
    rsms_silver:
      configuration:
        rsms_catalog: ${var.catalog}  # lecture cross-pipeline uniquement
```

```sql
-- load_to_bronze.sql (extrait) : chemins Volumes variabilises
CREATE STREAMING TABLE raw_stands AS
SELECT * FROM read_files(
  '/Volumes/${rsms_volume_catalog}/${rsms_volume_schema}/${rsms_volume_ref}/RSMS_Ref_Stands.csv',
  format => 'csv', header => true, delimiter => ';'
);

-- load_to_silver.sql (extrait) : lecture cross-pipeline
FROM ${rsms_catalog}.bronze.raw_stands
```

Les references **intra-pipeline** (tables du meme pipeline) n'ont pas besoin de prefixe catalog :

```sql
-- Reference intra-pipeline : pas de prefixe
FROM silver_profiles_operations o
LEFT JOIN silver_mounts m ON ...
```

**DLT -- Detail** : Les notebooks Python DLT utilisent `spark.conf.get()` pour lire les config keys `rsms_*` definies dans `databricks.yml` (meme convention que SDP) :

```yaml
# pipeline_dlt/databricks.yml (extrait)
resources:
  pipelines:
    rsms_dlt_bronze:
      configuration:
        rsms_catalog: ${var.catalog}
        rsms_volume_catalog: ${var.volume_catalog}
        rsms_volume_schema: ${var.volume_schema}
        rsms_volume_ref: ${var.volume_ref}
        rsms_volume_profiles: ${var.volume_profiles}
        rsms_landing_subfolder: ${var.landing_subfolder}
    rsms_dlt_silver:
      configuration:
        rsms_catalog: ${var.catalog}
```

```python
# load_to_bronze (extrait)
CATALOG = spark.conf.get("rsms_catalog", "fe_med_prd")
VOLUME_CATALOG = spark.conf.get("rsms_volume_catalog", "fe_med_prd")
VOLUME_SCHEMA = spark.conf.get("rsms_volume_schema", "volume_schema")
VOLUME_REF = spark.conf.get("rsms_volume_ref", "rsms_ref")
landing_rsms_refs = f"/Volumes/{VOLUME_CATALOG}/{VOLUME_SCHEMA}/{VOLUME_REF}"

# load_to_silver (extrait)
CATALOG = spark.conf.get("rsms_catalog", "fe_med_prd")
spark.read.table(f"{CATALOG}.bronze.raw_stands")
```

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

### Pipeline de tests (`azure-pipelines-tests.yml`)

```
┌─────────────┐     ┌────────────────────┐     ┌──────────────┐
│ Unit Tests  │────▶│ Integration Tests   │────▶│ Publish      │
│ (local)     │     │ (Databricks cluster)│     │ Report       │
└─────────────┘     └────────────────────┘     └──────────────┘
```

Paramètres :
* `environment` : dev / staging / prod
* `testScope` : all / unit / integration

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

> **Sécurité** : Marquer `ARM_CLIENT_SECRET` comme **secret** dans Azure DevOps pour éviter qu'il apparaisse dans les logs.

> **Note** : Si vous utilisez Workload Identity Federation (section 3bis), `ARM_CLIENT_SECRET` n'est plus nécessaire dans le Variable Group.

### 2. Environments

Créer **un Environment par environnement** dans Azure DevOps :
* `rsms-dev` — pas d'approval gate
* `rsms-staging` — approval gate recommandé
* `rsms-prod` — approval gate obligatoire

Les Environments sont utilisés par les `deployment` jobs pour appliquer des gates d'approbation avant le déploiement.

### 3. Authentification — Deux options

Deux méthodes d'authentification sont supportées pour connecter Azure DevOps à Databricks :

| Critère | Option A : Service Principal + Secret | Option B : Workload Identity Federation (WIF) |
| --- | --- | --- |
| **Sécurité** | Secret stocké dans Azure DevOps | Pas de secret — authentification par token OIDC |
| **Rotation** | Secret à renouveler (expiration 6-24 mois) | Aucune rotation nécessaire |
| **Risque de fuite** | Secret peut être exposé dans les logs | Aucun secret à exposer |
| **Configuration** | Simple (5 min) | Plus complexe initialement (15 min) |
| **Recommandation** | Dev / POC | **Production (recommandé)** |

### 3a. Option A — Service Principal Azure (avec secret)

Le Service Principal doit avoir :
* **Contributor** sur le workspace Databricks
* **Workspace access** avec les permissions nécessaires (jobs, pipelines, clusters)
* Être ajouté comme **account-level** ou **workspace-level** admin si nécessaire

Utilisation dans le pipeline YAML :

```yaml
# azure-pipelines-*.yml (extrait)
- task: AzureCLI@2
  inputs:
    azureSubscription: 'rsms-service-connection'
    scriptType: bash
    scriptLocation: inlineScript
    inlineScript: |
      export DATABRICKS_HOST=$(DATABRICKS_HOST)
      export ARM_CLIENT_ID=$(ARM_CLIENT_ID)
      export ARM_CLIENT_SECRET=$(ARM_CLIENT_SECRET)
      export ARM_TENANT_ID=$(ARM_TENANT_ID)
      databricks bundle deploy -t $(environment)
```

### 3b. Option B — Workload Identity Federation (recommandé pour la production)

**Workload Identity Federation** (WIF) permet à Azure DevOps de s'authentifier auprès de Databricks **sans secret**. Au lieu de stocker un `client_secret`, Azure DevOps échange un **token OIDC** (OpenID Connect) émis par Azure AD contre un token d'accès Databricks.

#### Pourquoi utiliser WIF ?

* **Zéro secret** — pas de `ARM_CLIENT_SECRET` à stocker, renouveler ou protéger
* **Pas de rotation** — le token OIDC est éphémère (durée de vie courte, ~10 min)
* **Audit renforcé** — chaque authentification est tracée avec l'identité de la pipeline
* **Conforme aux politiques de sécurité** — recommandé par Microsoft et Databricks pour les pipelines CI/CD en production

#### Prérequis WIF

| Élément | Détail | Responsable |
| --- | --- | --- |
| App Registration Azure AD | Même Service Principal que l'option A | Admin Azure AD |
| Federated Credential | Configuré sur l'App Registration | Admin Azure AD |
| Service Connection (WIF) | Type ARM avec Workload Identity Federation | Admin Azure DevOps |
| Databricks workspace access | Le SP doit être ajouté au workspace | Admin Databricks |

#### Configuration pas à pas

**Étape 1 : Créer un Federated Credential sur l'App Registration**

1. Azure Portal → **Azure Active Directory** → **App registrations** → sélectionner le SP existant
2. Aller dans **Certificates & secrets** → onglet **Federated credentials**
3. Cliquer **Add credential**
4. **Federated credential scenario** : `Other issuer`
5. Remplir :
   * **Issuer** : `https://vstoken.dev.azure.com/<azure-devops-org-id>`
   * **Subject identifier** : `sc://<org-name>/<project-name>/<service-connection-name>`
   * **Name** : `ado-rsms-wif` (nom descriptif)
   * **Audience** : `api://AzureADTokenExchange` (valeur par défaut)
6. Cliquer **Add**

> Pour trouver l'`azure-devops-org-id` : Azure DevOps → Organization settings → Overview → Organization ID.

**Étape 2 : Créer un Service Connection avec WIF dans Azure DevOps**

1. Azure DevOps → **Project Settings** → **Service connections**
2. **New service connection** → **Azure Resource Manager**
3. Choisir **Workload Identity federation (manual)**
4. Remplir :
   * **Issuer URL** : `https://vstoken.dev.azure.com/<azure-devops-org-id>`
   * **Subject identifier** : `sc://<org-name>/<project-name>/<service-connection-name>`
   * **Subscription ID** : ID de la subscription Azure
   * **Subscription Name** : nom de la subscription
   * **Service Principal ID** : `ARM_CLIENT_ID` du SP
   * **Tenant ID** : `ARM_TENANT_ID`
5. **Service connection name** : `rsms-wif-connection`
6. Cliquer **Verify and save**

**Étape 3 : Utiliser dans le pipeline YAML**

```yaml
# azure-pipelines-*.yml (extrait — WIF)
- task: AzureCLI@2
  inputs:
    azureSubscription: 'rsms-wif-connection'  # Service Connection WIF
    useGlobalConfig: true                      # requis pour WIF
    scriptType: bash
    scriptLocation: inlineScript
    inlineScript: |
      export DATABRICKS_HOST=$(DATABRICKS_HOST)
      databricks bundle deploy -t $(environment)
```

> **Différence clé** : avec WIF, pas besoin d'exporter `ARM_CLIENT_ID`, `ARM_CLIENT_SECRET`, `ARM_TENANT_ID`. La task `AzureCLI@2` gère l'authentification automatiquement via le token OIDC. Le paramètre `useGlobalConfig: true` est **obligatoire** pour que les sous-processus (comme `databricks bundle`) héritent de la session authentifiée.

#### Variable Group simplifié avec WIF

Avec WIF, le Variable Group ne contient plus que :

| Variable | Description | Exemple |
| --- | --- | --- |
| `DATABRICKS_HOST` | URL du workspace Databricks | `https://adb-123456.azuredatabricks.net` |
| `DATABRICKS_SP_USER` | Username du SP dans le workspace (pour les tests) | `sp-rsms@arcelormittal.com` |

> `ARM_CLIENT_ID`, `ARM_CLIENT_SECRET` et `ARM_TENANT_ID` ne sont plus nécessaires — l'authentification est gérée par le Service Connection WIF.

### 4. Databricks CLI

Le CLI est installé automatiquement par chaque pipeline via :
```bash
curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh
```

## Configuration des pipelines Azure DevOps

### Créer les pipelines dans Azure DevOps

1. Aller dans **Pipelines** > **New Pipeline**
2. Sélectionner le repo Git
3. Choisir **Existing Azure Pipelines YAML file**
4. Pointer vers le fichier correspondant :

| Pipeline name (suggestion) | YAML file | Déclencheur |
| --- | --- | --- |
| `RSMS-SDP` | `deployment/azure-pipelines-sdp.yml` | `pipeline_sdp/**` |
| `RSMS-DLT` | `deployment/azure-pipelines-dlt.yml` | `pipeline_dlt/**` |
| `RSMS-Classic` | `deployment/azure-pipelines-classic.yml` | `pipeline/**` |
| `RSMS-Tests` | `deployment/azure-pipelines-tests.yml` | `pipeline/mocks/**`, `pipeline/common/**` |

### Déclenchement automatique

| Événement | Branches | Comportement |
| --- | --- | --- |
| **Push** sur `main` ou `develop` | Validate + Deploy (ou Test) | Déploie / teste automatiquement |
| **Pull Request** vers `main` | Validate uniquement | Vérifie la syntaxe du bundle |

Chaque pipeline ne se déclenche que si les fichiers de son dossier source sont modifiés (path filters).

## Stages d'exécution

### Pipelines de déploiement (SDP / DLT / Classic)

```
┌──────────┐     ┌──────────┐     ┌──────────┐
│ Validate │────▶│  Deploy  │────▶│   Run    │
│          │     │          │     │(optionnel)│
└──────────┘     └──────────┘     └──────────┘
                  approval gate
                  (staging/prod)
```

### Pipeline de tests

```
┌─────────────┐     ┌────────────────────┐     ┌──────────────┐
│ Unit Tests  │────▶│ Integration Tests   │────▶│ Publish      │
│ (local)     │     │ (Databricks)        │     │ Report       │
└─────────────┘     └────────────────────┘     └──────────────┘
```

### Détail par stage

| Stage | Description | Condition |
| --- | --- | --- |
| **Validate** | `databricks bundle validate` — vérifie la syntaxe YAML et les références | Toujours |
| **Deploy** | `databricks bundle deploy` — pousse les fichiers et crée/met à jour les ressources | Après Validate |
| **Run** | `databricks bundle run` — lance les pipelines/jobs Databricks | Si `runAfterDeploy = true` |
| **Unit Tests** | `pytest` en local avec PySpark et mock data | Toujours (pipeline tests) |
| **Integration Tests** | `pytest` sur cluster Databricks avec données réelles | Après Unit Tests (pipeline tests) |

## Commandes manuelles (Databricks CLI)

### Déployer depuis un poste local

```bash
# 1. Configurer l'authentification
export DATABRICKS_HOST=https://adb-dev-123456.azuredatabricks.net
export DATABRICKS_TOKEN=dapi_xxxx  # ou utiliser Azure SP

# 2. Valider
cd pipeline_sdp
databricks bundle validate -t dev

# 3. Déployer
databricks bundle deploy -t dev

# 4. Exécuter
databricks bundle run -t dev rsms_bronze
databricks bundle run -t dev rsms_silver
databricks bundle run -t dev rsms_gold
```

### Exécuter les tests depuis un poste local

```bash
# Unit tests (pas besoin de Databricks)
cd pipeline/mocks
pip install pyspark pytest
python -m pytest test_transform_sample_data.py -v

# Integration tests (nécessite Databricks — exécuter dans un notebook)
python -m pytest test_real_bronze.py test_real_silver.py test_real_gold.py -v
```

### Détruire les ressources (dev uniquement)

```bash
cd pipeline_sdp
databricks bundle destroy -t dev --auto-approve
```

> **Attention** : `bundle destroy` supprime les pipelines ET les tables associées.

## Structure du repo Git

```
rsms/
├── deployment/                      ← CI/CD Azure DevOps
│   ├── README.md
│   ├── azure-pipelines.yml          (index)
│   ├── azure-pipelines-sdp.yml
│   ├── azure-pipelines-dlt.yml
│   ├── azure-pipelines-classic.yml
│   └── azure-pipelines-tests.yml
│
├── pipeline_sdp/                    ← Bundle SDP (Lakeflow SQL)
│   ├── databricks.yml
│   ├── import_from_workspace.ps1
│   ├── load_to_bronze.sql
│   ├── load_to_silver.sql
│   ├── load_to_gold.sql
│   ├── audit_setup                  (notebook)
│   ├── audit_validation             (notebook)
│   ├── rsms_pipeline                (notebook, reference)
│   └── deploy_sdp                   (notebook)
│
├── pipeline_dlt/                    ← Bundle DLT (Lakeflow Python)
│   ├── databricks.yml
│   ├── import_from_workspace.ps1
│   ├── load_to_bronze               (notebook)
│   ├── load_to_silver               (notebook)
│   ├── load_to_gold                 (notebook)
│   ├── audit_setup                  (notebook)
│   ├── audit_validation             (notebook)
│   └── deploy_dlt                   (notebook)
│
├── pipeline/                        ← Bundle Classic (PySpark Job)
│   ├── databricks.yml
│   ├── import_from_workspace.ps1
│   ├── load_to_bronze               (notebook)
│   ├── load_to_silver               (notebook)
│   ├── load_to_gold                 (notebook)
│   ├── deploytest                   (notebook)
│   ├── common/
│   │   ├── project_setup            (notebook)
│   │   └── utilities                (notebook, wrapper → from rsms import *)
│   ├── rsms/                        ← Package Python modulaire (13 modules)
│   │   ├── __init__.py              (re-exports pour backward compat)
│   │   ├── _spark.py                (get_spark, get_dbutils)
│   │   ├── schemas.py               (StructType definitions)
│   │   ├── utils.py                 (DataFrame helpers)
│   │   ├── catalog.py               (schema/table creation)
│   │   ├── streaming.py             (checkpoint mgmt, monitoring)
│   │   ├── transforms.py            (silver transform functions)
│   │   ├── bronze.py                (Auto Loader, CSV loading)
│   │   ├── silver.py                (profiles split/join, stream_to_silver)
│   │   ├── gold.py                  (analytical views)
│   │   ├── audit.py                 (audit schema, save, finalize)
│   │   ├── validate_bronze.py       (bronze data quality checks)
│   │   └── validate_silver.py       (silver data quality checks)
│   ├── mocks/                       ← Tests pytest
│   │   ├── conftest.py
│   │   ├── mock_data.py
│   │   ├── mock_audit.py
│   │   ├── run_tests                (notebook)
│   │   ├── test_transform_sample_data.py
│   │   ├── test_real_bronze.py
│   │   ├── test_real_silver.py
│   │   ├── test_real_gold.py
│   │   ├── test_real_audit.py
│   │   ├── pytest_md_report.py
│   │   └── reports/
│   └── backups/
│
└── EDA/                             ← Exploration des données
    ├── stands_eda
    ├── mount_eda
    ├── manufacters_eda
    ├── machines_eda
    ├── sapitems_eda
    └── schemadescription
```

## Variables par environnement

### Bundle SDP (`pipeline_sdp/databricks.yml`)

| Variable | Type | dev | staging | prod |
| --- | --- | --- | --- | --- |
| `workspace.host` | Bundle target | `adb-2460453108193851` | `adb-2460453108193851` | `adb-2460453108193851` |
| `catalog` | Bundle variable | `fe_med_prd` | `fe_med_stg` | `fe_med_prd` |
| `volume_catalog` | Bundle variable | `fe_med_prd` | `fe_med_prd` | `fe_med_prd` |
| `volume_schema` | Bundle variable | `volume_schema` | `volume_schema` | `volume_schema` |
| `volume_ref` | Bundle variable | `rsms_ref` | `rsms_ref` | `rsms_ref` |
| `volume_profiles` | Bundle variable | `rsms_profiles` | `rsms_profiles` | `rsms_profiles` |
| `landing_subfolder` | Bundle variable | `test` | `test` | `""` (vide) |
| `checkpoint_storage_account` | Bundle variable | `dlsmedclumeditdlfeprd001` | `dlsmedclumeditdlfeprd001` | `dlsmedclumeditdlfeprd001` |
| `checkpoint_container` | Bundle variable | `checkpoints` | `checkpoints` | `checkpoints` |
| `root_prefix` | Bundle variable | `/Workspace/Shared/.bundle` | `/Workspace/Shared/.bundle` | `/Workspace/Shared/.bundle` |
| `node_type` | Bundle variable | `Standard_DS3_v2` | `Standard_DS3_v2` | `Standard_DS3_v2` |
| `spark_version` | Bundle variable | `17.3.x-scala2.13` | `17.3.x-scala2.13` | `17.3.x-scala2.13` |
| `rsms_catalog` | Pipeline config | `${var.catalog}` | `${var.catalog}` | `${var.catalog}` |
| `rsms_volume_*` | Pipeline config (bronze) | Derives des variables `volume_*` | idem | idem |

> Les variables sont harmonisees entre les 3 bundles. `rsms_catalog` est expose dans le runtime pour les lectures cross-pipeline via `${rsms_catalog}` (SQL) ou `spark.conf.get("rsms_catalog")` (Python).

### Bundle DLT (`pipeline_dlt/databricks.yml`)

| Variable | Type | dev | staging | prod |
| --- | --- | --- | --- | --- |
| `workspace.host` | Bundle target | `adb-2460453108193851` | `adb-2460453108193851` | `adb-2460453108193851` |
| `catalog` | Bundle variable | `fe_med_prd` | `fe_med_stg` | `fe_med_prd` |
| `volume_catalog` | Bundle variable | `fe_med_prd` | `fe_med_prd` | `fe_med_prd` |
| `volume_schema` | Bundle variable | `volume_schema` | `volume_schema` | `volume_schema` |
| `volume_ref` | Bundle variable | `rsms_ref` | `rsms_ref` | `rsms_ref` |
| `volume_profiles` | Bundle variable | `rsms_profiles` | `rsms_profiles` | `rsms_profiles` |
| `landing_subfolder` | Bundle variable | `test` | `test` | `""` (vide) |
| `checkpoint_storage_account` | Bundle variable | `dlsmedclumeditdlfeprd001` | `dlsmedclumeditdlfeprd001` | `dlsmedclumeditdlfeprd001` |
| `checkpoint_container` | Bundle variable | `checkpoints` | `checkpoints` | `checkpoints` |
| `root_prefix` | Bundle variable | `/Workspace/Shared/.bundle` | `/Workspace/Shared/.bundle` | `/Workspace/Shared/.bundle` |
| `node_type` | Bundle variable | `Standard_DS3_v2` | `Standard_DS3_v2` | `Standard_DS3_v2` |
| `spark_version` | Bundle variable | `17.3.x-scala2.13` | `17.3.x-scala2.13` | `17.3.x-scala2.13` |
| `rsms_catalog` | Pipeline config | `${var.catalog}` | `${var.catalog}` | `${var.catalog}` |
| `rsms_volume_*` | Pipeline config (bronze) | Derives des variables `volume_*` | idem | idem |

> Les variables `env`, `landing_rsms_refs_url`, `pipeline.catalog` et `pipeline.volume_base` ont ete supprimees. DLT utilise desormais les memes config keys `rsms_*` que SDP.



### Bundle Classic (`pipeline/databricks.yml`)

| Variable | Type | dev | staging | prod |
| --- | --- | --- | --- | --- |
| `workspace.host` | Bundle target | `adb-2460453108193851` | `adb-2460453108193851` | `adb-2460453108193851` |
| `catalog` | Bundle variable | `fe_med_prd` | `fe_med_stg` | `fe_med_prd` |
| `volume_catalog` | Bundle variable | `fe_med_prd` | `fe_med_prd` | `fe_med_prd` |
| `volume_schema` | Bundle variable | `volume_schema` | `volume_schema` | `volume_schema` |
| `volume_ref` | Bundle variable | `rsms_ref` | `rsms_ref` | `rsms_ref` |
| `volume_profiles` | Bundle variable | `rsms_profiles` | `rsms_profiles` | `rsms_profiles` |
| `landing_subfolder` | Bundle variable | `test` | `test` | `""` (vide) |
| `checkpoint_storage_account` | Bundle variable | `dlsmedclumeditdlfeprd001` | `dlsmedclumeditdlfeprd001` | `dlsmedclumeditdlfeprd001` |
| `checkpoint_container` | Bundle variable | `checkpoints` | `checkpoints` | `checkpoints` |
| `root_prefix` | Bundle variable | `/Workspace/Shared/.bundle` | `/Workspace/Shared/.bundle` | `/Workspace/Shared/.bundle` |
| `node_type` | Bundle variable | `Standard_DS3_v2` | `Standard_DS3_v2` | `Standard_DS3_v2` |
| `spark_version` | Bundle variable | `17.3.x-scala2.13` | `17.3.x-scala2.13` | `17.3.x-scala2.13` |

> `env` a ete supprime. Le catalog est passe directement via `base_parameters`. Les chemins Volumes et checkpoints sont construits dans les notebooks a partir des widgets `volume_*` et `checkpoint_*`.

## Troubleshooting

### Erreur : "Table already managed by another pipeline"
Les tables sont déjà détenues par un ancien pipeline. Supprimer l'ancien pipeline Databricks pour libérer la propriété, ou renommer les tables dans le nouveau bundle.

### Erreur : "Invalid characters in column names"
Ajouter `TBLPROPERTIES ('delta.columnMapping.mode' = 'name')` sur la table concernée (utilisé pour `raw_profiles` dans le bronze SDP).

### Erreur : "Authentication failed"
Vérifier que les variables `ARM_CLIENT_ID`, `ARM_CLIENT_SECRET`, `ARM_TENANT_ID` sont correctement configurées dans le Variable Group Azure DevOps, et que le Service Principal a accès au workspace Databricks cible. Si vous utilisez WIF, vérifier que le Service Connection est de type Workload Identity Federation et que le Federated Credential est correctement configuré sur l'App Registration.

### Le pipeline Classic échoue sur `ImportError: cannot import name ... from 'rsms.*'`
Depuis le refactoring, les notebooks utilisent des imports directs depuis le package `rsms/` (13 modules Python) au lieu de `%run "./common/utilities"`. Verifier que :
1. Le dossier `rsms/` est bien synchronise (`sync.include: rsms/**` dans `databricks.yml`)
2. La fonction importee existe dans le bon module (ex: `create_audit_schema` est dans `rsms.audit`, pas `rsms.catalog`)
3. Le `sys.path` inclut le repertoire parent de `rsms/` (fait automatiquement en Cell 1 de chaque notebook)

### Les tests d'intégration échouent avec "Table not found"
Les tables Unity Catalog doivent exister dans l'environnement cible avant d'exécuter les tests d'intégration. Lancer d'abord le pipeline de déploiement (SDP, DLT, ou Classic) puis les tests.

### Le rapport Markdown n'est pas généré
Vérifier que `pytest_md_report.py` est bien importé comme plugin dans la commande pytest. Le rapport est écrit dans `mocks/reports/` sur le workspace Databricks.

### `${rsms_catalog}` non résolu dans le SQL SDP
Vérifier que chaque pipeline dans `databricks.yml` a bien la section `configuration: rsms_catalog: ${var.catalog}`. Sans cette configuration, les fichiers SQL ne peuvent pas résoudre `${rsms_catalog}` et la lecture cross-pipeline échouera avec une erreur de catalog introuvable.
