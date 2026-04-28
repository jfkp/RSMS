# ==============================================================================
# Import pipeline_sdp depuis Databricks Workspace vers VS Code (local)
# Usage   : .\import_from_workspace.ps1
# Usage   : .\import_from_workspace.ps1 -Profile staging
# Prerequis : Databricks CLI v2 installe (pip install databricks-sdk)
#             Profil configure : databricks configure --profile dev
# ==============================================================================

param(
    [string]$Profile = "dev"
)

# -- Configuration -------------------------------------------------------------
$WorkspaceHost = "https://adb-2460453108193851.11.azuredatabricks.net"
$RemotePath    = "/Workspace/Users/jean.follykpodar.contractor@arcelormittal.com/pipeline_sdp"
$LocalDir      = ".\pipeline_sdp"

# -- Pre-flight checks ---------------------------------------------------------
Write-Host ""
Write-Host "=== Import pipeline_sdp depuis Databricks ===" -ForegroundColor Cyan
Write-Host "Profile   : $Profile"
Write-Host "Source    : $RemotePath"
Write-Host "Cible     : $LocalDir"
Write-Host ""

# Verifier que le CLI est installe
$cliCheck = Get-Command databricks -ErrorAction SilentlyContinue
if (-not $cliCheck) {
    Write-Host "[FATAL] Databricks CLI introuvable. Installez-le : pip install databricks-sdk" -ForegroundColor Red
    exit 1
}

# Verifier la version du CLI
Write-Host "CLI version :" -NoNewline
databricks --version
Write-Host ""

# Detecter Terraform local et configurer DATABRICKS_TF_EXEC_PATH + TF_VERSION
$tfCheck = Get-Command terraform -ErrorAction SilentlyContinue
if ($tfCheck) {
    $env:DATABRICKS_TF_EXEC_PATH = $tfCheck.Source
    # Recuperer la version dynamiquement (ex: "Terraform v1.14.8" -> "1.14.8")
    $tfVersionRaw = terraform --version 2>&1 | Select-Object -First 1
    $tfVersion = ($tfVersionRaw -replace '.*v', '')
    $env:DATABRICKS_TF_VERSION = $tfVersion
    Write-Host "Terraform : $($tfCheck.Source) (v$tfVersion)" -ForegroundColor Green
} else {
    Write-Host "Terraform : non trouve (le CLI tentera de le telecharger)" -ForegroundColor Yellow
}
Write-Host ""

# Test de connexion rapide
Write-Host "Test de connexion (profile=$Profile)..." -ForegroundColor Yellow
$testOutput = databricks workspace list "/" --profile $Profile 2>&1
if ($LASTEXITCODE -ne 0) {
    Write-Host "[FATAL] Connexion echouee avec le profil '$Profile'" -ForegroundColor Red
    Write-Host "  Erreur : $testOutput" -ForegroundColor Red
    Write-Host ""
    Write-Host "  Pour configurer le profil :" -ForegroundColor Yellow
    Write-Host "    databricks configure --profile $Profile --host $WorkspaceHost" -ForegroundColor Yellow
    Write-Host ""
    Write-Host "  Ou definir les variables d'environnement :" -ForegroundColor Yellow
    Write-Host "    `$env:DATABRICKS_HOST = '$WorkspaceHost'" -ForegroundColor Yellow
    Write-Host "    `$env:DATABRICKS_TOKEN = '<votre-token>'" -ForegroundColor Yellow
    exit 1
}
Write-Host "  [OK] Connexion reussie" -ForegroundColor Green
Write-Host ""

# Creer le repertoire local
New-Item -ItemType Directory -Force -Path $LocalDir | Out-Null

$success = 0
$errors  = 0

# -- Fichiers bruts (.sql, .yml, .ps1) ----------------------------------------
$files = @(
    "databricks.yml",
    "load_to_bronze.sql",
    "load_to_silver.sql",
    "load_to_gold.sql",
    "import_from_workspace.ps1"
)

Write-Host "--- Fichiers ---" -ForegroundColor Yellow
foreach ($f in $files) {
    $output = databricks workspace export "$RemotePath/$f" --file "$LocalDir\$f" --profile $Profile 2>&1
    if ($LASTEXITCODE -eq 0) {
        Write-Host "  [OK] $f" -ForegroundColor Green
        $success++
    } else {
        Write-Host "  [ERREUR] $f" -ForegroundColor Red
        Write-Host "           $output" -ForegroundColor DarkRed
        $errors++
    }
}

# -- Notebooks (exportes en .ipynb format JUPYTER) -----------------------------
$notebooks = @(
    "deploy_sdp",
    "audit_setup",
    "audit_validation",
    "rsms_pipeline"
)

Write-Host ""
Write-Host "--- Notebooks (.ipynb) ---" -ForegroundColor Yellow
foreach ($nb in $notebooks) {
    $output = databricks workspace export "$RemotePath/$nb" --file "$LocalDir\$nb.ipynb" --format JUPYTER --profile $Profile 2>&1
    if ($LASTEXITCODE -eq 0) {
        Write-Host "  [OK] $nb.ipynb" -ForegroundColor Green
        $success++
    } else {
        Write-Host "  [ERREUR] $nb" -ForegroundColor Red
        Write-Host "           $output" -ForegroundColor DarkRed
        $errors++
    }
}

# -- Resume --------------------------------------------------------------------
Write-Host ""
Write-Host "=== Resume ===" -ForegroundColor Cyan
Write-Host "  Exportes : $success" -ForegroundColor Green
if ($errors -gt 0) {
    Write-Host "  Erreurs  : $errors" -ForegroundColor Red
} else {
    Write-Host "  Erreurs  : $errors" -ForegroundColor Green
}
Write-Host ""

if ($errors -eq 0) {
    Write-Host "Tous les fichiers exportes avec succes vers $LocalDir" -ForegroundColor Green
} else {
    Write-Host "Certains fichiers n'ont pas pu etre exportes." -ForegroundColor Red
}

Write-Host ""
Get-ChildItem $LocalDir | Format-Table Name, Length, LastWriteTime
