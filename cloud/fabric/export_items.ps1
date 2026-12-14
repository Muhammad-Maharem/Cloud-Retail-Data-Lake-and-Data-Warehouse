# Export every item of the Fabric workspace into cloud/fabric/items with the Fabric CLI (fab).
# Fabric's own Git integration cannot be used on the DEPI tenant (GitHub sync and cross-region
# Azure DevOps sync are both turned off by the tenant admin), so this script is how the
# workspace definitions get into the repo. Run it from PowerShell:
#
#   powershell -ExecutionPolicy Bypass -File .\cloud\fabric\export_items.ps1
#
# The Fabric capacity (adelcap) must be running while it exports. Pause it again afterwards.
#   Add -AzureCli to sign in through an existing 'az login' session instead of the browser
#   (use it if the browser sign-in fails with "Failed to get access token").
param(
    [string]$Workspace = "toy-store-project",
    [switch]$AzureCli
)
# Continue, not Stop: Windows PowerShell 5.1 would turn any stderr line of fab or pip into a
# terminating error. Each step checks $LASTEXITCODE itself.
$ErrorActionPreference = "Continue"
$Out = Join-Path $PSScriptRoot "items"

if (-not (Get-Command fab -ErrorAction SilentlyContinue)) {
    Write-Host "Installing the Fabric CLI (ms-fabric-cli)..."
    python -m pip install --upgrade ms-fabric-cli
    if ($LASTEXITCODE -ne 0) { throw "pip install ms-fabric-cli failed" }
}

# Already signed in? 'fab ls' lists the workspaces and works even while the capacity is paused.
fab ls *> $null
if ($LASTEXITCODE -ne 0) {
    if ($AzureCli) {
        fab auth login --azure-cli
    } else {
        fab auth logout *> $null
        Write-Host "Sign in to Fabric: choose the web browser option and use your DEPI account."
        fab auth login
    }
    if ($LASTEXITCODE -ne 0) {
        throw "fab auth login failed. Try: az login, then run this script again with -AzureCli"
    }
}

# Start from an empty folder so items deleted in Fabric also disappear from the repo.
if (Test-Path $Out) { Remove-Item $Out -Recurse -Force }
New-Item -ItemType Directory -Path $Out | Out-Null

Write-Host "Exporting $Workspace.Workspace to $Out ..."
fab export "$Workspace.Workspace" -o $Out -a -f
if ($LASTEXITCODE -ne 0) {
    throw "fab export failed. Is the capacity running? Resume adelcap in the Azure portal and try again."
}

python (Join-Path $PSScriptRoot "validate_items.py")
if ($LASTEXITCODE -ne 0) { throw "the exported items did not pass validation" }

Write-Host ""
Write-Host "Done. Review the changes with 'git status', commit them, and pause the capacity."
