<#
  One-command demo of the local build (Windows PowerShell or PowerShell 7).

      cd local
      .\demo.ps1            # data, containers, initial load, then opens the dashboard
      .\demo.ps1 -Stream    # the same, then streams the 2015 events through Kafka

  What it does:
    1. unzips the six source CSVs into data\raw (skipped if they are already there)
    2. docker compose up -d: Kafka, Kafka UI, consumer, Airflow, dashboard
    3. waits until Airflow answers
    4. triggers toystore_pipeline with {"source": "initial"} and waits for it to finish
    5. with -Stream: switches on toystore_incremental and runs the Kafka producer
    6. opens the dashboard, Airflow and Kafka UI

  Needs only Docker Desktop. If PowerShell refuses to run scripts:
      powershell -ExecutionPolicy Bypass -File .\demo.ps1
#>
param([switch]$Stream, [int]$TimeoutMinutes = 15)
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

function Step($text) { Write-Host "`n==> $text" -ForegroundColor Cyan }

# 1. source data
Step "Source data"
$raw = Join-Path $PSScriptRoot "data\raw"
if ((Test-Path $raw) -and ((Get-ChildItem $raw -Filter *.csv -ErrorAction SilentlyContinue).Count -ge 6)) {
    Write-Host "data\raw already has the six CSVs"
} else {
    $zip = Join-Path (Split-Path $PSScriptRoot -Parent) "Toy Store E-Commerce Database.zip"
    $tmp = Join-Path $env:TEMP "toystore_zip"
    Expand-Archive -Path $zip -DestinationPath $tmp -Force
    New-Item -ItemType Directory -Force -Path $raw | Out-Null
    Get-ChildItem $tmp -Recurse -Filter *.csv | Copy-Item -Destination $raw -Force
    Remove-Item $tmp -Recurse -Force
    Write-Host "unzipped $((Get-ChildItem $raw -Filter *.csv).Count) CSV files"
}
New-Item -ItemType Directory -Force -Path (Join-Path $PSScriptRoot "data\warehouse") | Out-Null

# 2. containers
Step "Starting the containers"
docker compose up -d
if ($LASTEXITCODE -ne 0) { throw "docker compose up failed: is Docker Desktop running?" }

# 3. Airflow
Step "Waiting for Airflow (the first start installs dbt inside the container and can take a few minutes)"
$deadline = (Get-Date).AddMinutes($TimeoutMinutes)
do {
    Start-Sleep -Seconds 10
    try { $ok = (Invoke-WebRequest -UseBasicParsing -TimeoutSec 5 "http://localhost:8080/api/v2/monitor/health").StatusCode -eq 200 }
    catch { $ok = $false }
    if ((Get-Date) -gt $deadline) { throw "Airflow did not start in $TimeoutMinutes minutes: docker compose logs airflow" }
    Write-Host -NoNewline "."
} until ($ok)
Write-Host " ready"

# 4. initial load
Step "Initial load (toystore_pipeline, source = initial)"
'{"source":"initial"}' | Set-Content -Encoding ascii (Join-Path $PSScriptRoot "data\demo_conf.json")
$runId = "demo_" + (Get-Date -Format "yyyyMMddTHHmmss")
docker compose exec airflow airflow dags unpause toystore_pipeline | Out-Null
if ($LASTEXITCODE -ne 0) { throw "failed to unpause toystore_pipeline" }
docker compose exec airflow bash -c "airflow dags trigger toystore_pipeline --run-id $runId --conf `$(cat /opt/airflow/project/data/demo_conf.json)" | Out-Null
if ($LASTEXITCODE -ne 0) { throw "failed to trigger toystore_pipeline" }
Write-Host "run $runId started; follow it at http://localhost:8080"
$deadline = (Get-Date).AddMinutes($TimeoutMinutes)
do {
    Start-Sleep -Seconds 10
    $runs = docker compose exec airflow airflow dags list-runs toystore_pipeline -o json 2>$null | Out-String
    try { $state = ($runs.Substring($runs.IndexOf("[")) | ConvertFrom-Json | Where-Object { $_.run_id -eq $runId }).state }
    catch { $state = $null }
    Write-Host -NoNewline "."
    if ((Get-Date) -gt $deadline) { throw "the initial load is still running after $TimeoutMinutes minutes" }
} until ($state -in @("success", "failed"))
Write-Host " $state"
if ($state -ne "success") { throw "the initial load failed: open http://localhost:8080 and look at the red task" }

# 5. streaming
if ($Stream) {
    Step "Streaming the 2015 events through Kafka"
    docker compose exec airflow airflow dags unpause toystore_incremental | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "failed to unpause toystore_incremental" }
    docker compose run --rm producer --speed 86400
    Write-Host "events sent; toystore_incremental loads them every 5 minutes"
}

# 6. open everything
Step "Done"
Write-Host "Dashboard  http://localhost:8501"
Write-Host "Airflow    http://localhost:8080"
Write-Host "Kafka UI   http://localhost:8081"
Write-Host "Stop with: docker compose stop   (not 'down', which removes the containers)"
Start-Process "http://localhost:8501"
