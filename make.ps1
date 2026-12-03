<#
  Real Estate Data Accelerator: Windows PowerShell equivalent of the Makefile.
  Usage:  .\make.ps1 <target> [-File path] [-Dataset name] [-BackupDir dir] [-Large]
  Examples:
    .\make.ps1 install
    .\make.ps1 test
    .\make.ps1 up ; .\make.ps1 seed
    .\make.ps1 run-file -File data/synthetic/rent_roll/messy_1.csv -Dataset rent_roll_files
  If scripts are blocked:  powershell -ExecutionPolicy Bypass -File .\make.ps1 <target>
#>
param(
    [Parameter(Position = 0)] [string] $Target = "help",
    [string] $File = "data/synthetic/unit_inventory/clean.csv",
    [string] $Dataset = "units_files",
    [string] $BackupDir = "",
    [switch] $Large
)

$ErrorActionPreference = "Stop"
# Docker Compose v5 builds through `buildx bake`, which only lets a build read files under the current
# directory and compares paths case-sensitively. VS Code often opens folders as `c:\...` while Docker
# resolves `C:\...`, so every build then fails with "additional privileges requested: --allow=fs.read=...".
# Running from the path with an upper-case drive letter avoids that.
$root = (Resolve-Path $PSScriptRoot).Path
if ($root -match '^[a-z]:') { $root = $root.Substring(0, 1).ToUpper() + $root.Substring(1) }
Set-Location $root
$env:PYTHONUTF8 = "1"

function Invoke-Step {
    # Run a native command and stop on a non-zero exit code.
    param([string] $Exe, [string[]] $Arguments)
    Write-Host "> $Exe $($Arguments -join ' ')" -ForegroundColor DarkGray
    & $Exe @Arguments
    if ($LASTEXITCODE -ne 0) { throw "'$Exe $($Arguments -join ' ')' failed with exit code $LASTEXITCODE" }
}

function Initialize-Env {
    # creates .env, or adds values introduced by newer versions; existing values are kept
    Invoke-Step uv @("run", "python", "tools/make_env.py")
}

$MetadataCompose = @("compose", "-f", "docker-compose.yml", "-f", "docker-compose.openmetadata.yml")

function Invoke-Test { Invoke-Step uv @("run", "--group", "ui", "pytest", "-m", "not slow and not postgres") }

function Invoke-TestPg {
    docker rm -f rda-pg-test 2>$null | Out-Null
    Invoke-Step docker @("run", "-d", "--name", "rda-pg-test", "-e", "POSTGRES_PASSWORD=pg", "-p", "55432:5432", "postgres:16-alpine")
    do { Start-Sleep -Seconds 1; docker exec rda-pg-test pg_isready -U postgres 2>$null | Out-Null } until ($LASTEXITCODE -eq 0)
    $env:RDA_TEST_PG_URL = "postgresql+psycopg://postgres:pg@localhost:55432/postgres"
    try { Invoke-Step uv @("run", "pytest", "-m", "postgres") }
    finally { docker rm -f rda-pg-test | Out-Null; Remove-Item Env:RDA_TEST_PG_URL }
}

function Invoke-Perf { Invoke-Step uv @("run", "python", "-m", "tools.perf.pipeline_perf", "--out", "docs/performance_results.md") }

# pg_dump/pg_restore files are binary: copy them with `docker compose cp` instead of PowerShell redirection,
# which would re-encode the bytes.
function Backup-Db([string] $Service, [string] $User, [string] $Db, [string] $Dir) {
    Invoke-Step docker @("compose", "exec", "-T", $Service, "pg_dump", "-U", $User, "-Fc", "-f", "/tmp/$Db.dump", $Db)
    Invoke-Step docker @("compose", "cp", "${Service}:/tmp/$Db.dump", "$Dir/$Db.dump")
    Invoke-Step docker @("compose", "exec", "-T", $Service, "rm", "-f", "/tmp/$Db.dump")
}

function Restore-Db([string] $Service, [string] $User, [string] $Db, [string] $Dir) {
    Invoke-Step docker @("compose", "cp", "$Dir/$Db.dump", "${Service}:/tmp/$Db.dump")
    Invoke-Step docker @("compose", "exec", "-T", $Service, "pg_restore", "-U", $User, "-d", $Db, "--clean", "--if-exists", "/tmp/$Db.dump")
    Invoke-Step docker @("compose", "exec", "-T", $Service, "rm", "-f", "/tmp/$Db.dump")
}

function Invoke-Mirror([string] $Mode, [string] $Dir) {
    $abs = (Resolve-Path $Dir).Path
    $scripts = (Resolve-Path "infra/minio").Path
    Invoke-Step docker @("compose", "run", "--rm", "-T", "-v", "${abs}:/backup", "-v", "${scripts}:/scripts:ro",
        "--entrypoint", "/bin/sh", "minio-init", "/scripts/mirror.sh", $Mode)
    return $abs
}

switch ($Target) {
    "help" {
        @"
Targets (.\make.ps1 <target>):
  install    install the development environment (uv)
  env        create .env with random local secrets
  up         build and start every service and wait for the health checks (UI: http://localhost:8501)
  up-metadata  as up, plus OpenMetadata (catalog + lineage, http://localhost:8585); needs ~3 GB more RAM
  down       stop everything, OpenMetadata included (volumes are kept)
  ui         run the Streamlit UI locally against the API on localhost:8000
  ps         service status
  logs       follow logs
  seed       demo users, connection, datasets and synthetic files
  test       unit + golden + end-to-end tests (no services needed)
  test-pg    PostgreSQL tests against a throwaway container
  test-all   test + test-pg + perf
  lint       ruff + mypy
  fmt        format and auto-fix
  run-file   upload -File to -Dataset through the running API
  synth      synthetic files in .\data\synthetic (-Large adds the 500,000 x 40 file)
  perf       500,000 x 40 increment end to end
  spike      Polars read spike
  openapi    regenerate docs\openapi.json
  backup     DB dumps, object storage mirror and connection store into backups\<timestamp>
  restore    restore -BackupDir backups\<timestamp>
"@
    }
    "install" { Invoke-Step uv @("sync") }
    "env" { Initialize-Env }
    "up" { Initialize-Env; Invoke-Step docker @("compose", "up", "-d", "--build", "--wait") }
    "up-metadata" { Initialize-Env; Invoke-Step docker ($MetadataCompose + @("up", "-d", "--build", "--wait")) }
    "down" { Invoke-Step docker ($MetadataCompose + @("down")) }
    "ui" { Invoke-Step uv @("run", "--group", "ui", "streamlit", "run", "ui/app.py") }
    "ps" { Invoke-Step docker @("compose", "ps") }
    "logs" { Invoke-Step docker @("compose", "logs", "-f", "--tail=200") }
    "seed" {
        Invoke-Step docker @("compose", "exec", "-T", "worker", "python", "-m", "tools.synthetic.generator", "--out", "/data/synthetic")
        Invoke-Step docker @("compose", "exec", "-T", "worker", "python", "-m", "tools.demo.seed_demo")
    }
    "test" { Invoke-Test }
    "test-pg" { Invoke-TestPg }
    "test-all" { Invoke-Test; Invoke-TestPg; Invoke-Perf }
    "lint" {
        Invoke-Step uv @("run", "ruff", "check", "src", "tests", "tools", "airflow", "ui")
        Invoke-Step uv @("run", "ruff", "format", "--check", "src", "tests", "tools", "airflow", "ui")
        Invoke-Step uv @("run", "mypy")
    }
    "fmt" {
        Invoke-Step uv @("run", "ruff", "format", "src", "tests", "tools", "airflow", "ui")
        Invoke-Step uv @("run", "ruff", "check", "--fix", "src", "tests", "tools", "airflow", "ui")
    }
    "run-file" {
        $inContainer = "/data/" + (($File -replace '\\', '/') -replace '^data/', '')
        Invoke-Step docker @("compose", "exec", "-T", "worker", "python", "-m", "tools.demo.upload", "--dataset", $Dataset, "--file", $inContainer)
    }
    "synth" {
        $synthArgs = @("run", "python", "-m", "tools.synthetic.generator", "--out", "data/synthetic")
        if ($Large) { $synthArgs += "--large" }
        Invoke-Step uv $synthArgs
    }
    "perf" { Invoke-Perf }
    "spike" { Invoke-Step uv @("run", "python", "-m", "tools.perf.spike", "--out", "docs/spike_results.md") }
    "openapi" { Invoke-Step uv @("run", "python", "-m", "rda.cli", "openapi", "--out", "docs/openapi.json") }
    "backup" {
        if (-not $BackupDir) { $BackupDir = "backups/" + (Get-Date -Format "yyyyMMdd-HHmmss") }
        New-Item -ItemType Directory -Force $BackupDir | Out-Null
        Backup-Db "postgres-app" "rda" "rda_app" $BackupDir
        Backup-Db "postgres-source" "postgres" "rda_demo" $BackupDir
        $abs = Invoke-Mirror "backup" $BackupDir
        Invoke-Step docker @("compose", "run", "--rm", "-T", "--no-deps", "-v", "${abs}:/backup", "--entrypoint", "/bin/sh",
            "worker", "-c", "cp -a /secrets /backup/secrets")
        Write-Host "backup written to $BackupDir"
    }
    "restore" {
        if (-not $BackupDir -or -not (Test-Path $BackupDir)) { throw "set -BackupDir backups\<timestamp>" }
        Invoke-Step docker @("compose", "stop", "api", "airflow-scheduler", "airflow-webserver", "worker")
        Restore-Db "postgres-app" "rda" "rda_app" $BackupDir
        Restore-Db "postgres-source" "postgres" "rda_demo" $BackupDir
        $abs = Invoke-Mirror "restore" $BackupDir
        Invoke-Step docker @("compose", "run", "--rm", "-T", "--no-deps", "-v", "${abs}:/backup", "--entrypoint", "/bin/sh",
            "worker", "-c", "cp -a /backup/secrets/. /secrets/")
        Invoke-Step docker @("compose", "up", "-d", "--wait")
    }
    default { throw "Unknown target '$Target'. Run .\make.ps1 help" }
}
