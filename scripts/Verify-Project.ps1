param(
    [ValidatePattern('^mdt-verify-[a-z0-9-]+$')][string]$ProjectName = ('mdt-verify-' + (Get-Date -Format 'yyyyMMddHHmmss')),
    [string]$EnvironmentFile = '.env.verify',
    [int]$AirflowPort = 18080,
    [int]$DashboardPort = 18501,
    [switch]$SkipAirflow,
    [switch]$KeepRunning
)
$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
if ((Get-Location).Path -ne $repo) { throw 'Run verification from the repository root.' }
$old = @{}
foreach ($name in 'COMPOSE_PROJECT_NAME','COMPOSE_ENV_FILES','AIRFLOW_PORT','DASHBOARD_PORT') {
    $old[$name] = [Environment]::GetEnvironmentVariable($name)
}
$reportDir = Join-Path $repo "results/$ProjectName"
if (Test-Path -LiteralPath $reportDir) { throw 'Result directory already exists; choose a new project name to preserve evidence.' }
New-Item -ItemType Directory -Force -Path $reportDir | Out-Null
$steps = @()
$ownsProject = $false
function Invoke-Step($name, [scriptblock]$command) {
    $timer = [Diagnostics.Stopwatch]::StartNew()
    $status = 'failed'
    try { & $command; $status = 'passed' }
    finally { $script:steps += [ordered]@{name=$name; status=$status; seconds=[Math]::Round($timer.Elapsed.TotalSeconds,3)} }
}
function Assert-Command($name) {
    if ($LASTEXITCODE -ne 0) { throw "$name failed with exit code $LASTEXITCODE" }
}
try {
    if (@(docker ps -aq --filter "label=com.docker.compose.project=$ProjectName").Count) {
        throw 'Verification requires a new project name; existing containers will not be overwritten.'
    }
    Assert-Command 'Existing-project check'
    if (@(docker volume ls -q --filter "label=com.docker.compose.project=$ProjectName").Count) {
        throw 'Verification requires fresh volumes; choose a new project name.'
    }
    Assert-Command 'Existing-volume check'
    $ownsProject = $true
    & (Join-Path $PSScriptRoot 'Initialize-LocalEnvironment.ps1') -EnvironmentFile $EnvironmentFile
    $env:COMPOSE_PROJECT_NAME = $ProjectName
    $env:COMPOSE_ENV_FILES = [IO.Path]::GetFullPath((Join-Path $repo $EnvironmentFile))
    $env:AIRFLOW_PORT = "$AirflowPort"
    $env:DASHBOARD_PORT = "$DashboardPort"
    # Linux bind mounts retain host ownership; let test processes write reports
    # as the invoking user. Windows Docker Desktop handles the mount mapping.
    $testUserArgs = @()
    if ([Environment]::OSVersion.Platform -eq [PlatformID]::Unix) {
        $testHostUid = id -u
        Assert-Command 'Test report user lookup'
        $testHostGid = id -g
        Assert-Command 'Test report group lookup'
        $testUserArgs = @('--user', "${testHostUid}:${testHostGid}")
    }
    Invoke-Step 'compose' { docker compose --profile airflow --profile dashboard --profile test config --quiet; Assert-Command 'Compose validation' }
    Invoke-Step 'build' { docker compose build producer consumer producer-tests dashboard dashboard-tests; Assert-Command 'Build' }
    Invoke-Step 'infrastructure' { & (Join-Path $repo 'tests/integration/verify-phase1.ps1') }
    Invoke-Step 'infrastructure-failure-cleanup' { & (Join-Path $repo 'tests/integration/verify-cleanup.ps1') }
    Invoke-Step 'dashboard-setup' { docker compose --profile dashboard up -d --wait --wait-timeout 180 consumer dashboard; Assert-Command 'Dashboard startup' }
    Invoke-Step 'unit' {
        docker compose run --rm --no-deps @testUserArgs -v "${reportDir}:/results" producer-tests -q tests/unit --junitxml=/results/unit.xml
        Assert-Command 'Unit tests'
    }
    Invoke-Step 'streaming' {
        docker compose run --rm --no-deps @testUserArgs -v "${reportDir}:/results" producer-tests -q tests/integration/test_kafka_producer.py tests/integration/test_kafka_postgres_consumer.py --junitxml=/results/streaming.xml
        Assert-Command 'Streaming tests'
    }
    Invoke-Step 'dashboard' {
        docker compose run --rm --no-deps @testUserArgs -v "${reportDir}:/results" dashboard-tests --junitxml=/results/dashboard.xml
        Assert-Command 'Dashboard tests'
    }
    if (-not $SkipAirflow) {
        Invoke-Step 'airflow-startup' { docker compose --profile airflow up -d airflow; Assert-Command 'Airflow startup'; & (Join-Path $PSScriptRoot 'Wait-Airflow.ps1') }
        Invoke-Step 'airflow' { & (Join-Path $repo 'tests/integration/verify-airflow.ps1') }
        Invoke-Step 'airflow-failure-cleanup' { & (Join-Path $repo 'tests/integration/verify-cleanup.ps1') -IncludeAirflow }
    }
    Write-Output 'All requested project verification checks passed.'
} finally {
    $revision = git -c "safe.directory=$($repo.Replace('\','/'))" rev-parse HEAD
    $dirty = [bool]@(git -c "safe.directory=$($repo.Replace('\','/'))" status --porcelain --untracked-files=no).Count
    [ordered]@{timestamp_utc=[DateTime]::UtcNow.ToString('o'); revision=$revision; tracked_worktree_dirty=$dirty; project=$ProjectName; airflow_skipped=[bool]$SkipAirflow; steps=$steps} |
        ConvertTo-Json -Depth 6 | Set-Content -LiteralPath (Join-Path $reportDir 'verification.json') -Encoding UTF8
    if ($ownsProject -and $env:COMPOSE_PROJECT_NAME -eq $ProjectName) {
        & (Join-Path $PSScriptRoot 'Collect-Diagnostics.ps1') -OutputDirectory $reportDir
        if (-not $KeepRunning) { docker compose --profile airflow --profile dashboard stop }
    }
    foreach ($name in $old.Keys) { [Environment]::SetEnvironmentVariable($name, $old[$name]) }
}
