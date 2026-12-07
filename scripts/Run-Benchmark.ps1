param([int]$Count = 10000, [double]$Rate = 1000, [int]$Timeout = 180,
      [ValidateRange(1, 10)][int]$Trials = 1,
      [string]$ProjectName = '', [string]$EnvironmentFile = '')
$ErrorActionPreference = 'Stop'
$previousProject = $env:COMPOSE_PROJECT_NAME
$previousEnvFile = $env:COMPOSE_ENV_FILES
try {
if ($ProjectName) { $env:COMPOSE_PROJECT_NAME = $ProjectName }
if ($EnvironmentFile) { $env:COMPOSE_ENV_FILES = [IO.Path]::GetFullPath((Join-Path (Get-Location) $EnvironmentFile)) }
$stamp = [DateTime]::UtcNow.ToString('yyyyMMddTHHmmssfffZ')
$results = Join-Path (Get-Location) "results/benchmarks/$stamp"
New-Item -ItemType Directory -Force -Path $results | Out-Null
$repo = (Get-Location).Path.Replace('\','/')
$revision = git -c "safe.directory=$repo" rev-parse HEAD
$dirty = [bool]@(git -c "safe.directory=$repo" status --porcelain --untracked-files=no).Count
$sourceManifest = @(Get-ChildItem src,tests,airflow,requirements,docker,scripts -Recurse -File |
    Where-Object { $_.Extension -in '.py','.ps1','.txt','.Dockerfile' -or $_.Name -eq 'telemetry.Dockerfile' } |
    ForEach-Object { $_.FullName.Substring((Get-Location).Path.Length+1).Replace('\','/') + ' ' + (Get-FileHash -LiteralPath $_.FullName -Algorithm SHA256).Hash })
$sourceManifest += 'compose.yaml ' + (Get-FileHash compose.yaml -Algorithm SHA256).Hash
$sha = [Security.Cryptography.SHA256]::Create()
try { $sourceDigest = [BitConverter]::ToString($sha.ComputeHash([Text.Encoding]::UTF8.GetBytes((($sourceManifest | Sort-Object) -join "`n")))).Replace('-','').ToLowerInvariant() }
finally { $sha.Dispose() }
$resources = docker info --format '{{json .}}' | ConvertFrom-Json
if ($LASTEXITCODE -ne 0) { throw 'Docker information unavailable' }
$imageNames = @(docker compose --profile stream --profile test --profile airflow --profile dashboard config --images) | Sort-Object -Unique
if ($LASTEXITCODE -ne 0) { throw 'Image configuration unavailable' }
$inspectedImages = docker image inspect @imageNames | ConvertFrom-Json
if ($LASTEXITCODE -ne 0) { throw 'Build and pull all configured images before benchmarking' }
$images = @(foreach ($image in $inspectedImages) {
    [ordered]@{id=$image.Id; tags=$image.RepoTags; repo_digests=$image.RepoDigests}
})
$processor = if ($env:PROCESSOR_IDENTIFIER) { $env:PROCESSOR_IDENTIFIER } else { 'not collected' }
if ($env:OS -eq 'Windows_NT') {
    $processor = (Get-CimInstance Win32_Processor | Select-Object -First 1).Name
}
$metadata = [ordered]@{
    git_revision=$revision; tracked_worktree_dirty=$dirty; source_tree_sha256=$sourceDigest
    command="powershell -NoProfile -ExecutionPolicy Bypass -File scripts/Run-Benchmark.ps1 -Count $Count -Rate $Rate -Timeout $Timeout -Trials $Trials -ProjectName $ProjectName -EnvironmentFile $EnvironmentFile"
    host=[ordered]@{os=[Environment]::OSVersion.VersionString; processor=$processor; shell=$PSVersionTable.PSVersion.ToString()}
    docker=[ordered]@{engine=$resources.ServerVersion; os=$resources.OSType; architecture=$resources.Architecture; cpus=$resources.NCPU; memory_bytes=$resources.MemTotal; compose=(docker compose version --short)}
    images=$images
    running_services=@(docker compose ps --format json | ForEach-Object { $_ | ConvertFrom-Json } | Select-Object Service,State,Health)
}
$metadata | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath (Join-Path $results 'metadata.json') -Encoding UTF8
$run = [ordered]@{status='running'; requested_trials=$Trials; completed_trials=0; failed_trial=$null}
for ($trial = 1; $trial -le $Trials; $trial++) {
    $run | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $results 'run.json') -Encoding UTF8
    docker compose run --rm --no-deps -v "${results}:/results" --entrypoint python producer-tests tests/integration/benchmark.py --count $Count --rate $Rate --timeout $Timeout --metadata /results/metadata.json --output "/results/trial-$trial.json"
    if ($LASTEXITCODE -ne 0) {
        $run.status='failed'; $run.failed_trial=$trial
        $run | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $results 'run.json') -Encoding UTF8
        throw "Benchmark trial $trial failed; inspect its new artifacts"
    }
    $run.completed_trials=$trial
}
$run.status='passed'
$run | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $results 'run.json') -Encoding UTF8
Write-Output "Benchmark artifacts: results/benchmarks/$stamp"
} finally {
    $env:COMPOSE_PROJECT_NAME = $previousProject
    $env:COMPOSE_ENV_FILES = $previousEnvFile
}
