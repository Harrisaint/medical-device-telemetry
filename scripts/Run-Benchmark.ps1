param([int]$Count = 10000, [double]$Rate = 1000, [int]$Timeout = 180)
$ErrorActionPreference = 'Stop'
$results = Join-Path (Get-Location) 'results'
New-Item -ItemType Directory -Force -Path $results | Out-Null
docker compose run --rm --no-deps -v "${results}:/results" --entrypoint python producer-tests tests/integration/benchmark.py --count $Count --rate $Rate --timeout $Timeout
if ($LASTEXITCODE -ne 0) { throw 'Benchmark failed' }
