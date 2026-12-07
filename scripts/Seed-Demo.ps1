# Publishes synthetic history through the existing producer; changes only the selected Compose stack.
$ErrorActionPreference = 'Stop'
$now = [DateTime]::UtcNow
for ($batch = 12; $batch -ge 0; $batch--) {
    $at = $now.AddMinutes(-5 * $batch).ToString('yyyy-MM-ddTHH:mm:ssZ')
    $seed = 42 + $batch
    docker compose run --rm producer --count 100 --rate 200 --seed $seed --start-at $at
    if ($LASTEXITCODE -ne 0) { throw 'Synthetic demo publication failed' }
}
docker compose run --rm producer --count 20 --rate 200 --seed 42 --invalid-rate 1
if ($LASTEXITCODE -ne 0) { throw 'Synthetic quarantine publication failed' }
Write-Output 'Published 1,300 valid synthetic events and 20 deliberately invalid records; wait for ingestion before refreshing.'
