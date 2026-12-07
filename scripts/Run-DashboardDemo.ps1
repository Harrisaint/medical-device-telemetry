# A paced visual demonstration through Kafka, independent of benchmark measurements.
param([ValidateRange(60, 300)][int]$SecondsPerRate = 240)
$ErrorActionPreference = 'Stop'
foreach ($rate in 5, 10, 15) {
    $count = $rate * $SecondsPerRate
    $seed = 37 + $rate
    Write-Output "Demo phase: $rate events/s target, $count events, 1% invalid probability."
    docker compose run --rm producer --count $count --rate $rate --seed $seed --invalid-rate 0.01
    if ($LASTEXITCODE -ne 0) { throw 'Paced dashboard demonstration failed' }
}
Write-Output 'Demonstration publication completed. Wait for ingestion and select Last 15 minutes in Streamlit.'
