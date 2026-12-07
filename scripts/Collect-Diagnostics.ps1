param([string]$OutputDirectory = 'results/diagnostics')
$ErrorActionPreference = 'Continue'
New-Item -ItemType Directory -Force -Path $OutputDirectory | Out-Null
$lines = @(docker compose ps --all --format json 2>$null | ForEach-Object {
    # Full Compose JSON includes labels containing absolute host bind-mount paths.
    $_ | ConvertFrom-Json | Select-Object Service,State,Health,ExitCode |
        ConvertTo-Json -Compress
})
# Airflow standalone logs contain a generated login password: never collect them.
$lines += @(docker compose logs --no-color --tail 80 consumer kafka postgres dashboard 2>&1)
$text = $lines -join "`n"
$envFile = if ($env:COMPOSE_ENV_FILES) { $env:COMPOSE_ENV_FILES } else { '.env' }
if (Test-Path -LiteralPath $envFile) {
    Get-Content -LiteralPath $envFile | ForEach-Object {
        if ($_ -match '^([A-Z_]*(?:PASSWORD|SECRET|TOKEN|KEY))=(.+)$') {
            $value = $Matches[2].Trim().Trim('"').Trim("'")
            if ($value.Length -ge 4) { $text = $text.Replace($value, '[REDACTED]') }
        }
    }
}
$text = $text -replace '(?i)[A-Z]:[\\/]+Users[\\/]+[^\\/\s"''<>]+', '[LOCAL_USER]'
Set-Content -LiteralPath (Join-Path $OutputDirectory 'diagnostics.txt') -Value $text -Encoding UTF8
