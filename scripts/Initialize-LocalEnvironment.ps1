param([string]$EnvironmentFile = '.env')
$ErrorActionPreference = 'Stop'
$path = [IO.Path]::GetFullPath((Join-Path (Get-Location) $EnvironmentFile))
$workspace = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path + [IO.Path]::DirectorySeparatorChar
if (-not $path.StartsWith($workspace, [StringComparison]::OrdinalIgnoreCase)) {
    throw 'The environment file must stay inside this repository.'
}
$filename = [IO.Path]::GetFileName($path)
if (($filename -ne '.env' -and $filename -notlike '.env.*') -or $filename -eq '.env.example') {
    throw 'Use an ignored .env or .env.* filename for local credentials.'
}
if (Test-Path -LiteralPath $path) {
    $contents = Get-Content -LiteralPath $path -Raw
} else {
    $contents = Get-Content -LiteralPath (Join-Path $PSScriptRoot '../.env.example') -Raw
}

$rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
try {
    foreach ($name in 'POSTGRES_PASSWORD', 'AIRFLOW_METADATA_PASSWORD', 'AIRFLOW_ANALYTICS_PASSWORD', 'DASHBOARD_PASSWORD') {
        $blank = "(?m)^$name=[ `t]*`r?$"
        $present = "(?m)^$name="
        if ($contents -match $present -and $contents -notmatch $blank) { continue }
        $bytes = New-Object byte[] 24
        $rng.GetBytes($bytes)
        $line = $name + '=' + [BitConverter]::ToString($bytes).Replace('-', '').ToLowerInvariant()
        if ($contents -match $blank) { $contents = $contents -replace $blank, $line }
        else { $contents = $contents.TrimEnd() + "`n$line`n" }
    }
    Set-Content -LiteralPath $path -Encoding Ascii -NoNewline -Value $contents
} finally {
    $rng.Dispose()
}
Write-Output 'Local credentials are configured in the ignored environment file.'
