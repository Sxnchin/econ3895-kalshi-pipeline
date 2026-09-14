<#
.SYNOPSIS
  Full rebuild-from-raw (§0.1). Stops on the first failure.

.DESCRIPTION
  Every stage is idempotent (§0.4), so this is safe to run at any time and is
  also the recovery procedure after a bad load: delete warehouse.duckdb and
  re-run. Nothing here touches raw/ -- that is immutable by contract.
#>
param([string]$PythonExe = '')

$ErrorActionPreference = 'Stop'
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root

if (-not $PythonExe) {
    $venv = Join-Path $Root '.venv\Scripts\python.exe'
    if (Test-Path $venv) { $PythonExe = $venv }
    elseif (Test-Path 'C:\Python314\python.exe') { $PythonExe = 'C:\Python314\python.exe' }
    else { $PythonExe = 'python' }
}

$stages = @(
    @('normalize.load_kalshi', '--allow-empty'),
    @('normalize.load_candles', '--allow-empty'),
    @('normalize.load_odds', '--allow-empty'),
    @('normalize.load_scores', '--allow-empty'),
    @('normalize.load_runlog'),
    @('normalize.build_crosswalk'),
    @('normalize.build_paired')
)

Write-Output ("=== rebuild {0} ===" -f (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ'))
foreach ($s in $stages) {
    $mod = $s[0]
    $rest = @($s | Select-Object -Skip 1)
    Write-Output "--- $mod $rest ---"
    & $PythonExe -m $mod @rest
    if ($LASTEXITCODE -ne 0) {
        Write-Error "$mod failed with exit code $LASTEXITCODE"
        exit $LASTEXITCODE
    }
}
Write-Output '=== rebuild complete ==='
exit 0
