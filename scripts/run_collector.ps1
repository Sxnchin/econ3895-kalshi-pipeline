<#
.SYNOPSIS
  Wrapper the Windows Task Scheduler calls. One collector per invocation.

.DESCRIPTION
  Task Scheduler starts a process with a near-empty environment and an
  unpredictable working directory, which is how a collector that works
  interactively silently stops working at 1am. This wrapper pins both, then
  appends the exit code to logs\ so a failure is visible even if nobody is
  reading email.

  ODDS_API_KEY is NOT set here -- pipeline/config.py loads .env at import, so
  the key lives in exactly one place and never appears in a scheduled-task
  definition (which is world-readable to any local admin).

.EXAMPLE
  .\scripts\run_collector.ps1 -Collector odds_snapshot
  .\scripts\run_collector.ps1 -Collector rebuild
#>
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet('odds_snapshot', 'kalshi_markets', 'kalshi_candles', 'scores', 'rebuild',
                 'heartbeat', 'watchdog')]
    [string]$Collector,

    [string]$PythonExe = '',
    [string[]]$ExtraArgs = @()
)

$ErrorActionPreference = 'Stop'
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root

$LogDir = Join-Path $Root 'logs'
New-Item -ItemType Directory -Force -Path $LogDir | Out-Null
$LogFile = Join-Path $LogDir ("{0}.log" -f $Collector)

# Prefer a repo venv if one exists, else the configured interpreter, else PATH.
if (-not $PythonExe) {
    $venv = Join-Path $Root '.venv\Scripts\python.exe'
    if (Test-Path $venv) { $PythonExe = $venv }
    elseif (Test-Path 'C:\Python314\python.exe') { $PythonExe = 'C:\Python314\python.exe' }
    else { $PythonExe = 'python' }
}

# Tee-Object in Windows PowerShell 5.1 has no -Encoding and writes UTF-16LE,
# which collides with the UTF-8 written by Add-Content and leaves a log that is
# half NUL bytes. Write both streams explicitly instead.
function Write-Log {
    param([Parameter(ValueFromPipeline = $true)]$InputObject, [string]$Path)
    process {
        $line = if ($null -eq $InputObject) { '' } else { $InputObject.ToString() }
        Write-Output $line
        Add-Content -Path $Path -Value $line -Encoding utf8
    }
}

$stamp = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ')

if ($Collector -in @('heartbeat', 'watchdog')) {
    # Not a collector -- a read-only check that reports on the collectors.
    # heartbeat always notifies (it proves the checker itself is alive);
    # watchdog notifies only on a break, with de-duplication.
    $hc = Join-Path $Root 'tools\healthcheck.py'
    $mode = if ($Collector -eq 'heartbeat') { '--heartbeat' } else { '--alert-only' }
    Add-Content -Path $LogFile -Value "=== $stamp $Collector starting ===" -Encoding utf8
    & $PythonExe $hc $mode --notify ntfy *>&1 | Write-Log -Path $LogFile
    # 1 = degraded, 2 = broken. Both are real states, not runner failures, and
    # the notification has already gone out, so do not also fail the task.
    $code = 0
} elseif ($Collector -eq 'rebuild') {
    $target = Join-Path $Root 'scripts\rebuild.ps1'
    Add-Content -Path $LogFile -Value "=== $stamp rebuild starting ===" -Encoding utf8
    & $PythonExe -c "pass"  # fail fast if the interpreter is wrong
    & $target -PythonExe $PythonExe *>&1 | Write-Log -Path $LogFile
    $code = $LASTEXITCODE
} else {
    $script = Join-Path $Root ("collectors\{0}.py" -f $Collector)
    if (-not (Test-Path $script)) { throw "collector not found: $script" }
    Add-Content -Path $LogFile -Value "=== $stamp $Collector starting ===" -Encoding utf8
    & $PythonExe $script @ExtraArgs *>&1 | Write-Log -Path $LogFile
    $code = $LASTEXITCODE
}

$done = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ')
Add-Content -Path $LogFile -Value "=== $done $Collector exit=$code ===" -Encoding utf8

# Trim the log so an every-minute job cannot fill the disk over a season.
try {
    $max = 20000
    $lines = @(Get-Content -Path $LogFile -ErrorAction Stop)
    if ($lines.Count -gt $max) {
        $lines[($lines.Count - $max)..($lines.Count - 1)] |
            Set-Content -Path $LogFile -Encoding utf8
    }
} catch { }

exit $code
