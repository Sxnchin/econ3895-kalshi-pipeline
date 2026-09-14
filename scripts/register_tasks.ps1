<#
.SYNOPSIS
  Install (or remove) the collection schedule in Windows Task Scheduler.

.DESCRIPTION
  The spec assumes cron + flock. This box is Windows 11, which has neither, so
  the same cadences are expressed as scheduled tasks. Overlap protection does
  NOT come from the scheduler here -- pipeline/lock.py holds a single-instance
  lock inside each collector, which works identically on both platforms.

  TIMEZONE. Task Scheduler triggers fire in LOCAL time. This machine is on
  Pacific; the spec's daily jobs are specified in Eastern. Pacific is always
  ET-3 (both zones shift on the same dates), so:

        04:00 ET  ->  01:00 PT      kalshi_candles
        06:00 ET  ->  03:00 PT      scores
        07:00 ET  ->  04:00 PT      rebuild

  If this ever moves to an Eastern box, pass -EtOffsetHours 0.

.EXAMPLE
  powershell -ExecutionPolicy Bypass -File .\scripts\register_tasks.ps1
  powershell -ExecutionPolicy Bypass -File .\scripts\register_tasks.ps1 -Unregister
#>
param(
    [switch]$Unregister,
    [int]$EtOffsetHours = -3,          # local clock minus ET; Pacific = -3
    [string]$Prefix = 'ECON3895'
)

$ErrorActionPreference = 'Stop'
$Root = Split-Path -Parent $PSScriptRoot

# The scheduled action is pythonw.exe, NOT powershell.exe. Task Scheduler
# launching powershell pops a visible console window on every run, and
# odds_snapshot runs frequently -- a terminal flashing on screen all day. A
# monitor nobody can stand to leave running gets switched off. pythonw has no
# console subsystem, and scripts/run_collector.py additionally spawns its
# children with CREATE_NO_WINDOW, because a console-less parent still hands its
# children a fresh console otherwise. Both halves are required.
# scripts/run_collector.ps1 is kept for interactive use, where output is wanted.
$Runner = Join-Path $Root 'scripts\run_collector.py'
$PythonW = ''
foreach ($cand in @((Join-Path $Root '.venv\Scripts\pythonw.exe'),
                    'C:\Python314\pythonw.exe')) {
    if (Test-Path $cand) { $PythonW = $cand; break }
}
if (-not $PythonW) {
    $g = Get-Command pythonw.exe -ErrorAction SilentlyContinue
    if ($g) { $PythonW = $g.Source }
}
if (-not $PythonW) { throw 'pythonw.exe not found -- required for windowless runs' }

function Get-LocalTime([int]$EtHour, [int]$EtMinute) {
    $h = ($EtHour + $EtOffsetHours) % 24
    if ($h -lt 0) { $h += 24 }
    return (Get-Date -Hour $h -Minute $EtMinute -Second 0)
}

# name, cadence, ET hour (daily only), extra args
$Tasks = @(
    @{ Name = 'odds_snapshot';  Kind = 'minutes'; Every = 1;  EtHour = $null },
    @{ Name = 'kalshi_markets'; Kind = 'minutes'; Every = 5;  EtHour = $null },
    # These three were 'daily' at 04:00/06:00/07:00 ET -- i.e. 01:00/03:00/04:00
    # PACIFIC, which on a laptop means "never". They did not run for three days
    # (2026-09-10 -> 09-13) because the lid was shut every night, and
    # -StartWhenAvailable did not recover them.
    #
    # Interval triggers are the right shape for a machine that is awake at
    # unpredictable times: a missed tick just runs at the next one, with no
    # catch-up semantics to rely on. All three are idempotent, so running them
    # several times a day costs nothing but CPU.
    #
    # kalshi_candles is the most frequent because it is the PERISHABLE one:
    # candles are only fetchable while a market is still listed, and it is the
    # primary Kalshi closing-price source. Kalshi is free, so frequency is free.
    @{ Name = 'kalshi_candles'; Kind = 'minutes'; Every = 240; EtHour = $null },
    # scores costs 2 credits per league per run. daysFrom=3 means each run
    # re-covers three days, so a missed run is self-healing -- 12h is plenty.
    @{ Name = 'scores';         Kind = 'minutes'; Every = 720; EtHour = $null },
    @{ Name = 'rebuild';        Kind = 'minutes'; Every = 360; EtHour = $null },
    # Watchdogs. These do NOT collect -- they report on the collectors.
    @{ Name = 'heartbeat';      Kind = 'minutes'; Every = 360; EtHour = $null },
    @{ Name = 'watchdog';       Kind = 'minutes'; Every = 30;  EtHour = $null }
)

if ($Unregister) {
    foreach ($t in $Tasks) {
        $n = "$Prefix-$($t.Name)"
        try {
            Unregister-ScheduledTask -TaskName $n -Confirm:$false -ErrorAction Stop
            Write-Output "removed $n"
        } catch { Write-Output "not present: $n" }
    }
    exit 0
}

if (-not (Test-Path $Runner)) { throw "runner not found: $Runner" }

foreach ($t in $Tasks) {
    $name = "$Prefix-$($t.Name)"

    $action = New-ScheduledTaskAction `
        -Execute $PythonW `
        -Argument ("`"$Runner`" {0}" -f $t.Name) `
        -WorkingDirectory $Root

    if ($t.Kind -eq 'minutes') {
        # Task Scheduler cannot express "every N minutes forever" in one
        # trigger; a -Once trigger with a repetition interval is the idiom.
        #
        # -RepetitionDuration IS REQUIRED. Omitting it does NOT mean "forever" --
        # it defaults to one day, after which the task silently stops firing.
        # That is exactly what happened on the first install: the collectors ran
        # on cadence for ~35 minutes, then the repetition window closed and
        # nothing ran for 19 hours. Nothing errored; the tasks just sat Ready.
        # For a project whose input is unrecoverable, that is the worst possible
        # failure mode, so this is pinned to the maximum and asserted below.
        #
        # -At is (Get-Date), not (Get-Date).Date: a start boundary at midnight
        # combined with a 1-day duration can already be expired at install time.
        # NOT [TimeSpan]::MaxValue -- it serialises to P99999999DT23H59M59S,
        # which Register-ScheduledTask rejects as "out of range" (and it fails
        # at registration, not at trigger construction, so a try/catch around
        # the trigger does not save you). Ten years is forever for this project.
        $trigger = New-ScheduledTaskTrigger -Once -At (Get-Date) `
            -RepetitionInterval (New-TimeSpan -Minutes $t.Every) `
            -RepetitionDuration (New-TimeSpan -Days 3650)
    } else {
        $trigger = New-ScheduledTaskTrigger -Daily -At (Get-LocalTime $t.EtHour 0)
    }

    $settings = New-ScheduledTaskSettingsSet `
        -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries `
        -StartWhenAvailable -WakeToRun `
        -MultipleInstances IgnoreNew `
        -ExecutionTimeLimit (New-TimeSpan -Hours 2)

    try { Unregister-ScheduledTask -TaskName $name -Confirm:$false -ErrorAction Stop } catch { }

    Register-ScheduledTask -TaskName $name -Action $action -Trigger $trigger `
        -Settings $settings -Description "ECON 3895 Kalshi/sportsbook pipeline: $($t.Name)" | Out-Null

    $when = if ($t.Kind -eq 'minutes') { "every $($t.Every) min" }
            else { "daily $((Get-LocalTime $t.EtHour 0).ToString('HH:mm')) local (= $($t.EtHour):00 ET)" }
    Write-Output ("registered {0,-28} {1}" -f $name, $when)
}

# Assert the repetition really is open-ended. A silently-expiring trigger looks
# identical to a healthy one in Get-ScheduledTask, so check it explicitly rather
# than trusting that the parameter took.
Write-Output ''
Write-Output 'repetition check:'
$bad = 0
foreach ($t in $Tasks | Where-Object { $_.Kind -eq 'minutes' }) {
    $name = "$Prefix-$($t.Name)"
    $rep = (Get-ScheduledTask -TaskName $name).Triggers[0].Repetition
    $dur = if ([string]::IsNullOrEmpty($rep.Duration)) { 'Indefinitely' } else { $rep.Duration }
    $ok = ($dur -eq 'Indefinitely') -or ($dur -like 'P3650D*') -or ($dur -like 'P10Y*')
    if (-not $ok) { $bad++ }
    '{0} {1,-28} interval={2} duration={3}' -f $(if ($ok) { 'OK  ' } else { 'BAD ' }), $name, $rep.Interval, $dur
}
if ($bad) {
    Write-Warning "$bad task(s) have a bounded repetition window and WILL stop firing. Do not rely on this schedule."
    exit 1
}

Write-Output ''
Write-Output 'Verify with:   Get-ScheduledTask -TaskName "ECON3895-*" | Select TaskName,State'
Write-Output 'Last results:  Get-ScheduledTaskInfo -TaskName "ECON3895-odds_snapshot"'
Write-Output 'Live logs:     Get-Content logs\odds_snapshot.log -Tail 20 -Wait'
