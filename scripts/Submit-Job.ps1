<#
.SYNOPSIS
  Build (if needed), upload and run the demo Flink job through the Flink REST API.

.DESCRIPTION
  The cluster job reads CLI arguments only (EnvironmentHelper), so this script turns every key of
  src/job/src/main/resources/demo.properties into a "--key value" pair. The operator's level settings in
  config/level-settings.json (mode, thresholds, schedule, poll period and poll counts) come next and
  replace the control.* keys of demo.properties; the web app draws its thresholds from the same file.
  -ControlSource and -Set override all of them for a single submission (development only: the screens
  then no longer match the job). -Scenario is accepted for the callers; the water job takes no key from it.

  A running demo job is cancelled first (only one job runs on the demo cluster). The job type is
  water-network, so the job name is URD-water-network-<runId> (JobRunner), which the backpressure
  controller looks up through REST; -Set @{ 'job.type' = ... } overrides it for one submission.

.EXAMPLE
  ./scripts/Submit-Job.ps1
  ./scripts/Submit-Job.ps1 -ControlSource scheduled
  ./scripts/Submit-Job.ps1 -LevelSettings config/level-settings.json
  ./scripts/Submit-Job.ps1 -Scenario scenarios/water-incident.json -Set @{ 'control.backpressure.toNone' = '0.9' }
#>
[CmdletBinding()]
param(
    [string]$Scenario = '',
    [string]$LevelSettings = '',
    [ValidateSet('', 'backpressure', 'scheduled', 'cpu')]
    [string]$ControlSource = '',
    [hashtable]$Set = @{},
    [switch]$Build,
    [switch]$PrintKeys,
    [string]$FlinkRest = 'http://localhost:8121',
    [string]$RunId = ('demo-' + (Get-Date).ToUniversalTime().ToString('yyyyMMddTHHmmssZ'))
)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
if (-not $Scenario) { $Scenario = Join-Path $root 'scenarios/water-incident.json' }
if (-not $LevelSettings) { $LevelSettings = Join-Path $root 'config/level-settings.json' }
$jobDir = Join-Path $root 'src/job'
$jar = Join-Path $jobDir 'target/prov-aging-dataset-job-1.0.0.0.jar'
$props = Join-Path $jobDir 'src/main/resources/demo.properties'

# A jar older than any job source is stale: target/ is not in git, so a merged job change would
# otherwise never reach the cluster (2026-11-06: the readings sink kept going through Toxiproxy).
$stale = $false
if (Test-Path $jar) {
    $jarTime = (Get-Item $jar).LastWriteTimeUtc
    $newest = Get-ChildItem -Recurse -File (Join-Path $jobDir 'src/main'), (Join-Path $jobDir 'pom.xml') |
        Sort-Object LastWriteTimeUtc -Descending | Select-Object -First 1
    if ($newest -and $newest.LastWriteTimeUtc -gt $jarTime) {
        Write-Host "jar is older than $($newest.Name); rebuilding"
        $stale = $true
    }
}
# demo: -PrintKeys only lists the job keys, so it neither builds nor submits.
if (-not $PrintKeys -and ($Build -or $stale -or -not (Test-Path $jar))) {
    Push-Location $jobDir
    try {
        $prev = $ErrorActionPreference; $ErrorActionPreference = 'Continue'
        mvn -q -B package -DskipTests 2>&1 | ForEach-Object { "$_" } | Write-Host
        $code = $LASTEXITCODE; $ErrorActionPreference = $prev
        if ($code -ne 0) { throw "mvn package failed ($code)" }
    } finally { Pop-Location }
}

# demo.properties -> ordered key/value list (later keys win, as in java.util.Properties).
$values = [ordered]@{}
foreach ($line in Get-Content $props) {
    $t = $line.Trim()
    if ($t -eq '' -or $t.StartsWith('#') -or $t.StartsWith('!')) { continue }
    $i = $t.IndexOf('=')
    if ($i -lt 1) { continue }
    $values[$t.Substring(0, $i).Trim()] = $t.Substring($i + 1).Trim()
}

# The level settings file -> control.* keys (field table: LevelSettings.JobKeys in src/web/Settings).
# The web app checks the same limits; a file the job would reject stops the submission here.
$inv = [System.Globalization.CultureInfo]::InvariantCulture
function Format-Num($v) { return ([double]$v).ToString('0.0##', $inv) }
if (Test-Path $LevelSettings) {
    $ls = Get-Content $LevelSettings -Raw | ConvertFrom-Json
    if ($ls.mode) {
        if ("$($ls.mode)" -notin @('backpressure', 'cpu', 'scheduled')) { throw "level settings: unknown mode '$($ls.mode)'" }
        $values['control.source.type'] = "$($ls.mode)"
    }
    foreach ($signal in @('backpressure', 'cpu', 'heap')) {
        $pair = $ls.$signal
        if (-not $pair) { continue }
        if ($null -ne $pair.toSummary) { $values["control.$signal.toSummary"] = Format-Num $pair.toSummary }
        if ($null -ne $pair.toNone) { $values["control.$signal.toNone"] = Format-Num $pair.toNone }
        $low = [double]$values["control.$signal.toSummary"]
        $high = [double]$values["control.$signal.toNone"]
        if ($low -lt 0 -or $high -gt 1 -or $low -ge $high) { throw "level settings: $signal thresholds must satisfy 0 <= toSummary < toNone <= 1" }
    }
    if ($ls.schedule) {
        $steps = @($ls.schedule | ForEach-Object { "$([int]$_.atMin * 60)s:$("$($_.level)".ToUpperInvariant())" })
        if ($steps.Count -eq 0) { throw 'level settings: the schedule is empty' }
        $values['control.schedule'] = $steps -join ','
    }
    if ($null -ne $ls.pollSeconds) { $values['control.poll.ms'] = ([int]$ls.pollSeconds * 1000).ToString($inv) }
    if ($null -ne $ls.escalatePolls) { $values['control.escalate.polls'] = ([int]$ls.escalatePolls).ToString($inv) }
    if ($null -ne $ls.cooldownPolls) { $values['control.cooldown.polls'] = ([int]$ls.cooldownPolls).ToString($inv) }
    # The zone block: same field names as LevelSettings.JobKeys, same limits as ZoneSettings.Validate.
    $zoneFields = [ordered]@{
        maxDetailed        = @('level.zones.maxDetailed', 1, 60)
        dropPct            = @('water.rule.dropPct', 1, 100)
        flowRisePct        = @('water.rule.flowRisePct', 1, 100)
        minSensorsDropped  = @('water.rule.minSensorsDropped', 1, 10)
        sensorDeviationPct = @('water.rule.sensorDeviationPct', 1, 100)
        consecutiveWindows = @('water.rule.consecutiveWindows', 1, 10)
        cleanWindows       = @('water.rule.cleanWindows', 1, 10)
    }
    if ($ls.zones) {
        foreach ($field in $zoneFields.Keys) {
            $v = $ls.zones.$field
            if ($null -eq $v) { continue }
            $key, $min, $max = $zoneFields[$field]
            if ($v -isnot [int] -and $v -isnot [long]) { throw "level settings: zones.$field must be a whole number" }
            if ($v -lt $min -or $v -gt $max) { throw "level settings: zones.$field must be from $min to $max" }
            $values[$key] = ([int]$v).ToString($inv)
        }
    }
} else {
    Write-Host "no level settings file at $LevelSettings; demo.properties keeps the control keys"
}

if (-not (Test-Path $Scenario)) { throw "no scenario file at $Scenario" }
# demo: the water network is the default job (contract 9.1, job.type water-network); -Set below still overrides it.
$values['job.type'] = 'water-network'
if ($ControlSource) { $values['control.source.type'] = $ControlSource }
foreach ($k in $Set.Keys) { $values["$k"] = "$($Set[$k])" }
$values['run.id'] = $RunId

if ($PrintKeys) {
    foreach ($k in $values.Keys) {
        if ($k -like 'control.*' -or $k -like 'level.zones.*' -or $k -like 'water.rule.*') { "$k=$($values[$k])" }
    }
    return
}

$programArgs = New-Object System.Collections.Generic.List[string]
foreach ($k in $values.Keys) { $programArgs.Add("--$k"); $programArgs.Add("$($values[$k])") }

# Cancel any running demo job first.
$jobs = (Invoke-RestMethod "$FlinkRest/jobs/overview").jobs | Where-Object { $_.state -in @('RUNNING', 'CREATED', 'RESTARTING', 'INITIALIZING') }
foreach ($j in $jobs) {
    Write-Host "cancelling running job $($j.jid) ($($j.name))"
    Invoke-RestMethod -Method Patch "$FlinkRest/jobs/$($j.jid)?mode=cancel" | Out-Null
}
foreach ($j in $jobs) {
    for ($n = 0; $n -lt 60; $n++) {
        if ((Invoke-RestMethod "$FlinkRest/jobs/$($j.jid)").state -in @('CANCELED', 'FAILED', 'FINISHED')) { break }
        Start-Sleep -Seconds 1
    }
}

# Upload: Windows PowerShell 5.1 has no multipart -Form, so use curl.exe.
# demo: plain curl on Linux and macOS (PowerShell 7 there), where no curl.exe exists.
$curl = if ([Environment]::OSVersion.Platform -eq [PlatformID]::Unix) { 'curl' } else { 'curl.exe' }
$upload = & $curl -s -X POST -H 'Expect:' -F "jarfile=@$jar;type=application/java-archive" "$FlinkRest/jars/upload" | ConvertFrom-Json
if ($upload.status -ne 'success') { throw "jar upload failed: $($upload | ConvertTo-Json -Compress)" }
$jarId = Split-Path -Leaf $upload.filename

$body = @{ entryClass = 'org.romanmoravskyi.phd.JobRunner'; programArgsList = $programArgs.ToArray() }
# demo: DEMO_PARALLELISM (the demo on several machines, deploy/multihost) sets the job's default parallelism, so the
# demo: job's steps spread over the workers; the cluster's parallelism.default did not reach a REST submission
# demo: (cloud run 2026-12-12). Unset, the cluster decides, as on one machine.
if ($env:DEMO_PARALLELISM) { $body.parallelism = [int]$env:DEMO_PARALLELISM }
$body = $body | ConvertTo-Json -Depth 3
$run = Invoke-RestMethod -Method Post -Uri "$FlinkRest/jars/$jarId/run" -ContentType 'application/json' -Body $body
Write-Host "submitted job $($run.jobid): URD-$($values['job.type'])-$RunId, level source $($values['control.source.type'])"
Write-Host ("control keys: " + (($values.Keys | Where-Object { $_ -like 'control.*' -and $_ -notin @('control.probe.scope', 'control.probe.exclude.operators', 'control.target.operator.name', 'control.signal', 'control.rest.timeout.ms') } | ForEach-Object { "$_=$($values[$_])" }) -join ' '))

# Old uploads pile up in the JobManager; keep only this one.
foreach ($f in (Invoke-RestMethod "$FlinkRest/jars").files) {
    if ($f.id -ne $jarId) { Invoke-RestMethod -Method Delete "$FlinkRest/jars/$($f.id)" | Out-Null }
}
$run.jobid
