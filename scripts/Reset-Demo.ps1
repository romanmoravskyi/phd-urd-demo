<#
.SYNOPSIS
  Return the demo stack to step 0 of the show: fresh stack, empty storage, job running
  Target: at most 3 minutes.

.DESCRIPTION
  It WIPES the demo stack and only the demo stack: every docker call names deploy/docker-compose.yml
  (project "demo", volumes demo-opensearch-data and demo-flink-checkpoints). It never touches
  other stacks on the same host, and it does not start the generator. Steps:

    0. checks, before anything is wiped: the compose project is "demo" and its volumes carry the demo-
       prefix;
    1. cancels every running demo job through the Flink REST API (skipped when Flink is down);
    2. removes the generator container (a one-off "compose run" container that down leaves running),
       then docker compose down -v with the generator profile;
    3. Start-Demo.ps1 (stack up, waits for health);
    4. Initialize-Demo.ps1 (topics, templates, the summary write alias on provenance-summary-000001), then the empty
       seal log episode-seal-log (the job's episode sealer writes into it) and the empty deletion-record
       index provenance-tombstones (the aging step of the web app writes into it);
    5. checks: no provenance-aged-* index and no index of an old restored history (-h), the write
       alias provenance-summary-write sits on provenance-summary-000001;
    6. Submit-Job.ps1 (the scenario's level source) and waits until the job is RUNNING under the name
       URD-water-network-<runId>.

  The device registry needs no import: the generator writes it to input.device-registry when it starts.

  There is no prepared history: episodes are made on the stand in a few minutes (slow the storage, then
  remove the slowdown) and aged with the next-stage button of Settings, Aging.

  Every wait and every external process has a timeout. Each step prints its duration, the end prints a
  table of all steps. The durations are an operational check of the 3-minute target, not a result.

.PARAMETER Direct
  Run the reset here even when the web app answers. Without it, a running web app (-WebUrl) gets the reset
  instead (POST /api/scenario/reset): it closes its Kafka consumers, runs this script with -Direct, then
  clears what it holds in memory. librdkafka crashed the web app (exit code 139) when the broker was
  recreated under its live clients, which is what this script does when it runs on its own.

.PARAMETER WebUrl
  The web app's loopback address. Checked once with a 3 s timeout.

.PARAMETER DryRun
  Print the plan of calls (scripts, docker, HTTP method and path) without touching anything. -WhatIf
  does the same.

.EXAMPLE
  ./scripts/Reset-Demo.ps1 -DryRun
  ./scripts/Reset-Demo.ps1
#>
[CmdletBinding(SupportsShouldProcess)]
param(
    [string]$Scenario = '',
    [string]$OpenSearchUrl = 'http://localhost:9240',
    [string]$FlinkRest = 'http://localhost:8121',
    [ValidateRange(30, 900)][int]$StackTimeoutSeconds = 300,
    [ValidateRange(10, 600)][int]$StepTimeoutSeconds = 120,
    [ValidateRange(60, 1800)][int]$TargetSeconds = 180,
    [string]$WebUrl = 'http://127.0.0.1:8090',
    [switch]$Direct,
    [switch]$DryRun
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
if ($WhatIfPreference) { $DryRun = $true; $WhatIfPreference = $false }

$root = Split-Path -Parent $PSScriptRoot
if (-not $Scenario) { $Scenario = Join-Path $root 'scenarios/water-incident.json' }
# demo: DEMO_COMPOSE_FILE names another compose file, the rendered one of the demo on several machines
# demo: (deploy/multihost/Deploy-Demo.ps1); a relative path is taken from the repository root.
$compose = if ($env:DEMO_COMPOSE_FILE) { [System.IO.Path]::Combine($root, $env:DEMO_COMPOSE_FILE) } else { Join-Path $root 'deploy/docker-compose.yml' }
$shell = (Get-Process -Id $PID).Path
$started = Get-Date
$timings = New-Object System.Collections.Generic.List[object]
$currentStep = ''
# demo: the deletion-record mapping of the aging operators (deploy/opensearch/aging, see NOTICE).
$tombstoneBody = Join-Path $root 'deploy/opensearch/aging/index.provenance-tombstones.json'
# demo: the incident documents of the water build (contract 7.7).
$incidentsBody = Join-Path $root 'deploy/opensearch/water/index.water-incidents.json'

function Write-Step([string]$Msg) { Write-Host ("[{0}] {1}" -f (Get-Date -Format 'HH:mm:ss'), $Msg) }
function Write-Plan([string]$Msg) { Write-Host "PLAN  $Msg" }

function Get-Prop($Object, [string]$Name) {
    if ($null -eq $Object) { return $null }
    $p = $Object.PSObject.Properties[$Name]
    if ($null -eq $p) { return $null }
    return $p.Value
}

# One HTTP wrapper with a timeout. Returns the parsed body, or $null on 404 with -AllowNotFound.
function Invoke-Os {
    param(
        [ValidateSet('GET', 'PUT', 'POST', 'PATCH', 'DELETE')][string]$Method = 'GET',
        [Parameter(Mandatory)][string]$Path,
        [string]$Body,
        [string]$BaseUrl = $OpenSearchUrl,
        [int]$TimeoutSec = 60,
        [switch]$AllowNotFound
    )
    if ($DryRun) {
        $note = if ($Body) { "  $Body" } else { '' }
        Write-Plan "$Method $BaseUrl$Path$note"
        return $null
    }
    $params = @{ Method = $Method; Uri = "$BaseUrl$Path"; UseBasicParsing = $true; TimeoutSec = $TimeoutSec }
    if ($Body) { $params.Body = [System.Text.Encoding]::UTF8.GetBytes($Body); $params.ContentType = 'application/json' }
    try { $resp = Invoke-WebRequest @params }
    catch {
        $status = $null
        try { $status = $_.Exception.Response.StatusCode.value__ } catch { }
        if ($AllowNotFound -and $status -eq 404) { return $null }
        $detail = ''
        try { $detail = $_.ErrorDetails.Message } catch { }
        throw "request failed: $Method $BaseUrl$Path -> HTTP $status : $($_.Exception.Message) $detail"
    }
    if (-not $resp.Content) { return $null }
    return $resp.Content | ConvertFrom-Json
}

function Format-Arg([string]$A) {
    if ($A -eq '' -or $A -match '[\s"]') { return '"' + $A.Replace('"', '\"') + '"' }
    return $A
}

# An external process (docker, a child script) with a hard timeout; the process tree is killed on
# timeout. Echoes stdout and stderr (-Quiet only on failure), returns the stdout lines; throws on a non-zero exit
# code. Dry run prints the call.
function Invoke-Process([string]$Label, [string]$File, [string[]]$Arguments, [int]$TimeoutSeconds, [switch]$Quiet) {
    if ($DryRun) { Write-Plan "$Label  (at most $TimeoutSeconds s)"; return @() }
    $psi = New-Object System.Diagnostics.ProcessStartInfo
    $psi.FileName = $File
    $psi.Arguments = (@($Arguments) | ForEach-Object { Format-Arg $_ }) -join ' '
    $psi.WorkingDirectory = $root
    $psi.UseShellExecute = $false
    $psi.RedirectStandardOutput = $true
    $psi.RedirectStandardError = $true
    $psi.CreateNoWindow = $true
    $p = [System.Diagnostics.Process]::Start($psi)
    $outTask = $p.StandardOutput.ReadToEndAsync()
    $errTask = $p.StandardError.ReadToEndAsync()
    if (-not $p.WaitForExit($TimeoutSeconds * 1000)) {
        # demo: taskkill exists on Windows only; PowerShell 7 elsewhere kills the tree through .NET.
        if ([Environment]::OSVersion.Platform -eq [PlatformID]::Unix) { $p.Kill($true) } else { & taskkill.exe /T /F /PID $p.Id 2>&1 | Out-Null }
        throw "timeout after $TimeoutSeconds s: $Label"
    }
    $p.WaitForExit()
    $lines = @($outTask.Result -split "`r?`n" | Where-Object { $_ -ne '' })
    $errLines = @($errTask.Result -split "`r?`n" | Where-Object { $_ -ne '' })
    if (-not $Quiet -or $p.ExitCode -ne 0) { $lines + $errLines | ForEach-Object { Write-Host "    $_" } }
    if ($p.ExitCode -ne 0) { throw "$Label failed (exit code $($p.ExitCode))" }
    return $lines
}

function Invoke-Script([string]$Name, [string[]]$Arguments, [int]$TimeoutSeconds) {
    $all = @('-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', (Join-Path $PSScriptRoot $Name)) + @($Arguments)
    return Invoke-Process ("$Name $($Arguments -join ' ')".Trim()) $shell $all $TimeoutSeconds
}

function Wait-Until([string]$Label, [int]$TimeoutSeconds, [int]$PollSeconds, [scriptblock]$Condition) {
    if ($DryRun) { Write-Plan "wait until $Label (at most $TimeoutSeconds s)"; return }
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while (-not (& $Condition)) {
        if ((Get-Date) -gt $deadline) { throw "timeout after $TimeoutSeconds s: $Label" }
        Start-Sleep -Seconds $PollSeconds
    }
}

function Invoke-Step([string]$Name, [scriptblock]$Body) {
    $script:currentStep = $Name
    $n = $timings.Count
    Write-Step "step ${n}: $Name"
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    & $Body
    $sw.Stop()
    $timings.Add([pscustomobject]@{ Step = $n; Name = $Name; Seconds = [Math]::Round($sw.Elapsed.TotalSeconds, 1) })
    Write-Step ("step ${n} done in {0:N1} s" -f $sw.Elapsed.TotalSeconds)
}

# A running web app holds Kafka clients that must be closed before the broker is recreated: hand the reset to it.
if (-not $Direct) {
    $webUp = $false
    try { Invoke-RestMethod -Uri "$WebUrl/api/system/status" -TimeoutSec 3 | Out-Null; $webUp = $true } catch { }
    if ($webUp) {
        if ($DryRun) {
            Write-Plan "POST $WebUrl/api/scenario/reset (the web app closes its Kafka consumers and runs this script with -Direct)"
            exit 0
        }
        Write-Step "the web app answers at ${WebUrl}: it runs the reset (POST /api/scenario/reset)"
        try {
            $r = Invoke-RestMethod -Method Post -Uri "$WebUrl/api/scenario/reset" -TimeoutSec 900
        }
        catch {
            Write-Host "RESET FAILED in the web app: $($_.Exception.Message)"
            if ($_.ErrorDetails -and $_.ErrorDetails.Message) { Write-Host "    $($_.ErrorDetails.Message)" }
            exit 1
        }
        Write-Step ("reset by the web app finished in {0:N0} s: state {1}{2}; generator not started" -f ((Get-Date) - $started).TotalSeconds, $r.state, $(if ($r.code) { ", code $($r.code)" } else { '' }))
        if ($r.state -ne 'done') { exit 1 }
        exit 0
    }
}

try {
    if ($DryRun) { Write-Step 'DRY RUN: nothing below is executed' }

    Invoke-Step 'checks before the wipe' {
        if (-not (Test-Path $compose)) { throw "compose file $compose not found" }
        $cfgText = (Invoke-Process 'docker compose config (project and volume names)' 'docker' @('compose', '-f', $compose, '--profile', 'generator', 'config', '--format', 'json') 60 -Quiet) -join "`n"
        if (-not $DryRun) {
            $cfg = $cfgText | ConvertFrom-Json
            if ((Get-Prop $cfg 'name') -ne 'demo') { throw "compose project is '$(Get-Prop $cfg 'name')', not 'demo'; refusing to wipe" }
            $vols = Get-Prop $cfg 'volumes'
            if ($vols) {
                foreach ($v in $vols.PSObject.Properties) {
                    $vn = Get-Prop $v.Value 'name'
                    if (-not $vn) { $vn = $v.Name }
                    if (-not "$vn".StartsWith('demo-')) { throw "compose volume '$vn' lacks the demo- prefix; refusing to wipe" }
                }
            }
            Write-Host '    compose project demo, volumes demo-* only'
        }
        if (-not (Test-Path $tombstoneBody)) { throw "deletion-record mapping $tombstoneBody not found" }
    }

    Invoke-Step 'cancel the running job' {
        if ($DryRun) { Invoke-Os -Path '/jobs/overview' -BaseUrl $FlinkRest | Out-Null; Write-Plan "PATCH $FlinkRest/jobs/<id>?mode=cancel for each running job, wait until CANCELED (at most 60 s)"; return }
        $overview = $null
        try { $overview = Invoke-Os -Path '/jobs/overview' -BaseUrl $FlinkRest -TimeoutSec 5 }
        catch { Write-Host '    Flink not reachable; nothing to cancel'; return }
        $running = @(@(Get-Prop $overview 'jobs') | Where-Object { $_ -and $_.state -in @('RUNNING', 'CREATED', 'RESTARTING', 'INITIALIZING') })
        foreach ($j in $running) {
            Write-Host "    cancelling $($j.jid) ($($j.name))"
            Invoke-Os -Method PATCH -Path "/jobs/$($j.jid)?mode=cancel" -BaseUrl $FlinkRest | Out-Null
        }
        foreach ($j in $running) {
            $id = $j.jid
            Wait-Until "job $id cancelled" 60 2 { (Invoke-Os -Path "/jobs/$id" -BaseUrl $FlinkRest -TimeoutSec 5).state -in @('CANCELED', 'FAILED', 'FINISHED') }
        }
        if ($running.Count -eq 0) { Write-Host '    no running job' }
    }

    Invoke-Step 'docker compose down -v (demo project only)' {
        # Start-Generator.ps1 starts the generator with "docker compose run", and compose down leaves
        # such one-off containers running; it then feeds the fresh stack and the build is not at step 0.
        $gen = Invoke-Process 'docker ps (generator container)' 'docker' @('ps', '-aq', '--filter', 'name=^demo-generator$') 30 -Quiet
        if ($DryRun -or $gen) {
            Invoke-Process 'docker rm -f demo-generator' 'docker' @('rm', '-f', 'demo-generator') 60 -Quiet | Out-Null
        }
        Invoke-Process "docker compose -f $compose --profile generator down -v" 'docker' @('compose', '-f', $compose, '--profile', 'generator', 'down', '-v') $StepTimeoutSeconds | Out-Null
    }

    Invoke-Step 'Start-Demo.ps1' {
        Invoke-Script 'Start-Demo.ps1' @('-TimeoutSeconds', "$StackTimeoutSeconds") ($StackTimeoutSeconds + 120) | Out-Null
    }

    Invoke-Step 'Initialize-Demo.ps1' {
        Invoke-Script 'Initialize-Demo.ps1' @() $StepTimeoutSeconds | Out-Null
        # demo: an empty seal log, so the first job finds it with the template's mapping.
        Invoke-Os -Method DELETE -Path '/episode-seal-log' -AllowNotFound | Out-Null
        Invoke-Os -Method PUT -Path '/episode-seal-log' -Body '{}' | Out-Null
        if (-not $DryRun) { Write-Host '    seal log episode-seal-log created empty' }
        # demo: the deletion records of the aging step start empty too (no prepared history any more).
        Invoke-Os -Method DELETE -Path '/provenance-tombstones' -AllowNotFound | Out-Null
        Invoke-Os -Method PUT -Path '/provenance-tombstones' -Body ([System.IO.File]::ReadAllText($tombstoneBody)) | Out-Null
        if (-not $DryRun) { Write-Host '    deletion records provenance-tombstones created empty' }
        # demo: the incident documents start empty.
        Invoke-Os -Method DELETE -Path '/water-incidents' -AllowNotFound | Out-Null
        Invoke-Os -Method PUT -Path '/water-incidents' -Body ([System.IO.File]::ReadAllText($incidentsBody)) | Out-Null
        if (-not $DryRun) { Write-Host '    incident documents water-incidents created empty' }
    }

    Invoke-Step 'check: empty storage, summary write alias on -000001' {
        $left = Invoke-Os -Path '/_cat/indices/provenance-aged-*,*-h,*-h0*?format=json&h=index'
        if (-not $DryRun -and @($left).Count -gt 0) { throw "indices left from before the reset: $(@($left | ForEach-Object { $_.index }) -join ', ')" }
        # demo: the water job writes only the summary family through a write alias; the detailed episodes are
        # demo: written by index name (provenance-detailed-ep-*), so the old detailed and subgraphs aliases are gone.
        $alias = 'provenance-summary-write'
        $aliases = Invoke-Os -Path "/_alias/$alias"
        if (-not $DryRun) {
            $owners = @($aliases.PSObject.Properties | Where-Object { Get-Prop $_.Value.aliases $alias })
            $writers = @($owners | Where-Object { Get-Prop (Get-Prop $_.Value.aliases $alias) 'is_write_index' })
            if ($owners.Count -ne 1 -or $writers.Count -ne 1 -or $owners[0].Name -ne 'provenance-summary-000001') {
                throw "alias $alias is on $(@($owners | ForEach-Object { $_.Name }) -join ', '); expected only provenance-summary-000001 as write index"
            }
            Write-Host "    no aged or restored index; write alias $alias on provenance-summary-000001"
        }
    }

    Invoke-Step 'Submit-Job.ps1 and wait for RUNNING' {
        $out = Invoke-Script 'Submit-Job.ps1' @('-Scenario', $Scenario) ($StepTimeoutSeconds + 180)
        if ($DryRun) { Wait-Until 'job RUNNING as URD-water-network-<runId>' 120 2 { $true }; return }
        $jobId = [string](@($out) | Where-Object { $_ -match '^[0-9a-f]{32}$' } | Select-Object -Last 1)
        if (-not $jobId) { throw 'Submit-Job.ps1 printed no job id' }
        Wait-Until "job $jobId RUNNING" 120 2 { (Invoke-Os -Path "/jobs/$jobId" -BaseUrl $FlinkRest -TimeoutSec 5).state -eq 'RUNNING' }
        $name = (Invoke-Os -Path "/jobs/$jobId" -BaseUrl $FlinkRest -TimeoutSec 5).name
        # demo: the water network job (job.type water-network); the controller finds the job by that name.
        if ($name -notlike 'URD-water-network-*') { throw "job $jobId runs as '$name', not URD-water-network-<runId>; the controller would not find it" }
        Write-Host "    job $jobId RUNNING as $name"
    }
}
catch {
    Write-Host ''
    Write-Host "RESET FAILED at '$currentStep': $($_.Exception.Message)"
    $timings | Format-Table -AutoSize | Out-String | Write-Host
    exit 1
}

$total = ((Get-Date) - $started).TotalSeconds
$timings | Format-Table -AutoSize | Out-String | Write-Host
if ($DryRun) { Write-Step 'dry run complete'; exit 0 }
Write-Step ("reset finished in {0:N0} s (target {1} s); generator not started" -f $total, $TargetSeconds)
if ($total -gt $TargetSeconds) { Write-Warning ("reset took {0:N0} s, over the {1} s target" -f $total, $TargetSeconds) }
exit 0
