<#
.SYNOPSIS
  Create the Kafka topics, OpenSearch index templates and the summary write alias the demo job needs.

.DESCRIPTION
  The copied job creates neither topics nor templates. This script does it once per fresh stack and is
  idempotent (safe to re-run). Pattern: the stack initialisation script of
  the aging-study code, with demo- names and ports. It only talks to the demo- containers.

.EXAMPLE
  ./scripts/Initialize-Demo.ps1
#>
[CmdletBinding()]
param(
    [string]$KafkaContainer = 'demo-kafka',
    [string]$OpenSearchUrl = 'http://localhost:9240'
)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot

# Native tools write warnings to stderr; Windows PowerShell 5.1 would make that terminating under
# 'Stop', so run them under 'Continue' and judge them by the exit code.
function Invoke-Native([scriptblock]$Command, [string]$FailureMessage) {
    $prev = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try { & $Command 2>&1 | ForEach-Object { "$_" } | Write-Host } finally { $ErrorActionPreference = $prev }
    if ($LASTEXITCODE -ne 0) { throw "$FailureMessage (exit code $LASTEXITCODE)" }
}

# demo: the one place that defines the topics: name -> partitions and extra topic settings. Reset-Demo.ps1
# recreates the topics by running this script after "compose down -v", so it has no map of its own.
$Topics = [ordered]@{
    'input.senml-readings'         = @{ Partitions = 8; Config = @() }
    'input.device-registry'        = @{ Partitions = 8; Config = @('retention.ms=-1') }
    'control.zone-watch'           = @{ Partitions = 1; Config = @() }
    'output.zone-level'            = @{ Partitions = 1; Config = @() }
    'output.zone-alert'            = @{ Partitions = 1; Config = @() }
    'control.scenario'             = @{ Partitions = 1; Config = @() }
    'output.scenario-state'        = @{ Partitions = 1; Config = @() }
}
foreach ($t in $Topics.GetEnumerator()) {
    $topic = $t.Key
    $partitions = $t.Value.Partitions
    $configArgs = @($t.Value.Config | ForEach-Object { '--config'; $_ })
    Invoke-Native -FailureMessage "Kafka topic '$topic' was not created" -Command {
        docker exec $KafkaContainer kafka-topics --bootstrap-server demo-kafka:29092 --create --if-not-exists `
            --topic $topic --partitions $partitions --replication-factor 1 @configArgs
    }
}

$templates = [ordered]@{
    # demo: the log the episode sealer writes (diagnostics); Reset-Demo.ps1 creates it empty.
    'episode-seal-log'           = 'deploy/opensearch/episodes/index-template.episode-seal-log.json'
    # demo: the index templates of the water network job.
    'provenance-summary-water'   = 'deploy/opensearch/water/index-template.provenance-summary-water.json'
    'zone-windows'               = 'deploy/opensearch/water/index-template.zone-windows.json'
    'device-registry'            = 'deploy/opensearch/water/index-template.device-registry.json'
    'readings-archive'           = 'deploy/opensearch/water/index-template.readings-archive.json'
    'provenance-detailed-ep'     = 'deploy/opensearch/water/index-template.provenance-detailed-ep.json'
}
foreach ($t in $templates.GetEnumerator()) {
    $body = Get-Content (Join-Path $root $t.Value) -Raw
    $r = Invoke-RestMethod -Method Put -Uri "$OpenSearchUrl/_index_template/$($t.Key)" -ContentType 'application/json' -Body $body
    if (-not $r.acknowledged) { throw "OpenSearch did not acknowledge template '$($t.Key)'" }
    Write-Host "template $($t.Key): ok"
}

# demo: the first summary generation carries the write alias the summary sink writes to. The detailed episodes
# demo: are written by index name (provenance-detailed-ep-*) and need no alias.
$bootstrap = [ordered]@{
    'provenance-summary-000001'   = 'provenance-summary-write'
}
foreach ($b in $bootstrap.GetEnumerator()) {
    $exists = $true
    try { Invoke-RestMethod -Method Head -Uri "$OpenSearchUrl/$($b.Key)" | Out-Null }
    catch {
        if ($_.Exception.Response.StatusCode.value__ -ne 404) { throw }
        $exists = $false
    }
    $aliasTaken = $true
    try { Invoke-RestMethod -Method Get -Uri "$OpenSearchUrl/_alias/$($b.Value)" | Out-Null }
    catch {
        if ($_.Exception.Response.StatusCode.value__ -ne 404) { throw }
        $aliasTaken = $false
    }
    if ($exists -or $aliasTaken) { Write-Host "index $($b.Key) / alias $($b.Value): already present"; continue }
    $body = @{ aliases = @{ $b.Value = @{ is_write_index = $true } } } | ConvertTo-Json -Depth 4
    $r = Invoke-RestMethod -Method Put -Uri "$OpenSearchUrl/$($b.Key)" -ContentType 'application/json' -Body $body
    if (-not $r.acknowledged) { throw "OpenSearch did not acknowledge index '$($b.Key)'" }
    Write-Host "index $($b.Key) with write alias $($b.Value): created"
}

Write-Host 'demo topics, templates and write alias ready'
