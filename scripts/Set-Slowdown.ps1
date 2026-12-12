<#
.SYNOPSIS
  Apply a named sink slowdown from the scenario file: normal, severe or off.

.DESCRIPTION
  Reads the delay of the named step from the "slowdown" block of the scenario file and calls
  deploy/Set-SinkThrottle.ps1 (Toxiproxy latency on the path of the provenance sink only; alerts to Kafka,
  the aggregated-results (readings) sink and the lifecycle coordinator do not go through it). The delays are operator settings tuned so the
  backpressure controller shows SUMMARY under "normal" and NONE under "severe"; they are not
  measurements.

.EXAMPLE
  ./scripts/Set-Slowdown.ps1 normal
  ./scripts/Set-Slowdown.ps1 severe
  ./scripts/Set-Slowdown.ps1 off
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory, Position = 0)]
    [ValidateSet('normal', 'severe', 'off')]
    [string]$Step,
    [string]$Scenario = ''
)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
if (-not $Scenario) { $Scenario = Join-Path $root 'scenarios/water-incident.json' }
$throttle = Join-Path $root 'deploy/Set-SinkThrottle.ps1'

if ($Step -eq 'off') { & $throttle -Off; return }
$s = (Get-Content $Scenario -Raw | ConvertFrom-Json).slowdown.$Step
if (-not $s) { throw "scenario has no slowdown.$Step" }
& $throttle -On -LatencyMs ([int]$s.latencyMs) -JitterMs ([int]$s.jitterMs)
