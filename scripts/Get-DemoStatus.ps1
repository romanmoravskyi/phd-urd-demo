<#
.SYNOPSIS
  One line of demo status: job ID and state, provenance level, backpressure, sink delay.

.DESCRIPTION
  Reads the running job from Flink REST, the level gauge provenanceLevelScore (DETAILED=2, SUMMARY=1,
  NONE=0) of the control source vertex, the highest backpressure ratio over the job's vertices, and the
  Toxiproxy toxic on the sink path. For operators and tuning; nothing here is a measurement.
  -Watch repeats every -IntervalSeconds until Ctrl+C.

.EXAMPLE
  ./scripts/Get-DemoStatus.ps1
  ./scripts/Get-DemoStatus.ps1 -Watch -IntervalSeconds 10
#>
[CmdletBinding()]
param(
    [switch]$Watch,
    [int]$IntervalSeconds = 10,
    [string]$FlinkRest = 'http://localhost:8121',
    [string]$ToxiproxyApi = 'http://localhost:8494'
)

$ErrorActionPreference = 'Stop'
$levels = @{ '2' = 'DETAILED'; '1' = 'SUMMARY'; '0' = 'NONE' }

function Get-Status {
    $job = (Invoke-RestMethod "$FlinkRest/jobs/overview").jobs | Where-Object { $_.state -eq 'RUNNING' } | Select-Object -First 1
    if (-not $job) { return "$(Get-Date -Format HH:mm:ss) no running job" }
    $detail = Invoke-RestMethod "$FlinkRest/jobs/$($job.jid)"
    $level = '?'
    $bp = 0.0
    foreach ($v in $detail.vertices) {
        if ($v.name -like '*provenance-control-source*') {
            $names = (Invoke-RestMethod "$FlinkRest/jobs/$($job.jid)/vertices/$($v.id)/metrics") | Where-Object { $_.id -like '*provenanceLevelScore' }
            if ($names) {
                $m = Invoke-RestMethod "$FlinkRest/jobs/$($job.jid)/vertices/$($v.id)/metrics?get=$($names[0].id)"
                if ($m) { $level = $levels["$([int][double]$m[0].value)"] }
            }
        }
        try {
            $b = Invoke-RestMethod "$FlinkRest/jobs/$($job.jid)/vertices/$($v.id)/backpressure"
            foreach ($s in $b.subtasks) { if ($s.ratio -gt $bp) { $bp = [double]$s.ratio } }
        } catch { }
    }
    $delay = 'none'
    try {
        $tox = Invoke-RestMethod -UserAgent 'Get-DemoStatus' "$ToxiproxyApi/proxies/opensearch/toxics"
        if ($tox) { $delay = (@($tox) | ForEach-Object { "$($_.attributes.latency)ms" }) -join ',' }
    } catch { $delay = 'unknown' }
    '{0} job {1} {2} level {3} backpressure {4:N2} sink delay {5}' -f (Get-Date -Format HH:mm:ss), $job.jid, $job.state, $level, $bp, $delay
}

do {
    Get-Status
    if ($Watch) { Start-Sleep -Seconds $IntervalSeconds }
} while ($Watch)
