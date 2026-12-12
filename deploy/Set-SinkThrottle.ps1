<#
.SYNOPSIS
  Control the Toxiproxy network shim that throttles the Flink -> OpenSearch sink path (backpressure controller experiments).

.DESCRIPTION
  Thin wrapper over the Toxiproxy control API (http://localhost:8474). The proxy listens on
  toxiproxy:9201 inside the compose network and forwards to opensearch-node:9200, so a job reaches the
  throttled sink purely through existing CLI args:

      --sink.opensearch.hostname toxiproxy  --sink.opensearch.port 9201

  No Java change, and every job type - including the CPU-driven adaptive job - is throttled identically.

  demo: in the demo job only the provenance sink takes this path. The readings (aggregated-results) sink
  has its own host keys, sink.opensearch.aggregated-readings.hostname/.port = demo-opensearch:9200
  (src/job/src/main/resources/demo.properties:33-34), so it writes to OpenSearch directly and a toxic
  here never delays it. Readings can still lag while the shared task thread waits on provenance writes.

  The toxic is a `latency` toxic on the `upstream` stream (Flink -> OpenSearch): it delays each write in
  the NETWORK, not in the Flink process, which is the whole point. The stall must be visible to Flink's
  backpressure signal while leaving process CPU flat (that divergence IS claim C2). `bandwidth` is the
  fallback if latency alone does not stall hard enough. Never use `timeout`/`reset_peer`: those produce
  ERRORS, and a failing sink is a different phenomenon from a slow one.

.PARAMETER Register
  Create (or repair) the proxy. Idempotent - safe to re-run.

.PARAMETER On
  Add or update the upstream latency toxic. Use with -LatencyMs (and optionally -JitterMs).

.PARAMETER Off
  Remove the toxic. The proxy stays registered, so traffic keeps flowing unthrottled.

.PARAMETER Status
  Print the proxy and its current toxics (so a run log records exactly what was applied).

.EXAMPLE
  ./deploy/Set-SinkThrottle.ps1 -Register
  ./deploy/Set-SinkThrottle.ps1 -On -LatencyMs 300 -JitterMs 50
  ./deploy/Set-SinkThrottle.ps1 -Status
  ./deploy/Set-SinkThrottle.ps1 -Off
#>
[CmdletBinding(DefaultParameterSetName = 'Status')]
param(
    [Parameter(ParameterSetName = 'Register')] [switch]$Register,
    [Parameter(ParameterSetName = 'On')]       [switch]$On,
    [Parameter(ParameterSetName = 'Off')]      [switch]$Off,
    [Parameter(ParameterSetName = 'Status')]   [switch]$Status,

    [Parameter(ParameterSetName = 'On')] [int]$LatencyMs = 300,
    [Parameter(ParameterSetName = 'On')] [int]$JitterMs = 0,
    # Fraction of connections the toxic applies to (1.0 = all). Kept for the calibration sweep.
    [Parameter(ParameterSetName = 'On')] [double]$Toxicity = 1.0,

    # demo: the demo stack publishes the Toxiproxy API on localhost:8494 and proxies to demo-opensearch;
    # demo: the proxy already exists at start (deploy/toxiproxy.json), so -Register only repairs it.
    [string]$ControlApi = 'http://localhost:8494',
    [string]$ProxyName = 'opensearch',
    [string]$Listen = '0.0.0.0:9201',
    [string]$Upstream = 'demo-opensearch:9200'
)

$ErrorActionPreference = 'Stop'
$ToxicName = 'sink_latency'

# Toxiproxy >=2.6 refuses any request whose User-Agent looks like a browser (its anti-CSRF guard), and
# PowerShell's default UA starts with "Mozilla/5.0" -> "User agent not allowed". Send a plain one.
$UserAgent = 'Set-SinkThrottle'

function Invoke-Toxi([string]$method, [string]$path, $body = $null) {
    $uri = "$ControlApi$path"
    if ($null -ne $body) {
        $json = $body | ConvertTo-Json -Depth 5 -Compress
        return Invoke-RestMethod -Method $method -Uri $uri -UserAgent $UserAgent -ContentType 'application/json' -Body $json
    }
    return Invoke-RestMethod -Method $method -Uri $uri -UserAgent $UserAgent
}

function Get-Proxy {
    try { return Invoke-Toxi GET "/proxies/$ProxyName" }
    catch { return $null }   # 404 -> not registered yet
}

function Assert-Registered {
    if (-not (Get-Proxy)) {
        throw "proxy '$ProxyName' is not registered. Run: ./deploy/Set-SinkThrottle.ps1 -Register"
    }
}

function Show-Status {
    $p = Get-Proxy
    if (-not $p) { Write-Host "proxy '$ProxyName': NOT REGISTERED"; return }
    Write-Host "proxy '$ProxyName': listen=$($p.listen) upstream=$($p.upstream) enabled=$($p.enabled)"
    $toxics = Invoke-Toxi GET "/proxies/$ProxyName/toxics"
    if (-not $toxics -or $toxics.Count -eq 0) {
        Write-Host "  toxics: (none) - sink is UNTHROTTLED"
        return
    }
    foreach ($t in $toxics) {
        $attrs = ($t.attributes.PSObject.Properties | ForEach-Object { "$($_.Name)=$($_.Value)" }) -join ' '
        Write-Host "  toxic: name=$($t.name) type=$($t.type) stream=$($t.stream) toxicity=$($t.toxicity) [$attrs]"
    }
}

switch ($PSCmdlet.ParameterSetName) {

    'Register' {
        $existing = Get-Proxy
        if ($existing) {
            # Toxiproxy normalises the bind address (0.0.0.0:9201 comes back as [::]:9201), so compare the
            # PORT, not the literal string, or every run would needlessly recreate the proxy.
            $wantPort = $Listen.Split(':')[-1]
            $havePort = "$($existing.listen)".Split(':')[-1]
            if ($existing.upstream -ne $Upstream -or $havePort -ne $wantPort) {
                # a stale proxy pointing somewhere else would silently invalidate the run - replace it
                Write-Host "proxy '$ProxyName' exists with a different route; recreating"
                Invoke-Toxi DELETE "/proxies/$ProxyName" | Out-Null
            } else {
                Write-Host "proxy '$ProxyName' already registered ($Listen -> $Upstream)"
                Show-Status
                return
            }
        }
        Invoke-Toxi POST '/proxies' @{ name = $ProxyName; listen = $Listen; upstream = $Upstream; enabled = $true } | Out-Null
        Write-Host "registered proxy '$ProxyName': $Listen -> $Upstream"
        Show-Status
    }

    'On' {
        Assert-Registered
        $attributes = @{ latency = $LatencyMs; jitter = $JitterMs }
        $existing = Invoke-Toxi GET "/proxies/$ProxyName/toxics" | Where-Object { $_.name -eq $ToxicName }
        if ($existing) {
            Invoke-Toxi POST "/proxies/$ProxyName/toxics/$ToxicName" @{ attributes = $attributes; toxicity = $Toxicity } | Out-Null
            Write-Host "updated toxic '$ToxicName': latency=${LatencyMs}ms jitter=${JitterMs}ms toxicity=$Toxicity"
        } else {
            Invoke-Toxi POST "/proxies/$ProxyName/toxics" @{
                name = $ToxicName; type = 'latency'; stream = 'upstream'
                toxicity = $Toxicity; attributes = $attributes
            } | Out-Null
            Write-Host "added toxic '$ToxicName' (latency/upstream): latency=${LatencyMs}ms jitter=${JitterMs}ms toxicity=$Toxicity"
        }
    }

    'Off' {
        Assert-Registered
        $existing = Invoke-Toxi GET "/proxies/$ProxyName/toxics" | Where-Object { $_.name -eq $ToxicName }
        if (-not $existing) { Write-Host "toxic '$ToxicName' not present - already unthrottled"; return }
        Invoke-Toxi DELETE "/proxies/$ProxyName/toxics/$ToxicName" | Out-Null
        Write-Host "removed toxic '$ToxicName' - sink is unthrottled"
    }

    'Status' { Show-Status }
}
