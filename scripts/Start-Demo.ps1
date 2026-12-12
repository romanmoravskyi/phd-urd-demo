<#
.SYNOPSIS
  Bring up the demo stack and wait until every container is healthy.

.DESCRIPTION
  Runs docker compose with deploy/docker-compose.yml (project "demo"), then polls the health of each
  demo- container. It does not submit the Flink job and does not start the generator (profile
  "generator"); both come in later stages. It never touches another stack.

.EXAMPLE
  ./scripts/Start-Demo.ps1
  ./scripts/Start-Demo.ps1 -TimeoutSeconds 300
#>
[CmdletBinding()]
param(
    [int]$TimeoutSeconds = 240
)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
# demo: DEMO_COMPOSE_FILE names another compose file, the rendered one of the demo on several machines
# demo: (deploy/multihost/Deploy-Demo.ps1); a relative path is taken from the repository root.
$compose = if ($env:DEMO_COMPOSE_FILE) { [System.IO.Path]::Combine($root, $env:DEMO_COMPOSE_FILE) } else { Join-Path $root 'deploy/docker-compose.yml' }

# docker compose reports progress on stderr; Windows PowerShell 5.1 would turn that into a terminating
# error under 'Stop', so run it under 'Continue' and judge it by its exit code.
$ErrorActionPreference = 'Continue'
docker compose -f $compose up -d 2>&1 | ForEach-Object { "$_" } | Write-Host
$code = $LASTEXITCODE
$ErrorActionPreference = 'Stop'
if ($code -ne 0) { throw "docker compose up failed ($code)" }

$names = docker compose -f $compose ps --format '{{.Name}}'
$deadline = (Get-Date).AddSeconds($TimeoutSeconds)
while ($true) {
    $states = foreach ($n in $names) {
        $h = docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' $n
        [pscustomobject]@{ Name = $n; Health = $h }
    }
    $waiting = @($states | Where-Object { $_.Health -ne 'healthy' })
    if ($waiting.Count -eq 0) { break }
    if ((Get-Date) -gt $deadline) {
        $states | Format-Table -AutoSize | Out-String | Write-Host
        throw "not healthy after $TimeoutSeconds s: $($waiting.Name -join ', ')"
    }
    Start-Sleep -Seconds 5
}
$states | Format-Table -AutoSize | Out-String | Write-Host
Write-Host 'demo stack healthy: Kafka localhost:9132, Flink http://localhost:8121, OpenSearch http://localhost:9240, Prometheus http://localhost:9140, Toxiproxy API http://localhost:8494'
