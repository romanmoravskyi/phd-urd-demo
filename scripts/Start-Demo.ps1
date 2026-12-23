<#
.SYNOPSIS
  Bring up the demo stack and wait until every container is healthy.

.DESCRIPTION
  Runs docker compose with deploy/docker-compose.yml (project "demo"), then polls the health of every
  service that this compose file starts without a profile. A service that has exited is started again,
  at most three times; if it still does not run, its last log lines are shown and the script fails. It
  does not submit the Flink job and does not start the generator (profile "generator"); both come in
  later stages. It never touches another stack.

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

# After an unclean stop ZooKeeper still holds the old session of the broker (18 s by default), and a new
# broker exits with NodeExistsException until it expires. So wait before starting a service again.
$maxRestarts = 3
$restartWaitSeconds = 20

# docker compose reports progress on stderr; Windows PowerShell 5.1 would turn that into a terminating
# error under 'Stop', so run it under 'Continue' (inside this function only) and judge it by $LASTEXITCODE.
function Invoke-Compose([string[]]$Arguments) {
    $ErrorActionPreference = 'Continue'
    docker compose -f $compose @Arguments 2>&1 | ForEach-Object { "$_" } | Write-Host
}

# One row per expected service. "ps -a" also lists stopped containers; a service without any is "missing".
# Throws with the text of the docker error when the state cannot be read.
function Get-ServiceState([string[]]$Services) {
    $ErrorActionPreference = 'Continue'
    $format = '{{.Service}}|{{.State}}|{{.Health}}|{{.ExitCode}}|{{.Name}}|{{.Label `com.docker.compose.oneoff`}}'
    $out = @(docker compose -f $compose ps -a --format $format 2>&1)
    if ($LASTEXITCODE -ne 0) { throw "docker compose ps failed ($LASTEXITCODE): $(($out | ForEach-Object { "$_".Trim() }) -join ' ')" }
    $rows = @($out | Where-Object { $_ -is [string] -and $_ } | ForEach-Object { , ($_ -split '\|') } | Where-Object { $_[5] -ne 'True' })
    foreach ($s in $Services) {
        $row = $rows | Where-Object { $_[0] -eq $s } | Select-Object -First 1
        $name = $s; $health = 'missing'; $down = $true
        if ($row) {
            $name = $row[4]
            $down = $row[1] -in @('exited', 'dead', 'created')
            $health = if ($row[1] -eq 'exited') { "exited ($($row[3]))" } elseif ($row[1] -eq 'running' -and $row[2]) { $row[2] } else { $row[1] }
        }
        # Only "healthy" counts: right after a start the health is still empty, and the service may yet exit.
        [pscustomobject]@{ Service = $s; Name = $name; Health = $health; Down = $down; Ready = $health -eq 'healthy' }
    }
}

function Show-State($States) { $States | Format-Table -AutoSize -Property Name, Health | Out-String | Write-Host }

# The services of the compose file itself. A service of a profile that is not active is not in the list:
# the generator, and the TaskManager on the service machine of the demo on several machines.
$services = @(docker compose -f $compose config --services | Where-Object { $_ } | Sort-Object)
if ($LASTEXITCODE -ne 0 -or $services.Count -eq 0) { throw "docker compose config failed ($LASTEXITCODE)" }

Invoke-Compose @('up', '-d')
$code = $LASTEXITCODE
# "up" also fails when a service exits while another one waits for it; the loop below starts it again.
if ($code -ne 0) {
    $exited = @()
    try { $exited = @(Get-ServiceState $services | Where-Object { $_.Health -like 'exited*' }) } catch { Write-Host "$_" }
    if ($exited.Count -eq 0) { throw "docker compose up failed ($code)" }
}

$deadline = (Get-Date).AddSeconds($TimeoutSeconds)
$restarts = 0
while ($true) {
    # One failed read says nothing about the services, so read again until the deadline.
    try { $states = @(Get-ServiceState $services) }
    catch {
        if ((Get-Date) -gt $deadline) { throw "state of the stack not known after $TimeoutSeconds s: $_" }
        Start-Sleep -Seconds 5
        continue
    }
    $waiting = @($states | Where-Object { -not $_.Ready })
    if ($waiting.Count -eq 0) { break }
    $down = @($states | Where-Object { $_.Down })
    if ($down.Count -gt 0) {
        $what = ($down | ForEach-Object { "$($_.Name) $($_.Health)" }) -join ', '
        if ($restarts -ge $maxRestarts -or (Get-Date).AddSeconds($restartWaitSeconds) -gt $deadline) {
            Show-State $states
            foreach ($d in @($down | Where-Object { $_.Health -notin @('created', 'missing') })) {
                Write-Host "last log lines of $($d.Name):"
                Invoke-Compose @('logs', '--no-color', '--no-log-prefix', '--tail', '20', $d.Service)
            }
            throw "not running after $restarts restart(s): $what"
        }
        $restarts++
        Write-Host "not running: $what; starting again in $restartWaitSeconds s ($restarts of $maxRestarts)"
        Start-Sleep -Seconds $restartWaitSeconds
        # The exit code is not checked: the next pass sees whether the services run.
        Invoke-Compose (@('up', '-d') + @($down.Service))
        continue
    }
    if ((Get-Date) -gt $deadline) {
        Show-State $states
        throw "not healthy after $TimeoutSeconds s: $($waiting.Name -join ', ')"
    }
    Start-Sleep -Seconds 5
}
Show-State $states
Write-Host 'demo stack healthy: Kafka localhost:9132, Flink http://localhost:8121, OpenSearch http://localhost:9240, Prometheus http://localhost:9140, Toxiproxy API http://localhost:8494'
