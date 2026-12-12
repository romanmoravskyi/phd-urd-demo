<#
.SYNOPSIS
  Start (or stop) the reading generator container with the arguments of the scenario file.

.DESCRIPTION
  Runs the compose service demo-generator (profile "generator") detached, with its command taken from
  the "generator" block of the scenario file, so the placeholder command in docker-compose.yml is not
  used. A running generator is removed first. -Stop removes it and does nothing else.

  The container gets "--workload water --scenario /scenarios/<file>" and waits for its own step second.
  The scenario file must be inside scenarios/ (mounted read-only into the container).

.EXAMPLE
  ./scripts/Start-Generator.ps1
  ./scripts/Start-Generator.ps1 -Stop
#>
[CmdletBinding()]
param(
    [string]$Scenario = '',
    [switch]$Stop
)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
if (-not $Scenario) { $Scenario = Join-Path $root 'scenarios/water-incident.json' }
# demo: DEMO_COMPOSE_FILE names another compose file, the rendered one of the demo on several machines
# demo: (deploy/multihost/Deploy-Demo.ps1); a relative path is taken from the repository root.
$compose = if ($env:DEMO_COMPOSE_FILE) { [System.IO.Path]::Combine($root, $env:DEMO_COMPOSE_FILE) } else { Join-Path $root 'deploy/docker-compose.yml' }

function Invoke-Native([scriptblock]$Command) {
    $prev = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try { & $Command 2>&1 | ForEach-Object { "$_" } } finally { $ErrorActionPreference = $prev }
}

# Remove an earlier generator container; a missing one is not an error.
Invoke-Native { docker rm -f demo-generator } | Out-Null
if ($Stop) { Write-Host 'generator stopped'; return }

# compose run builds the image only when it is missing, so rebuild it when a generator source is newer
# than the image; otherwise a merged generator change never reaches the stack.
$created = Invoke-Native { docker image inspect demo-generator:local --format '{{.Created}}' } | Select-Object -First 1
$imageTime = [datetime]::MinValue
if (-not [datetime]::TryParse("$created", [System.Globalization.CultureInfo]::InvariantCulture,
        [System.Globalization.DateTimeStyles]::AdjustToUniversal, [ref]$imageTime)) { $imageTime = [datetime]::MinValue }
# demo: the generator references src/contracts, so a newer contracts source rebuilds the image too.
$genDirs = @((Join-Path $root 'src/generator'), (Join-Path $root 'src/contracts'))
$newest = Get-ChildItem -Recurse -File $genDirs | Where-Object { $_.FullName -notmatch '[\\/](bin|obj)[\\/]' } |
    Sort-Object LastWriteTimeUtc -Descending | Select-Object -First 1
if ($newest -and $newest.LastWriteTimeUtc -gt $imageTime) {
    Write-Host "generator image is older than $($newest.Name); rebuilding"
    $prev = $ErrorActionPreference; $ErrorActionPreference = 'Continue'
    docker compose -f $compose --profile generator build demo-generator 2>&1 | ForEach-Object { "$_" } | Write-Host
    $code = $LASTEXITCODE; $ErrorActionPreference = $prev
    if ($code -ne 0) { throw "generator image build failed ($code)" }
}

# demo: the scenario is mounted at /scenarios (deploy/docker-compose.yml), so only its file name is passed.
$scenarioFull = (Resolve-Path $Scenario).Path
$scenarioDir = (Resolve-Path (Join-Path $root 'scenarios')).Path
if ((Split-Path -Parent $scenarioFull) -ne $scenarioDir) { throw "the scenario must be inside $scenarioDir" }
$genArgs = @('--bootstrap', 'demo-kafka:29092', '--workload', 'water', '--scenario', "/scenarios/$(Split-Path -Leaf $scenarioFull)")

$out = Invoke-Native { docker compose -f $compose --profile generator run -d --name demo-generator demo-generator @genArgs }
$out | Write-Host
if ($LASTEXITCODE -ne 0) { throw "generator did not start ($LASTEXITCODE)" }
Write-Host "generator started: $($genArgs -join ' ')"
