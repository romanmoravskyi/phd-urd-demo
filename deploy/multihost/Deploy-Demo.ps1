<#
.SYNOPSIS
  Deploy and start the demo on several machines (the Hetzner module in deploy/multihost/hetzner), from your
  own machine over SSH.

.DESCRIPTION
  New file (demo). Run it after `terraform apply`, from anywhere; it reads the code from git, not from the
  working tree.

    1. Waits until cloud-init has written /var/lib/demo-ready on the service machine (or stops on
       /var/lib/demo-failed, which names the failed step).
    2. Packs HEAD of this repository and of phd-urd (`git archive`, so uncommitted changes are not sent) and
       copies both to the service machine: /opt/demo/repo and /opt/demo/phd-urd.
    3. Builds there: phd-urd into the local Maven cache, the job jar, and the web app (dotnet build -c Release).
    4. Removes the demo- stack of an earlier deploy (compose down -v), then renders deploy/docker-compose.yml
       with the overlay compose.service.yml into
       deploy/multihost/compose.rendered.yml, writes /etc/demo/demo.env (DEMO_COMPOSE_FILE for the scripts,
       Demo__ComposeFile for the web app, DEMO_PARALLELISM = -Workers for Submit-Job.ps1) and
       /etc/profile.d/demo.sh, so an SSH shell gets the same.
    5. Starts the stack (scripts/Start-Demo.ps1), waits until -Workers TaskManagers have joined the
       JobManager, runs scripts/Reset-Demo.ps1 -Direct (empty storage and indices, job submitted, as at the
       start of a show), waits for the TaskManagers again and starts the web app as the systemd unit
       demo-web on 127.0.0.1:8090.
    6. Prints the tunnel command for the web app.

  The generator is not started: start the reading stream on the control page, as on one machine.

.EXAMPLE
  ./deploy/multihost/Deploy-Demo.ps1 -ServiceAddr 203.0.113.10 -Workers 2
  ssh -N -L 8090:127.0.0.1:8090 root@203.0.113.10
#>
param(
    [Parameter(Mandatory = $true)][string]$ServiceAddr,
    [int]$Workers = 2,
    [string]$User = 'root',
    # Private key of the SSH key named in terraform.tfvars (ssh_key_name).
    [string]$IdentityFile = (Join-Path $HOME '.ssh/id_ed25519'),
    # A clone of phd-urd; default: beside this repository.
    [string]$UrdPath = '',
    [string]$PrivateIp = '10.0.0.2',
    [int]$ReadyTimeoutSeconds = 900
)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
if (-not $UrdPath) { $UrdPath = Join-Path (Split-Path -Parent $root) 'phd-urd' }
if (-not (Test-Path (Join-Path $UrdPath 'pom.xml'))) { throw "phd-urd not found at $UrdPath (give -UrdPath)" }
if (-not (Test-Path $IdentityFile)) { throw "identity file not found: $IdentityFile" }

$target = "$User@$ServiceAddr"
$sshBase = @('-i', $IdentityFile, '-o', 'IdentitiesOnly=yes', '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=accept-new',
    '-o', 'ServerAliveInterval=30')

function Write-Step([string]$Msg) { Write-Host ("[{0}] {1}" -f (Get-Date -Format 'HH:mm:ss'), $Msg) -ForegroundColor Cyan }

# One remote bash script per call, sent as base64, so no quoting passes through PowerShell 5.1.
function Invoke-Remote([string]$Script, [switch]$AllowFail) {
    $b64 = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes(($Script -replace "`r", '')))
    $prev = $ErrorActionPreference; $ErrorActionPreference = 'Continue'
    & ssh @sshBase $target "echo $b64 | base64 -d | bash" 2>&1 | ForEach-Object { "$_" } | Write-Host
    $code = $LASTEXITCODE; $ErrorActionPreference = $prev
    if ($code -ne 0 -and -not $AllowFail) { throw "remote step failed (exit $code)" }
    return $code
}

# 1. Ready marker.
Write-Step "waiting for the bootstrap of $ServiceAddr (/var/lib/demo-ready, at most $ReadyTimeoutSeconds s)"
$deadline = (Get-Date).AddSeconds($ReadyTimeoutSeconds)
while ($true) {
    $prev = $ErrorActionPreference; $ErrorActionPreference = 'Continue'
    $state = & ssh @sshBase -o ConnectTimeout=10 $target 'if [ -f /var/lib/demo-ready ]; then echo ready; elif [ -f /var/lib/demo-failed ]; then cat /var/lib/demo-failed; else echo waiting; fi' 2>$null
    $ErrorActionPreference = $prev
    if ("$state" -eq 'ready') { break }
    if ("$state" -like 'step=*') { throw "bootstrap failed on the service machine: $state (log /var/log/demo-bootstrap.log)" }
    if ((Get-Date) -gt $deadline) { throw "service machine not ready after $ReadyTimeoutSeconds s (last answer: '$state')" }
    Start-Sleep -Seconds 15
}

# 2. Code: HEAD of both repositories.
$demoCommit = (& git -C $root rev-parse --short HEAD).Trim()
$urdCommit = (& git -C $UrdPath rev-parse --short HEAD).Trim()
Write-Step "copying demo $demoCommit and phd-urd $urdCommit"
$tmp = Join-Path ([IO.Path]::GetTempPath()) ("demo-deploy-" + [Guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $tmp | Out-Null
try {
    & git -C $root archive --format=tar.gz -o (Join-Path $tmp 'demo.tar.gz') HEAD
    if ($LASTEXITCODE -ne 0) { throw 'git archive of the demo failed' }
    & git -C $UrdPath archive --format=tar.gz -o (Join-Path $tmp 'urd.tar.gz') HEAD
    if ($LASTEXITCODE -ne 0) { throw 'git archive of phd-urd failed' }
    & scp @sshBase (Join-Path $tmp 'demo.tar.gz') (Join-Path $tmp 'urd.tar.gz') "${target}:/root/"
    if ($LASTEXITCODE -ne 0) { throw 'scp failed' }
} finally { Remove-Item -Recurse -Force $tmp }

# 3 to 5. Build, render, start. A second run stops the web app and replaces the code; the demo- stack is
# reset by Start-Demo (compose up) and Initialize-Demo as on one machine.
Write-Step 'building on the service machine and starting the stack (several minutes)'
$remote = @"
set -euo pipefail
export DOTNET_ROOT=/usr/share/dotnet DOTNET_CLI_TELEMETRY_OPTOUT=1 DOTNET_NOLOGO=1
systemctl stop demo-web 2>/dev/null || true
# A second deploy starts from empty storage, as a reset does: the demo- stack of the last deploy goes first.
if [ -f /opt/demo/repo/deploy/multihost/compose.rendered.yml ]; then
  docker rm -f demo-generator 2>/dev/null || true
  docker compose -f /opt/demo/repo/deploy/multihost/compose.rendered.yml --profile generator down -v
fi
rm -rf /opt/demo/repo /opt/demo/phd-urd
mkdir -p /opt/demo/repo /opt/demo/phd-urd /etc/demo
tar -xzf /root/demo.tar.gz -C /opt/demo/repo
tar -xzf /root/urd.tar.gz -C /opt/demo/phd-urd
echo 'demo $demoCommit, phd-urd $urdCommit' > /opt/demo/deployed.txt

echo '--- phd-urd: mvn install'
(cd /opt/demo/phd-urd && mvn -q -B install -DskipTests)
echo '--- job: mvn package'
(cd /opt/demo/repo/src/job && mvn -q -B package -DskipTests)
echo '--- web app: dotnet build'
(cd /opt/demo/repo && dotnet build src/web/Web.csproj -c Release -v q -nologo)

echo '--- compose file of the service machine'
cd /opt/demo/repo
DEMO_PRIVATE_IP=$PrivateIp docker compose -f deploy/docker-compose.yml -f deploy/multihost/compose.service.yml --profile generator config > deploy/multihost/compose.rendered.yml
cat > /etc/demo/demo.env <<'ENV'
DEMO_COMPOSE_FILE=deploy/multihost/compose.rendered.yml
Demo__ComposeFile=deploy/multihost/compose.rendered.yml
Demo__RepoRoot=/opt/demo/repo
DEMO_PARALLELISM=$Workers
DOTNET_ROOT=/usr/share/dotnet
DOTNET_CLI_TELEMETRY_OPTOUT=1
ENV
sed 's/^/export /' /etc/demo/demo.env > /etc/profile.d/demo.sh
set -a; . /etc/demo/demo.env; set +a

wait_taskmanagers() {
  echo "--- waiting for $Workers TaskManager(s)"
  n=0
  for i in `$(seq 1 60); do
    n=`$(curl -fs http://localhost:8121/overview | python3 -c 'import json,sys; print(json.load(sys.stdin)["taskmanagers"])' || echo 0)
    [ "`$n" -ge $Workers ] && break
    sleep 5
  done
  curl -fs http://localhost:8121/taskmanagers | python3 -c 'import json,sys; [print("  TaskManager", t["id"], "slots", t["slotsNumber"]) for t in json.load(sys.stdin)["taskmanagers"]]'
  [ "`$n" -ge $Workers ] || { echo "only `$n of $Workers TaskManagers joined"; exit 1; }
}
echo '--- stack'
pwsh -NoProfile -File scripts/Start-Demo.ps1
wait_taskmanagers
# The same reset as the show's start (Reset on the stand page): it also creates the empty water-incidents and
# provenance-tombstones indices, which Initialize-Demo.ps1 does not, and submits the job. The workers'
# TaskManagers register again with the recreated JobManager by themselves.
echo '--- reset (scripts/Reset-Demo.ps1 -Direct)'
pwsh -NoProfile -File scripts/Reset-Demo.ps1 -Direct
wait_taskmanagers

echo '--- web app (systemd unit demo-web, 127.0.0.1:8090)'
cat > /etc/systemd/system/demo-web.service <<'UNIT'
[Unit]
Description=Demo web app (127.0.0.1:8090)
After=docker.service
[Service]
# The project folder, as for dotnet run: the web app reads appsettings.json and I18n/ from its content root.
WorkingDirectory=/opt/demo/repo/src/web
EnvironmentFile=/etc/demo/demo.env
ExecStart=/usr/local/bin/dotnet /opt/demo/repo/src/web/bin/Release/net10.0/Demo.Web.dll
Restart=on-failure
RestartSec=5
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable --now demo-web
for i in `$(seq 1 30); do curl -fs http://127.0.0.1:8090/api/system/status > /dev/null && break; sleep 2; done
curl -fs http://127.0.0.1:8090/api/system/status
echo
"@
Invoke-Remote $remote | Out-Null

Write-Step 'deployed. Web app through an SSH tunnel:'
Write-Host "  ssh -i $IdentityFile -N -L 8090:127.0.0.1:8090 $target"
Write-Host '  then http://127.0.0.1:8090 and, for the stand, http://127.0.0.1:8090/control'
