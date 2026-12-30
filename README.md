# phd-urd-demo

[![DOI](https://zenodo.org/badge/DOI/10.5281/zenodo.25597390.svg)](https://doi.org/10.5281/zenodo.25597390)

Demo build («демонстраційна збірка») of the adaptive data-provenance methods of a PhD work at Lviv
Polytechnic National University, adapted to a water distribution network. A Flink job reads the pressure
and flow readings of the devices of each zone, checks every zone window for an anomaly and captures
provenance at a granularity (DETAILED, CONTEXT, SUMMARY, NONE) that a backpressure controller lowers for the
whole stream when the storage path saturates; a zone with an anomaly is raised to detailed collection. Each
episode of detailed collection of a zone is written to its own OpenSearch index, which is sealed when the
episode ends, and sealed episodes age in stages. A .NET generator produces the synthetic readings and the
scenarios (a burst, a sensor fault), and an operator web app (ASP.NET Core, Blazor Server with Fluent UI)
shows the devices, the anomalies of zones with the provenance of their windows, and the storage. The demo
adapts the published methods to the needs of the show: the CONTEXT level, the per-zone levels, the per-zone
episode indices, the thresholds (NONE from 0.80) and the aging groups are settings or changes of this build, not
the published, validated methods or values. It shows how the methods work; it is not an experiment and produces
no measured numbers. All data in the repository is synthetic.

> **Local development only.** The stack runs with security switched off: OpenSearch has its security
> plugin disabled, and Kafka, the Flink REST API, Prometheus and the Toxiproxy API have no authentication.
> The web app's control page, Apply in Settings and the API run PowerShell scripts and `docker compose` (including
> `docker compose down -v`, which wipes the demo volumes) and have no authentication either. Every port is
> bound to `127.0.0.1`, and the whole web app (pages, the Blazor connection and the API) answers only on
> loopback: any other caller gets 403.
> Do not expose any of these ports, and do not set `ASPNETCORE_URLS` to `0.0.0.0` or another public
> interface.

## Research context

The demo belongs to the PhD dissertation by Roman Moravskyi, "Methods and tools for data-provenance
control in distributed stream-processing software systems" («Методи та засоби керування
відстеженням походження даних у розподілених програмних системах потокового оброблення», Lviv
Polytechnic National University, scientific supervisor Ye. V. Levus). The dissertation describes the demo in
subsection 4.6. It runs on [URD](https://github.com/romanmoravskyi/phd-urd), the provenance-control
framework of the dissertation, and adapts the methods of these publications:

- R. Moravskyi, Y. Levus. Analysis of Real-Time Processing Approaches for Large Data Volumes in
  Metering Infrastructure. *Journal of Lviv Polytechnic National University: Information Systems
  and Networks*, no. 15, pp. 169–183, 2024. doi:10.23939/sisn2024.15.169
  Journal page: https://science.lpnu.ua/sisn/all-volumes-and-issues/volume-15-2024/analysis-real-time-processing-approaches-large-data
  (the review behind the problem: streams of readings from metering networks)
- R. Moravskyi, Y. Levus. Development of an Adaptive Data Provenance Control Method for
  Resource-Aware Real-Time Stream Processing. *Technology Audit and Production Reserves*,
  vol. 3, no. 2(89), pp. 60–65, 2026. doi:10.15587/2706-5448.2026.362294
  Journal page: https://journals.uran.ua/tarp/article/view/362294
  (the levels of provenance detail and the controller that lowers them under load)
  Code: https://github.com/romanmoravskyi/phd-tapr-csit-2026-provenance-level-control
  (tag `tapr-2026`)
- R. Moravskyi, Y. Levus. Control Signal Selection for Real-Time Provenance-Granularity in
  Apache Flink. IEEE 20th International Conference on Computer Science and Information
  Technologies (CSIT 2026), accepted.
  (the backpressure signal of the storage path that the controller reads)
  Code and data: https://github.com/romanmoravskyi/phd-tapr-csit-2026-provenance-level-control
  (tag `csit-2026`)
- R. Moravskyi, Y. Levus. Improvement of a Data Provenance Storage Method by Staged Reduction of
  Detail in Stored Records. *Information Technology: Computer Science, Software Engineering and
  Cyber Security*, no. 4, pp. 308–315, 2026. doi:10.32782/IT/2026-4-32
  Journal page: https://journals.politehnica.dp.ua/index.php/it/article/view/1311
  (the staged aging of stored provenance: detailed, summarised, aggregated, deleted with an audit record)
  Code and data: https://github.com/romanmoravskyi/phd-ntu-dp-2026-provenance-staged-reduction
- R. Moravskyi, Y. Levus. Improvement of a Lifecycle Control Method for Provenance Metadata
  Indices in Stream Processing Software. *Scientific Bulletin of UNFU* («Науковий вісник НЛТУ
  України»), vol. 36, no. 6, pp. 30–38, 2026.
  doi:10.36930/40360603
  Journal page: https://nv.nltu.edu.ua/index.php/journal/article/view/3028
  (one index per episode of detailed collection, sealed when the episode ends)
  Code and data: https://github.com/romanmoravskyi/phd-nltu-2027-provenance-index-sealing

The demo adapts these methods for the show; its values are settings of this build, not the
published results.

## Prerequisites

- Docker with Compose v2 (`docker compose`); about 8 GB of memory for the containers
  (Flink task manager 3 GB, OpenSearch 1 GB heap, Kafka up to 1 GB heap, plus the Flink job manager,
  ZooKeeper, Prometheus and Toxiproxy)
- .NET 10 SDK (pinned by `global.json`)
- JDK 17 and Maven 3.6 or newer
- PowerShell: Windows PowerShell 5.1 on Windows, PowerShell 7 (`pwsh`) elsewhere; the scripts and the web
  app's Settings page call it
- `curl` on the PATH (the job submit script uploads the jar with it)

## Build

The Flink job depends on [phd-urd](https://github.com/romanmoravskyi/phd-urd), the provenance-control
library, which is not on Maven Central. Install it into the local Maven cache first:

```bash
git clone --branch v1.1.0 https://github.com/romanmoravskyi/phd-urd.git
cd phd-urd
mvn install
```

Then build this repository:

```bash
cd src/job && mvn package -DskipTests && cd ../..
dotnet build Demo.slnx
```

Tests: `mvn test` in `src/job`, `dotnet test Demo.slnx` at the root.

## Run

```powershell
scripts/Start-Demo.ps1          # stack up, waits until every container is healthy
scripts/Initialize-Demo.ps1     # Kafka topics, OpenSearch templates and the summary write alias
scripts/Submit-Job.ps1          # the Flink job with the backpressure controller (builds the jar when stale)
dotnet run --project src/web/Web.csproj
```

Open http://127.0.0.1:8090. The menu has Overview, Devices, Anomalies, Storage and Settings; theme and
language sit in the profile menu at the top right. Settings holds three cards: the detail level (mode,
thresholds or schedule, the zone raise; Apply writes `config/level-settings.json` and submits the job
again), index sealing and aging. The demo controls (start the reading stream, the scenarios Burst, Sensor
fault and Two incidents, storage slowdown none, normal or severe, reset) live on the separate page
`/control` (Stand), which has no menu entry: open it by its address, for example in a second window. The
old `/system`, `/sensors`, `/alerts` and `/readings` addresses redirect to Overview, Devices and Anomalies.
The same steps are available as scripts: `scripts/Start-Generator.ps1` (readings),
`scripts/Set-Slowdown.ps1 normal|severe|off` (Toxiproxy latency on the provenance sink path) and
`scripts/Get-DemoStatus.ps1 -Watch`.

Reset to the start of the show: `scripts/Reset-Demo.ps1` (or Reset on the control page). It cancels
the job, wipes the `demo-` stack only (`docker compose down -v` with this repository's compose file),
brings it up, initialises it with empty storage and submits the job; it does not start the generator. When the
web app is running, the script hands the reset to it, so the web app closes its Kafka clients first (`-Direct`
runs it in the script anyway).
`-DryRun` prints the plan of calls. There is no prepared history: episodes of detailed collection of zones
appear in a few minutes (run a scenario, close the incident or slow the storage), Storage lists them, and the
next-step button in Settings, Staged detail reduction, moves every sealed episode one step down (detailed,
summarised, aggregated, deleted with an audit record).

## Ports

All host ports bind to `127.0.0.1`. Every container, volume and the network carry the `demo-` prefix.

| service | host port | in-network address |
|---|---|---|
| Kafka | 9132 | `demo-kafka:29092` |
| Flink REST and web UI | 8121 | `demo-flink-jobmanager:8081` |
| OpenSearch | 9240 | `demo-opensearch:9200` |
| Prometheus | 9140 | `demo-prometheus:9090` |
| Toxiproxy API | 8494 | `demo-toxiproxy:8474`; the slowed sink path is `demo-toxiproxy:9201` |
| web app (`dotnet run`, on the host) | 8090 | |

The web app's addresses of these services are in `src/web/appsettings.json` (section `Demo`).

## Several machines (Hetzner Cloud)

`deploy/multihost/` runs the same demo on several machines: one service machine (Kafka, ZooKeeper, OpenSearch,
Toxiproxy, the Flink JobManager, Prometheus, the generator and the web app) and one to three worker machines,
each with one Flink TaskManager. The job's 8 slots are split between the workers. The service machine publishes
the ports the workers need (Kafka 29092, OpenSearch 9200, Toxiproxy 9201, JobManager 6123, 6124 and REST 8081) on its
private address only; the firewall closes every public port but SSH from your own address, and the web app
still answers on 127.0.0.1 only, so you reach it through an SSH tunnel. Servers are billed while they exist.

```powershell
cd deploy/multihost/hetzner
copy terraform.tfvars.example terraform.tfvars   # ssh_key_name, admin_cidrs (your IP)
. ./Set-HcloudToken.ps1                          # HCLOUD_TOKEN from the hcloud CLI context
terraform init; terraform apply                  # 1 service + 2 workers by default (worker_count)
cd ../../..
./deploy/multihost/Deploy-Demo.ps1 -ServiceAddr <service public IP> -Workers 2
ssh -N -L 8090:127.0.0.1:8090 root@<service public IP>   # then http://127.0.0.1:8090
cd deploy/multihost/hetzner; terraform destroy   # when done
```

If Hetzner answers `resource_unavailable` for a machine type in the location, pass another one, for example
`terraform apply -var service_type=cpx42` (8 vCPU, 16 GB, about four times the price of the default cx43).

`Deploy-Demo.ps1` copies HEAD of this repository and of phd-urd (committed code only), builds both on the
service machine, renders the base compose file with `compose.service.yml` (no local TaskManager, the private
ports) into `deploy/multihost/compose.rendered.yml`, and points the scripts and the web app at it
(`DEMO_COMPOSE_FILE`, `Demo__ComposeFile`). Reset, the scenarios and the slowdowns then work as on one machine.
Checkpoints stay on each machine's local disk, so a job restored from a checkpoint after a TaskManager failure
may not find its state; submit it again (Reset or Apply in Settings).

## Layout

| path | what |
|---|---|
| `src/job/` | Flink job (Maven): water network pipeline, backpressure controller, tiered OpenSearch sink |
| `src/generator/` | .NET reading generator of the water network and its Dockerfile |
| `src/web/` | ASP.NET Core web app: Blazor Server pages and a JSON API; `I18n/en.json`, `I18n/uk.json` |
| `src/contracts/` | shared C# types used by the web app and the generator |
| `tests/Web.Tests/`, `tests/Generator.Tests/` | xUnit tests of the web app and of the generator |
| `deploy/` | `docker-compose.yml`, Prometheus and Toxiproxy config, OpenSearch templates and aging operators; `multihost/`: the demo on several machines (Terraform for Hetzner Cloud, cloud-init, compose overlays, `Deploy-Demo.ps1`) |
| `config/` | `level-settings.json` (level mode and thresholds, written by Apply in Settings) and `aging-policy.json` (stage ages) |
| `data/` | `device-types.csv`, `devices.csv` (synthetic device registry of the water network) |
| `scenarios/` | `water-incident.json`: generator settings, storage slowdowns and the scenarios of the show |
| `scripts/` | PowerShell scripts that drive the stack |

## Citation

To cite this software, use [`CITATION.cff`](CITATION.cff). Releases are archived on Zenodo:
https://doi.org/10.5281/zenodo.25597390

## License

Copyright 2026 Roman Moravskyi. Licensed under the Apache License, Version 2.0; see [`LICENSE`](LICENSE).
Parts of the code are copied from the author's research repositories; [`NOTICE`](NOTICE) lists the sources
and the third-party components.
