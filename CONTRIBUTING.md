# Contributing

Rules for changes in this repository.

## What this repo is

The demo build («демонстраційна збірка») of the adaptive data-provenance methods, adapted to a water
distribution network: the Flink job with the backpressure controller, zone levels and per-episode index
sealing, the reading generator of the water network, OpenSearch with staged aging, and an operator web app
written from scratch. See `README.md` for prerequisites, build, run and ports.

**It is not an experiment and produces no numbers.** Nothing measured here is a result. The demo adapts the
published methods for the demonstration (the CONTEXT level, per-zone levels and episode indices, the NONE
threshold 0.80, the aging groups); never describe it as running the published methods unchanged or its values
as the published, validated ones.

## Layout

| path | what |
|---|---|
| `CONTRIBUTING.md`, `README.md`, `NOTICE`, `LICENSE`, `CITATION.cff` | this file, the readme, attribution of copied code, Apache-2.0, citation data |
| `Demo.slnx` | one .NET solution: web app, generator, contracts, tests |
| `global.json` | pins the .NET SDK major version |
| `src/job/` | Flink job (Maven, the only Maven module); `resources/demo.properties` |
| `src/generator/` | .NET reading generator (copied project; the water workload in `Water/` is demo code) + Dockerfile |
| `src/web/` | ASP.NET Core: Blazor Server pages (`Components/Pages`, `Layout`, `Shared`) plus the JSON API, one folder per view (Devices, Incidents, Live, System, Scenario, Settings, Storage); `I18n/en.json`, `I18n/uk.json` |
| `src/web/wwwroot/` | `css/app.css` (the two theme token blocks and the styles on top of the Fluent UI components), `js/app.js` (the theme before the first paint, the language and profile-name cookies) |
| `src/contracts/` | shared C# types used by web app and generator (registry CSV rows and records, zone alert, scenario command and state) |
| `tests/` | `Web.Tests` (xUnit, including the i18n key check) and `Generator.Tests` (xUnit) |
| `deploy/` | `docker-compose.yml`, `prometheus.yml`, `opensearch/*.json`, Toxiproxy config; `multihost/` the demo on several machines (Hetzner Terraform, cloud-init, compose overlays, `Deploy-Demo.ps1`; README section "Several machines") |
| `config/` | `level-settings.json` (level mode, thresholds or schedule, polling; written by Apply in Settings and read by `Submit-Job.ps1`), `aging-policy.json` (stage ages); operator settings, not results |
| `data/` | `device-types.csv`, `devices.csv` (synthetic device registry, committed) |
| `scenarios/` | `water-incident.json` (generator settings, the two sink delays, the scenarios of the show) |
| `scripts/` | `Start-Demo.ps1`, `Initialize-Demo.ps1`, `Submit-Job.ps1`, `Start-Generator.ps1`, `Set-Slowdown.ps1`, `Get-DemoStatus.ps1`, `Reset-Demo.ps1` |

There is no `docs/` directory; do not create one.

## Build and test

```bash
# once: the provenance-control library (public, not on Maven Central)
git clone --branch v1.1.0 https://github.com/romanmoravskyi/phd-urd.git && (cd phd-urd && mvn install)

(cd src/job && mvn package -DskipTests)   # the job jar; mvn test runs the Java tests
dotnet build Demo.slnx
dotnet test Demo.slnx
dotnet format Demo.slnx --verify-no-changes
```

## Rules

1. **Copied code stays as copied.** Keep diffs in `src/job/` and `src/generator/` minimal; mark every
   change with a `// demo:` comment (`# demo:` in YAML, properties and PowerShell) that says why, and
   record the source in `NOTICE`. `phd-urd` is a Maven dependency
   (`org.romanmoravskyi.phd:phd-urd:1.1.0`), never copied.
2. **.NET style.** Nullable on, warnings as errors, `dotnet format` clean, file-scoped namespaces. One
   small function per lookup step of the window answer of an incident; no generic query layer.
3. **Web app UI: Blazor Server with Microsoft Fluent UI Blazor.** Interactive server render mode, no
   prerendering; live updates come from the in-process `EventHub`, not SSE; no npm, no JavaScript
   framework, no build step beyond `dotnet build`. Packages are pinned to an exact version in
   `Web.csproj`. Two themes, light and dark, chosen in the profile menu (light, dark or as the system);
   every colour is a token in the two token blocks at the top of `app.css`, nowhere else. Neutral greys,
   one accent (the Fluent default), the same four level colours on every screen: the screens read as a
   water utility's network monitoring system.
4. **i18n.** No visible string outside `en.json` / `uk.json`. API responses carry codes only, never text.
   A test fails on a missing key or on literal text in a page.
5. **No measured numbers and no demo features on the main screens.** The main pages (Overview, Devices,
   Anomalies, Storage, the level, sealing and aging cards of Settings, and the details) carry no demo,
   scenario or synthetic-data wording. Every demo control (start the reading stream, the scenarios, slow
   the storage, reset) lives on the separate page `/control` (Stand), which has no menu entry and is
   opened by its address; Settings has no stand card. A test fails on demo wording outside the
   `control.*` keys, and only the control page and its stand card use those keys.
6. **Local only.** The whole web app answers only loopback callers (`LoopbackOnly.Gate`, the first
   middleware in `Program.cs`). The `LoopbackOnly` endpoint filter is a second check; keep it on any new
   endpoint that runs a script, calls `docker`, or writes data.

## Ports and stacks

Only `127.0.0.1` ports are exposed. Every container and volume is prefixed `demo-`. The port map is in
`README.md`; change it there and in `deploy/` together. In-network addresses: `demo-kafka:29092`,
`demo-opensearch:9200`, `demo-toxiproxy:9201` (the slowed sink path), `demo-flink-jobmanager:8081`.

**Never touch another stack.** No command here may stop, reset or remove containers or volumes without
the `demo-` prefix. `docker compose down -v` runs only with this repo's compose file and project;
`Reset-Demo.ps1` removes `demo-` volumes only.

## Commits

- One logical change per commit; the message says what changed and why.

## Writing

- Prose (comments, `NOTICE`, commit messages, on-screen strings): no em dashes; plain, short sentences.
- Ukrainian on-screen text uses Ukrainian terms, not English loanwords: «відстеження походження даних» (data
  provenance), «зворотний тиск» (backpressure), «затримка» (latency), «пропускна здатність» (throughput).
