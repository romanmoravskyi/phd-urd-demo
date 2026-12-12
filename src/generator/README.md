# Reading generator

The demo's load generator: a .NET 10 console program that streams the water network. At the start it reads the device registry (`data/device-types.csv`, `data/devices.csv`) and the scenario file, publishes the registry once to `input.device-registry`, then writes one Avro-encoded `SenMLPack` per device to `input.senml-readings` at every step. It uses the RFC 8428 SenML **data model** with Avro binary **encoding** on Kafka, as the Flink job in `src/job` expects. Scenario commands arrive on `control.scenario`; the running scenario is reported on `output.scenario-state`.

The project is copied from the author's research code (see `NOTICE`); the water workload (`Water/`) is demo code. In the demo it runs as the `demo-generator` container, started by `scripts/Start-Generator.ps1` or the control page of the web app.

```powershell
dotnet run --project .\PhD.ProvAging.LoadDriver.csproj -- --workload water --scenario ..\..\scenarios\water-incident.json --data ..\..\data --bootstrap 127.0.0.1:9132
dotnet run --project .\PhD.ProvAging.LoadDriver.csproj -- --workload water --emit-devices-csv ..\..\data\devices.csv
```

The step, the phase second, the seed and the daily curve come from the `generator` block of the scenario file; `--seed`, when given, wins over the file. `--emit-devices-csv <path>` writes the seeded device registry (that file and `device-types.csv` beside it) and exits. The record shape is a real standard; the devices, the daily curve and the scenarios are synthetic.
