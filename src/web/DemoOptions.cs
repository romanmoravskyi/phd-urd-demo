namespace Demo.Web;

/// <summary>Bound from the "Demo" section of appsettings.json. Paths are relative to RepoRoot.</summary>
public sealed class DemoOptions
{
    public string RepoRoot { get; set; } = "";
    public string OpenSearchUrl { get; set; } = "http://localhost:9240";
    public string FlinkRestUrl { get; set; } = "http://localhost:8121";
    public string ToxiproxyUrl { get; set; } = "http://localhost:8494";
    public string PrometheusUrl { get; set; } = "http://localhost:9140";
    public string KafkaBootstrap { get; set; } = "localhost:9132";
    public string KafkaGroup { get; set; } = "demo-web";
    /// <summary>The detailed episode indices of the zones (contract 6.1).</summary>
    public string DetailedPattern { get; set; } = "provenance-detailed-ep-*";
    public string SummaryPattern { get; set; } = "provenance-summary-*";
    public string AgedSummaryPattern { get; set; } = "provenance-aged-summary-*";
    public string AgedAggregatePattern { get; set; } = "provenance-aged-aggregate-*";
    public string TombstonesIndex { get; set; } = "provenance-tombstones";
    /// <summary>The incident documents of the episode-sealing step (contract 7.7); the catalog reads the episode bounds from it.</summary>
    public string IncidentsIndex { get; set; } = "water-incidents";
    /// <summary>The device registry, one document per device and version (contract 6.1).</summary>
    public string DeviceRegistryIndex { get; set; } = "device-registry";
    /// <summary>The window results of the zones (contract 7.5): last readings of devices, the windows of an incident.</summary>
    public string ZoneWindowsIndex { get; set; } = "zone-windows.aggregated";
    /// <summary>The topic of the manual closing of an incident (contract 3.2); the job's zone-level book reads it.</summary>
    public string ZoneWatchTopic { get; set; } = "control.zone-watch";
    /// <summary>The topic of scenario commands (contract 3.5).</summary>
    public string ScenarioTopic { get; set; } = "control.scenario";
    /// <summary>The topic of the level changes of the stream and of the zones (contract 3.3).</summary>
    public string ZoneLevelTopic { get; set; } = "output.zone-level";
    /// <summary>The topic of the scenario states the generator answers with (contract 3.5).</summary>
    public string ScenarioStateTopic { get; set; } = "output.scenario-state";

    /// <summary>The topic of the readings (contract 2); the Stand page's stream probe watches its end grow.</summary>
    public string ReadingsTopic { get; set; } = "input.senml-readings";
    public int WindowSeconds { get; set; } = 60;
    public int PendingGraceSeconds { get; set; } = 90;
    /// <summary>Longest wait for metadata while the storage is slowed or backpressure is high.</summary>
    public int PendingMaxSeconds { get; set; } = 300;
    /// <summary>How far before a window start the level history read from Prometheus reaches.</summary>
    public int LevelHistoryLookbackSeconds { get; set; } = 600;
    public int PollSeconds { get; set; } = 5;
    public string LevelMetricQuery { get; set; } = "max(flink_taskmanager_job_task_operator_provenanceLevelScore)";
    /// <summary>
    /// The controller's input in the backpressure mode as the chart shows it: the most backpressured vertex,
    /// leaving out the tasks the controller does not probe either (control.probe.exclude.operators): the control
    /// source, the zone-watch source and the zone-level combiner. Prometheus task names carry underscores, and the
    /// full source name keeps the window task (which carries zone-watch-kafka-sink) in.
    /// </summary>
    public string BackpressureMetricQuery { get; set; } = "max(flink_taskmanager_job_task_backPressuredTimeMsPerSecond{task_name!~\".*(provenance_control_source|zone_watch_kafka_source|zone_level_combiner).*\"}) / 1000";
    /// <summary>The controller's inputs in the load mode: CPU load and heap share of the TaskManager (one in this build).</summary>
    public string CpuMetricQuery { get; set; } = "max(flink_taskmanager_Status_JVM_CPU_Load)";
    public string HeapMetricQuery { get; set; } = "max(flink_taskmanager_Status_JVM_Memory_Heap_Used) / max(flink_taskmanager_Status_JVM_Memory_Heap_Max)";
    public string ToxiproxyProxy { get; set; } = "opensearch";
    public string ToxicName { get; set; } = "demo-slowdown";
    public string ScenarioFile { get; set; } = "scenarios/water-incident.json";
    public string PolicyFile { get; set; } = "config/aging-policy.json";
    /// <summary>The operator's level settings: mode, thresholds, schedule (read by Submit-Job.ps1 too).</summary>
    public string LevelSettingsFile { get; set; } = "config/level-settings.json";
    public string ComposeFile { get; set; } = "deploy/docker-compose.yml";
    public string GeneratorService { get; set; } = "demo-generator";
    public string ResetScript { get; set; } = "scripts/Reset-Demo.ps1";
    public string GeneratorScript { get; set; } = "scripts/Start-Generator.ps1";
    public string SubmitScript { get; set; } = "scripts/Submit-Job.ps1";
    public string GrafanaUrl { get; set; } = "";
    public PlaceholderOptions Placeholders { get; set; } = new();

    public string ResolvePath(string relative) => Path.GetFullPath(Path.Combine(RepoRootAbsolute, relative));

    /// <summary>
    /// An absolute RepoRoot is used as is. Otherwise the root is the nearest directory above the
    /// web app's binaries (or the current directory) that holds Demo.slnx, so dotnet run works from
    /// src/web and from a published folder alike; RepoRoot is the fallback when none is found.
    /// </summary>
    public string RepoRootAbsolute
    {
        get
        {
            if (Path.IsPathRooted(RepoRoot))
            {
                return Path.GetFullPath(RepoRoot);
            }
            foreach (var start in new[] { AppContext.BaseDirectory, Directory.GetCurrentDirectory() })
            {
                var dir = new DirectoryInfo(start);
                while (dir is not null)
                {
                    if (File.Exists(Path.Combine(dir.FullName, "Demo.slnx")))
                    {
                        return dir.FullName;
                    }
                    dir = dir.Parent;
                }
            }
            return Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, RepoRoot));
        }
    }
}

/// <summary>
/// Values used while scenarios/water-incident.json is missing or incomplete.
/// They are placeholders, not tuned values; the scenario file wins whenever it has the key.
/// </summary>
public sealed class PlaceholderOptions
{
    public int SlowdownLatencyMs { get; set; } = 700;
    public int SevereSlowdownLatencyMs { get; set; } = 3000;
    public string ControlSource { get; set; } = "backpressure";
}
