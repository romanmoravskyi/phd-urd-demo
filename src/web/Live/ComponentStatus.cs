using System.Collections.Concurrent;

namespace Demo.Web.Live;

public static class SystemComponents
{
    public const string Generator = "generator";
    public const string Kafka = "kafka";
    public const string Flink = "flink";
    public const string Controller = "controller";
    public const string Coordinator = "coordinator";
    public const string Toxiproxy = "toxiproxy";
    public const string OpenSearch = "opensearch";
    public const string Prometheus = "prometheus";
    public const string WebApp = "webapp";
    public static readonly string[] All = [Generator, Kafka, Flink, Controller, Coordinator, Toxiproxy, OpenSearch, Prometheus, WebApp];
}

public static class ComponentStates
{
    public const string Up = "up";
    public const string Down = "down";
    public const string Unknown = "unknown";
}

/// <summary>Current state of every component dot on the System diagram, plus the live chips.</summary>
public sealed class SystemState(EventHub hub)
{
    private readonly ConcurrentDictionary<string, string> _components =
        new(SystemComponents.All.ToDictionary(c => c, _ => ComponentStates.Unknown));

    public string Backpressure { get; private set; } = "unknown";
    public bool SlowdownOn { get; private set; }
    public int SlowdownLatencyMs { get; private set; }
    public string? JobId { get; private set; }
    public int TaskManagers { get; private set; }
    public bool KafkaConnected { get; private set; }

    /// <summary>Level source of a job submitted with an explicit source; null means the mode of the level settings file.</summary>
    public string? ControlSource { get; private set; }

    /// <summary>The source in force: an explicitly submitted one, else the level settings file's mode.</summary>
    public string EffectiveControlSource(string scenarioSource) => ControlSource ?? scenarioSource;

    public bool IsScheduled(string scenarioSource) =>
        string.Equals(EffectiveControlSource(scenarioSource), "scheduled", StringComparison.OrdinalIgnoreCase);

    public IReadOnlyDictionary<string, string> Snapshot => new Dictionary<string, string>(_components);

    public void SetComponent(string name, string state)
    {
        var old = _components.GetValueOrDefault(name);
        _components[name] = state;
        if (old != state)
        {
            hub.Publish("component", new { component = name, state });
        }
    }

    /// <summary>Returns true when the value changed from a known state to the other known state.</summary>
    public bool SetBackpressure(string value)
    {
        var old = Backpressure;
        Backpressure = value;
        if (old != value)
        {
            hub.Publish("backpressure", new { backpressure = value });
        }
        return old is "low" or "high" && value is "low" or "high" && old != value;
    }

    public void SetSlowdown(bool on, int latencyMs)
    {
        var changed = SlowdownOn != on || SlowdownLatencyMs != latencyMs;
        SlowdownOn = on;
        SlowdownLatencyMs = latencyMs;
        if (changed)
        {
            hub.Publish("component", new { component = "slowdown", state = on ? "on" : "off" });
        }
    }

    public void SetJob(string? jobId, int taskManagers)
    {
        JobId = jobId;
        TaskManagers = taskManagers;
    }

    public void SetControlSource(string? source)
    {
        ControlSource = source;
        hub.Publish("component", new { component = "controlSource", state = source });
    }

    public void SetKafka(bool connected)
    {
        KafkaConnected = connected;
        SetComponent(SystemComponents.Kafka, connected ? ComponentStates.Up : ComponentStates.Down);
    }

    public void Reset()
    {
        foreach (var c in SystemComponents.All)
        {
            SetComponent(c, ComponentStates.Unknown);
        }
        Backpressure = "unknown";
        hub.Publish("backpressure", new { backpressure = "unknown" });
        // the reset submits the job with the scenario file's source
        SetControlSource(null);
    }
}
