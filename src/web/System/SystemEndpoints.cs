using System.Text.Json;
using Demo.Web.Live;
using Demo.Web.Scenario;
using Demo.Web.Settings;
using Microsoft.Extensions.Options;

namespace Demo.Web.SystemView;

public sealed record PolicyStage(string Id, string From, string To, string? Age);

public sealed record PolicyView(bool Found, bool Placeholder, IReadOnlyList<PolicyStage> Stages, string? AggregateInterval, JsonElement? Raw);

public static class SystemEndpoints
{
    public static void Map(WebApplication app)
    {
        var g = app.MapGroup("/api/system");

        g.MapGet("/status", (SystemState state, LevelLog levelLog, ScenarioConfig scenario, LevelSettingsStore settings, IOptions<DemoOptions> options) =>
        {
            var s = scenario.Load();
            return Results.Ok(new
            {
                components = state.Snapshot,
                level = levelLog.Current,
                backpressure = state.Backpressure,
                scheduled = state.IsScheduled(settings.Current.Mode),
                jobId = state.JobId,
                taskManagers = state.TaskManagers,
                multiNode = state.TaskManagers > 1,
                slowdown = new { on = state.SlowdownOn, latencyMs = state.SlowdownLatencyMs },
                grafanaUrl = string.IsNullOrWhiteSpace(options.Value.GrafanaUrl) ? null : options.Value.GrafanaUrl,
                scenarioFileFound = s.FileFound,
                scenarioFromFile = s.FromFile
            });
        });

        g.MapGet("/timeline", (Timeline timeline) => Results.Ok(timeline.Events));

        // the Overview chart's data: the mode in force, the thresholds the running job uses (else the file's) and the
        // last 10 minutes of the controller's inputs as monitoring saw them
        g.MapGet("/signal", async (SignalHistory signal, Infrastructure.IPrometheusClient prom, LevelSettingsStore settings, SystemState state, IOptions<DemoOptions> options, CancellationToken ct) =>
        {
            await signal.FillAsync(prom, options.Value, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), ct);
            var s = settings.Current;
            return Results.Ok(new
            {
                mode = state.EffectiveControlSource(s.Mode),
                backpressure = s.Backpressure,
                cpu = s.Cpu,
                heap = s.Heap,
                points = signal.Points
            });
        });

        g.MapGet("/policy", (IOptions<DemoOptions> options) => Results.Ok(LoadPolicy(options.Value.ResolvePath(options.Value.PolicyFile))));
    }

    /// <summary>
    /// Reads config/aging-policy.json (the R2 bucket of the aging step; no page edits it). The reader accepts a
    /// "stages" array of {id, from, to, age} or top-level keys named r1, r2, r3 holding an age; the R2
    /// bucket is "aggregateInterval" (the older name "snapshotInterval" still reads). Without the
    /// file the view shows the study's defaults 1d, 2d, 3d marked as placeholders.
    /// </summary>
    internal static PolicyView LoadPolicy(string path)
    {
        var defaults = new List<PolicyStage>
        {
            new("R1", "DETAILED", "SUMMARY", "1d"),
            new("R2", "SUMMARY", "AGGREGATE", "2d"),
            new("R3", "AGGREGATE", "TOMBSTONE", "3d")
        };
        if (!File.Exists(path))
        {
            return new PolicyView(false, true, defaults, null, null);
        }
        try
        {
            using var doc = JsonDocument.Parse(File.ReadAllText(path));
            var root = doc.RootElement.Clone();
            return new PolicyView(true, false, ParseStages(root, defaults), FindString(root, "aggregateInterval", "snapshotInterval", "snapshot_interval", "r2Interval"), root);
        }
        // a root or a stage that is not an object throws InvalidOperationException; a locked file throws IOException
        catch (Exception ex) when (ex is JsonException or InvalidOperationException or IOException or UnauthorizedAccessException)
        {
            return new PolicyView(true, true, defaults, null, null);
        }
    }

    internal static IReadOnlyList<PolicyStage> ParseStages(JsonElement root, IReadOnlyList<PolicyStage> defaults)
    {
        if (root.TryGetProperty("stages", out var arr) && arr.ValueKind == JsonValueKind.Array)
        {
            var list = new List<PolicyStage>();
            var i = 0;
            foreach (var st in arr.EnumerateArray())
            {
                var d = i < defaults.Count ? defaults[i] : new PolicyStage($"R{i + 1}", "", "", null);
                list.Add(new PolicyStage(
                    Str(st, "id") ?? d.Id,
                    Str(st, "from") ?? d.From,
                    Str(st, "to") ?? Str(st, "target") ?? d.To,
                    Str(st, "age") ?? Str(st, "minIndexAge") ?? Str(st, "min_index_age") ?? d.Age));
                i++;
            }
            if (list.Count > 0)
            {
                return list;
            }
        }
        var byKey = new List<PolicyStage>();
        foreach (var d in defaults)
        {
            var age = FindString(root, d.Id, d.Id.ToLowerInvariant(), d.Id + "Age", d.Id.ToLowerInvariant() + "_age");
            byKey.Add(age is null ? d : d with { Age = age });
        }
        return byKey;
    }

    private static string? Str(JsonElement e, string name)
    {
        if (!e.TryGetProperty(name, out var v))
        {
            return null;
        }
        return v.ValueKind switch
        {
            JsonValueKind.String => v.GetString(),
            JsonValueKind.Number => v.GetRawText(),
            _ => null
        };
    }

    private static string? FindString(JsonElement root, params string[] names)
    {
        foreach (var n in names)
        {
            var v = Str(root, n);
            if (v is not null)
            {
                return v;
            }
            if (root.TryGetProperty(n, out var obj) && obj.ValueKind == JsonValueKind.Object)
            {
                var inner = Str(obj, "age") ?? Str(obj, "minIndexAge") ?? Str(obj, "min_index_age");
                if (inner is not null)
                {
                    return inner;
                }
            }
        }
        return null;
    }
}
