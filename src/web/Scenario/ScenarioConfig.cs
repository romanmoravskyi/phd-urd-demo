using System.Text.Json;
using Demo.Web.Settings;
using Microsoft.Extensions.Options;

namespace Demo.Web.Scenario;

/// <summary>
/// The scenario values the web app uses: the two Toxiproxy delays and the control source. Read from scenarios/water-incident.json (DemoOptions.ScenarioFile) on every call; any key the file lacks falls
/// back to the placeholders in appsettings.json, and FromFile tells the page which ones came from the
/// file. The control source is the mode of config/level-settings.json (the scenario no longer has a
/// level block; an old file's level.source still wins).
/// </summary>
public sealed record ScenarioValues(
    int SlowdownLatencyMs,
    int SevereSlowdownLatencyMs,
    string ControlSource,
    IReadOnlyList<string> FromFile,
    bool FileFound);

public sealed class ScenarioConfig(IOptions<DemoOptions> options)
{
    private readonly DemoOptions _o = options.Value;

    public ScenarioValues Load()
    {
        var p = WithLevelMode(_o.Placeholders, LevelSettingsFile.Load(_o.ResolvePath(_o.LevelSettingsFile)).Settings.Mode);
        var path = _o.ResolvePath(_o.ScenarioFile);
        if (!File.Exists(path))
        {
            return new ScenarioValues(p.SlowdownLatencyMs, p.SevereSlowdownLatencyMs, p.ControlSource, [], false);
        }
        try
        {
            using var doc = JsonDocument.Parse(File.ReadAllText(path));
            return Parse(doc.RootElement, p);
        }
        catch (JsonException)
        {
            return new ScenarioValues(p.SlowdownLatencyMs, p.SevereSlowdownLatencyMs, p.ControlSource, [], false);
        }
    }

    private static PlaceholderOptions WithLevelMode(PlaceholderOptions p, string mode) => new()
    {
        SlowdownLatencyMs = p.SlowdownLatencyMs,
        SevereSlowdownLatencyMs = p.SevereSlowdownLatencyMs,
        ControlSource = mode
    };

    /// <summary>
    /// Keys as scenarios/water-incident.json spells them: slowdown.normal.latencyMs,
    /// slowdown.severe.latencyMs; level.source only in older files.
    /// </summary>
    internal static ScenarioValues Parse(JsonElement root, PlaceholderOptions p)
    {
        var fromFile = new List<string>();
        var slow = ReadInt(root, ["slowdown.normal.latencyMs", "slowdownLatencyMs"], p.SlowdownLatencyMs, fromFile, "slowdownLatencyMs");
        var severe = ReadInt(root, ["slowdown.severe.latencyMs", "severeSlowdownLatencyMs"], p.SevereSlowdownLatencyMs, fromFile, "severeSlowdownLatencyMs");
        var control = ReadString(root, ["level.source", "controlSource"], p.ControlSource, fromFile, "controlSource");
        return new ScenarioValues(slow, severe, control, fromFile, true);
    }

    /// <summary>Looks up dotted paths in order; the first present, non-null value wins.</summary>
    private static JsonElement? Find(JsonElement root, string[] paths)
    {
        foreach (var path in paths)
        {
            var node = root;
            var found = true;
            foreach (var part in path.Split('.'))
            {
                if (node.ValueKind == JsonValueKind.Object && node.TryGetProperty(part, out var next) && next.ValueKind != JsonValueKind.Null)
                {
                    node = next;
                }
                else
                {
                    found = false;
                    break;
                }
            }
            if (found)
            {
                return node;
            }
        }
        return null;
    }

    private static string ReadString(JsonElement root, string[] keys, string fallback, List<string> fromFile, string name)
    {
        var v = Find(root, keys);
        if (v is { ValueKind: JsonValueKind.String })
        {
            fromFile.Add(name);
            return v.Value.GetString() ?? fallback;
        }
        return fallback;
    }

    private static int ReadInt(JsonElement root, string[] keys, int fallback, List<string> fromFile, string name)
    {
        var v = Find(root, keys);
        if (v is { ValueKind: JsonValueKind.Number } && v.Value.TryGetInt32(out var i))
        {
            fromFile.Add(name);
            return i;
        }
        return fallback;
    }
}
