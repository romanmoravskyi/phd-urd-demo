using System.Globalization;
using System.Text.Json;

namespace PhD.ProvAging.LoadDriver.Water;

/// <summary>
/// One event of a scenario, at a time from the scenario start t0. The numbers come from the scenario file
/// (contract 9.3), never from code. <c>burst</c> and <c>sensor-fault</c> start an effect, <c>burst-fixed</c> and
/// <c>sensor-replaced</c> end it.
/// </summary>
public sealed record ScenarioEvent(
    TimeSpan At,
    string Type,
    string? Zone = null,
    string? Section = null,
    string? Device = null,
    double SectionDropPercent = 0,
    double ZoneDropMinPercent = 0,
    double ZoneDropMaxPercent = 0,
    double FlowRisePercent = 0,
    double ShiftPercent = 0);

/// <summary>A scenario with its includes expanded: the events in time order.</summary>
public sealed record ScenarioDefinition(string Name, IReadOnlyList<ScenarioEvent> Events)
{
    /// <summary>The time of the last event: after it nothing changes any more.</summary>
    public TimeSpan Duration => Events.Count == 0 ? TimeSpan.Zero : Events[^1].At;
}

/// <summary>
/// The <c>scenarios</c> block of the scenario file (contract 9.3). Each scenario is a list of events
/// <c>{at:"m:ss", type, ...}</c> or <c>{include, shift}</c>; an include copies the events of another scenario,
/// moved later by the shift. Any other event type, unknown field, bad time or unknown include is an error.
/// </summary>
public sealed class ScenarioFile
{
    public const string Burst = "burst";
    public const string BurstFixed = "burst-fixed";
    public const string SensorFault = "sensor-fault";
    public const string SensorReplaced = "sensor-replaced";

    private static readonly Dictionary<string, string[]> Fields = new()
    {
        [Burst] =
        [
            "zone", "section", "sectionDropPercent", "zoneDropMinPercent", "zoneDropMaxPercent", "flowRisePercent"
        ],
        [BurstFixed] = ["zone"],
        [SensorFault] = ["device", "shiftPercent"],
        [SensorReplaced] = ["device"],
    };

    private readonly Dictionary<string, JsonElement> _raw;
    private readonly Dictionary<string, ScenarioDefinition> _resolved = [];

    private ScenarioFile(Dictionary<string, JsonElement> raw)
    {
        _raw = raw;
        foreach (var name in raw.Keys)
        {
            Resolve(name, []);
        }
    }

    public IReadOnlyCollection<string> Names => _resolved.Keys;

    public ScenarioDefinition Get(string name) =>
        _resolved.TryGetValue(name, out var definition)
            ? definition
            : throw new ArgumentException($"Unknown scenario '{name}'.");

    public bool Contains(string name) => _resolved.ContainsKey(name);

    public static ScenarioFile Parse(string json)
    {
        using var doc = JsonDocument.Parse(json);
        if (!doc.RootElement.TryGetProperty("scenarios", out var block) || block.ValueKind != JsonValueKind.Object)
        {
            throw new ArgumentException("The scenario file has no 'scenarios' block.");
        }
        var raw = new Dictionary<string, JsonElement>();
        foreach (var property in block.EnumerateObject())
        {
            raw[property.Name] = property.Value.Clone();
        }
        return new ScenarioFile(raw);
    }

    /// <summary>Reads "m:ss" (minutes of any length, seconds 00 to 59).</summary>
    public static TimeSpan ParseTime(string text, string what)
    {
        var parts = text.Split(':');
        if (parts.Length != 2
            || !int.TryParse(parts[0], NumberStyles.None, CultureInfo.InvariantCulture, out var minutes)
            || parts[1].Length != 2
            || !int.TryParse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture, out var seconds)
            || seconds > 59)
        {
            throw new ArgumentException($"{what}: '{text}' is not a time m:ss.");
        }
        return new TimeSpan(0, minutes, seconds);
    }

    private ScenarioDefinition Resolve(string name, List<string> path)
    {
        if (_resolved.TryGetValue(name, out var done))
        {
            return done;
        }
        if (!_raw.TryGetValue(name, out var list))
        {
            throw new ArgumentException($"Scenario '{string.Join("' > '", path)}' includes the unknown scenario '{name}'.");
        }
        if (path.Contains(name))
        {
            throw new ArgumentException($"Scenarios include each other in a loop: {string.Join(" > ", path)} > {name}.");
        }
        if (list.ValueKind != JsonValueKind.Array)
        {
            throw new ArgumentException($"Scenario '{name}' is not a list of events.");
        }
        path.Add(name);
        var events = new List<ScenarioEvent>();
        var index = 0;
        foreach (var item in list.EnumerateArray())
        {
            var where = $"Scenario '{name}', event {++index}";
            if (item.ValueKind != JsonValueKind.Object)
            {
                throw new ArgumentException($"{where} is not an object.");
            }
            if (item.TryGetProperty("include", out var include))
            {
                events.AddRange(Include(item, include, where, path));
            }
            else
            {
                events.Add(ParseEvent(item, where));
            }
        }
        path.RemoveAt(path.Count - 1);
        var definition = new ScenarioDefinition(name, [.. events.OrderBy(e => e.At)]);
        _resolved[name] = definition;
        return definition;
    }

    private IEnumerable<ScenarioEvent> Include(JsonElement item, JsonElement include, string where, List<string> path)
    {
        foreach (var property in item.EnumerateObject())
        {
            if (property.Name is not ("include" or "shift"))
            {
                throw new ArgumentException($"{where}: unknown field '{property.Name}' of an include.");
            }
        }
        var target = include.ValueKind == JsonValueKind.String
            ? include.GetString()!
            : throw new ArgumentException($"{where}: 'include' is not a name.");
        var shift = item.TryGetProperty("shift", out var shiftText) && shiftText.ValueKind == JsonValueKind.String
            ? ParseTime(shiftText.GetString()!, $"{where}, shift")
            : TimeSpan.Zero;
        return Resolve(target, path).Events.Select(e => e with { At = e.At + shift });
    }

    private static ScenarioEvent ParseEvent(JsonElement item, string where)
    {
        if (!item.TryGetProperty("type", out var typeElement) || typeElement.ValueKind != JsonValueKind.String)
        {
            throw new ArgumentException($"{where}: no 'type'.");
        }
        var type = typeElement.GetString()!;
        if (!Fields.TryGetValue(type, out var allowed))
        {
            throw new ArgumentException($"{where}: unknown event type '{type}'.");
        }
        if (!item.TryGetProperty("at", out var atElement) || atElement.ValueKind != JsonValueKind.String)
        {
            throw new ArgumentException($"{where}: no 'at'.");
        }
        foreach (var property in item.EnumerateObject())
        {
            if (property.Name is not ("at" or "type") && !allowed.Contains(property.Name))
            {
                throw new ArgumentException($"{where}: field '{property.Name}' does not belong to '{type}'.");
            }
        }
        foreach (var field in allowed)
        {
            if (!item.TryGetProperty(field, out _))
            {
                throw new ArgumentException($"{where}: '{type}' needs '{field}'.");
            }
        }
        if (type == Burst
            && !System.Text.RegularExpressions.Regex.IsMatch(Text(item, "section") ?? "", @"^\d{3}-[1-3]$"))
        {
            throw new ArgumentException($"{where}: 'section' is not like 017-2.");
        }
        if (type == Burst && !(Text(item, "section") ?? "").StartsWith((Text(item, "zone") ?? "?") + "-", StringComparison.Ordinal))
        {
            throw new ArgumentException($"{where}: the section is not in the zone.");
        }
        return new ScenarioEvent(
            ParseTime(atElement.GetString()!, $"{where}, at"),
            type,
            Zone: Text(item, "zone"),
            Section: Text(item, "section"),
            Device: Text(item, "device"),
            SectionDropPercent: Number(item, "sectionDropPercent", where),
            ZoneDropMinPercent: Number(item, "zoneDropMinPercent", where),
            ZoneDropMaxPercent: Number(item, "zoneDropMaxPercent", where),
            FlowRisePercent: Number(item, "flowRisePercent", where),
            ShiftPercent: Number(item, "shiftPercent", where));
    }

    private static string? Text(JsonElement item, string field) =>
        item.TryGetProperty(field, out var value) && value.ValueKind == JsonValueKind.String ? value.GetString() : null;

    private static double Number(JsonElement item, string field, string where)
    {
        if (!item.TryGetProperty(field, out var value))
        {
            return 0;
        }
        return value.ValueKind == JsonValueKind.Number
            ? value.GetDouble()
            : throw new ArgumentException($"{where}: '{field}' is not a number.");
    }
}
