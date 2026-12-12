using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
using Demo.Web.Live;
using Microsoft.Extensions.Options;

namespace Demo.Web.Settings;

/// <summary>The two thresholds of one signal: at or above ToSummary the level drops to SUMMARY, at or above ToNone to NONE.</summary>
public sealed record ThresholdPair(double ToSummary, double ToNone);

/// <summary>One step of the schedule: from this many minutes after the job start, this level.</summary>
public sealed record LevelStep(int AtMin, string Level);

/// <summary>
/// The zone block of the file (contract 9.2): how many zones may sit at the detailed level at once and the
/// anomaly rule's own numbers. The job reads them as <c>level.zones.maxDetailed</c> and <c>water.rule.*</c>.
/// </summary>
public sealed record ZoneSettings(
    int MaxDetailed,
    int DropPct,
    int FlowRisePct,
    int MinSensorsDropped,
    int SensorDeviationPct,
    int ConsecutiveWindows,
    int CleanWindows)
{
    /// <summary>The values the show is tuned for: 5 zones, 15, 30, 3, 20, 2 and 3.</summary>
    public static ZoneSettings Default { get; } = new(5, 15, 30, 3, 20, 2, 3);

    /// <summary>Error codes <c>zones.&lt;field&gt;</c>, empty when every field is inside its limits (zones 1–60, percents 1–100, counts and windows 1–10).</summary>
    public IReadOnlyList<string> Validate()
    {
        var errors = new List<string>();
        Check(MaxDetailed, 1, 60, "maxDetailed", errors);
        Check(DropPct, 1, 100, "dropPct", errors);
        Check(FlowRisePct, 1, 100, "flowRisePct", errors);
        Check(SensorDeviationPct, 1, 100, "sensorDeviationPct", errors);
        Check(MinSensorsDropped, 1, 10, "minSensorsDropped", errors);
        Check(ConsecutiveWindows, 1, 10, "consecutiveWindows", errors);
        Check(CleanWindows, 1, 10, "cleanWindows", errors);
        return errors;
    }

    private static void Check(int value, int min, int max, string field, List<string> errors)
    {
        if (value < min || value > max)
        {
            errors.Add("zones." + field);
        }
    }
}

/// <summary>
/// The operator's level settings, kept in config/level-settings.json. Submit-Job.ps1 turns them into the
/// controller keys of the job (control.*); the Overview draws the thresholds from the same file. The
/// controller reads its keys only at the job start, so a change here takes effect with the next submission.
/// </summary>
public sealed record LevelSettings(
    string Mode,
    ThresholdPair Backpressure,
    ThresholdPair Cpu,
    ThresholdPair Heap,
    IReadOnlyList<LevelStep> Schedule,
    int PollSeconds,
    int EscalatePolls,
    int CooldownPolls,
    ZoneSettings Zones)
{
    public const string ModeBackpressure = "backpressure";
    public const string ModeCpu = "cpu";
    public const string ModeScheduled = "scheduled";
    public static readonly string[] Modes = [ModeBackpressure, ModeCpu, ModeScheduled];

    /// <summary>The values the stand is tuned for: backpressure, 0.30 and 0.80 (adapted for the demonstration, not the published 0.30 and 0.50), poll 5 s, 2 and 3.</summary>
    public static LevelSettings Default { get; } = new(
        ModeBackpressure,
        new ThresholdPair(0.30, 0.80),
        new ThresholdPair(0.60, 0.75),
        new ThresholdPair(0.60, 0.75),
        [new LevelStep(0, Levels.Detailed)],
        5, 2, 3,
        ZoneSettings.Default);

    /// <summary>
    /// Error codes, empty when the settings can be submitted. The job checks only part of this (0–1, the
    /// summary threshold below the none threshold, a non-empty schedule); the rest are the form's limits.
    /// </summary>
    public IReadOnlyList<string> Validate()
    {
        var errors = new List<string>();
        if (!Modes.Contains(Mode))
        {
            errors.Add("mode");
        }
        CheckPair(Backpressure, "backpressure", errors);
        CheckPair(Cpu, "cpu", errors);
        CheckPair(Heap, "heap", errors);
        if (Schedule.Count == 0)
        {
            errors.Add("schedule.empty");
        }
        else
        {
            if (Schedule.Count > 5)
            {
                errors.Add("schedule.tooLong");
            }
            if (Schedule[0].AtMin != 0)
            {
                errors.Add("schedule.firstNotZero");
            }
            for (var i = 1; i < Schedule.Count; i++)
            {
                if (Schedule[i].AtMin <= Schedule[i - 1].AtMin)
                {
                    errors.Add("schedule.notIncreasing");
                    break;
                }
            }
            if (Schedule.Any(s => s.Level is not (Levels.Detailed or Levels.Summary or Levels.None)))
            {
                errors.Add("schedule.level");
            }
        }
        if (PollSeconds is < 1 or > 60)
        {
            errors.Add("pollSeconds");
        }
        if (EscalatePolls is < 1 or > 10)
        {
            errors.Add("escalatePolls");
        }
        if (CooldownPolls is < 1 or > 20)
        {
            errors.Add("cooldownPolls");
        }
        errors.AddRange(Zones.Validate());
        return errors;
    }

    private static void CheckPair(ThresholdPair p, string name, List<string> errors)
    {
        if (p.ToSummary is < 0 or > 1 || p.ToNone is < 0 or > 1 || double.IsNaN(p.ToSummary) || double.IsNaN(p.ToNone))
        {
            errors.Add(name + ".range");
        }
        else if (p.ToSummary >= p.ToNone)
        {
            errors.Add(name + ".order");
        }
    }

    /// <summary>The thresholds the controller compares the signal with in the given mode; null for the schedule.</summary>
    public ThresholdPair? ThresholdsFor(string mode) => mode switch
    {
        ModeBackpressure => Backpressure,
        ModeCpu => Cpu,
        _ => null
    };

    /// <summary>The job's schedule key: "0s:DETAILED,180s:SUMMARY".</summary>
    public string ScheduleKey() =>
        string.Join(",", Schedule.Select(s => (s.AtMin * 60).ToString(CultureInfo.InvariantCulture) + "s:" + s.Level));

    /// <summary>The controller keys Submit-Job.ps1 passes to the job, in the same spelling.</summary>
    public IReadOnlyDictionary<string, string> JobKeys()
    {
        static string D(double v) => v.ToString("0.0##", CultureInfo.InvariantCulture);
        static string I(int v) => v.ToString(CultureInfo.InvariantCulture);
        return new Dictionary<string, string>
        {
            ["control.source.type"] = Mode,
            ["control.backpressure.toSummary"] = D(Backpressure.ToSummary),
            ["control.backpressure.toNone"] = D(Backpressure.ToNone),
            ["control.cpu.toSummary"] = D(Cpu.ToSummary),
            ["control.cpu.toNone"] = D(Cpu.ToNone),
            ["control.heap.toSummary"] = D(Heap.ToSummary),
            ["control.heap.toNone"] = D(Heap.ToNone),
            ["control.schedule"] = ScheduleKey(),
            ["control.poll.ms"] = I(PollSeconds * 1000),
            ["control.escalate.polls"] = I(EscalatePolls),
            ["control.cooldown.polls"] = I(CooldownPolls),
            ["level.zones.maxDetailed"] = I(Zones.MaxDetailed),
            ["water.rule.dropPct"] = I(Zones.DropPct),
            ["water.rule.flowRisePct"] = I(Zones.FlowRisePct),
            ["water.rule.minSensorsDropped"] = I(Zones.MinSensorsDropped),
            ["water.rule.sensorDeviationPct"] = I(Zones.SensorDeviationPct),
            ["water.rule.consecutiveWindows"] = I(Zones.ConsecutiveWindows),
            ["water.rule.cleanWindows"] = I(Zones.CleanWindows)
        };
    }
}

/// <summary>The settings a running job was submitted with, read back from its run parameters (the inverse of <see cref="LevelSettings.JobKeys"/>).</summary>
public static class LevelSettingsJobKeys
{
    /// <summary>
    /// The settings in <paramref name="keys"/>, each key that is missing or does not parse taking the value of
    /// <paramref name="fallback"/>; null when the keys hold no level key at all or give settings the form would reject.
    /// </summary>
    public static LevelSettings? From(IReadOnlyDictionary<string, string> keys, LevelSettings fallback)
    {
        if (!keys.ContainsKey("control.source.type"))
        {
            return null;
        }
        string Str(string key, string d) => keys.TryGetValue(key, out var v) && !string.IsNullOrWhiteSpace(v) ? v.Trim() : d;
        double Dbl(string key, double d) =>
            keys.TryGetValue(key, out var v) && double.TryParse(v, NumberStyles.Float, CultureInfo.InvariantCulture, out var x) ? x : d;
        int Int(string key, int d) =>
            keys.TryGetValue(key, out var v) && int.TryParse(v, NumberStyles.Integer, CultureInfo.InvariantCulture, out var x) ? x : d;
        ThresholdPair Pair(string signal, ThresholdPair d) =>
            new(Dbl($"control.{signal}.toSummary", d.ToSummary), Dbl($"control.{signal}.toNone", d.ToNone));

        var z = fallback.Zones;
        var pollMs = Int("control.poll.ms", fallback.PollSeconds * 1000);
        var s = new LevelSettings(
            Str("control.source.type", fallback.Mode).ToLowerInvariant(),
            Pair("backpressure", fallback.Backpressure),
            Pair("cpu", fallback.Cpu),
            Pair("heap", fallback.Heap),
            keys.TryGetValue("control.schedule", out var sched) && Schedule(sched) is { } steps ? steps : fallback.Schedule,
            pollMs / 1000,
            Int("control.escalate.polls", fallback.EscalatePolls),
            Int("control.cooldown.polls", fallback.CooldownPolls),
            new ZoneSettings(
                Int("level.zones.maxDetailed", z.MaxDetailed),
                Int("water.rule.dropPct", z.DropPct),
                Int("water.rule.flowRisePct", z.FlowRisePct),
                Int("water.rule.minSensorsDropped", z.MinSensorsDropped),
                Int("water.rule.sensorDeviationPct", z.SensorDeviationPct),
                Int("water.rule.consecutiveWindows", z.ConsecutiveWindows),
                Int("water.rule.cleanWindows", z.CleanWindows)));
        return s.Validate().Count == 0 ? s : null;
    }

    /// <summary>The schedule key "0s:DETAILED,180s:SUMMARY" as steps in whole minutes; null when a step does not parse.</summary>
    internal static IReadOnlyList<LevelStep>? Schedule(string key)
    {
        var steps = new List<LevelStep>();
        foreach (var part in key.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            var i = part.IndexOf(':');
            if (i < 2 || part[i - 1] != 's'
                || !int.TryParse(part.AsSpan(0, i - 1), NumberStyles.Integer, CultureInfo.InvariantCulture, out var sec) || sec < 0)
            {
                return null;
            }
            steps.Add(new LevelStep(sec / 60, part[(i + 1)..].Trim().ToUpperInvariant()));
        }
        return steps.Count == 0 ? null : steps;
    }

    /// <summary>True when the two settings give the same job keys.</summary>
    public static bool Same(LevelSettings a, LevelSettings b)
    {
        var ka = a.JobKeys();
        var kb = b.JobKeys();
        return ka.Count == kb.Count && ka.All(kv => kb.TryGetValue(kv.Key, out var v) && v == kv.Value);
    }
}

/// <summary>The file as read: the settings (the defaults when the file is missing or invalid), whether it was found, and why it was rejected.</summary>
public sealed record LevelSettingsRead(LevelSettings Settings, bool Found, IReadOnlyList<string> Errors)
{
    public bool Valid => Errors.Count == 0;
}

public static class LevelSettingsFile
{
    private static readonly JsonSerializerOptions Json = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        ReadCommentHandling = JsonCommentHandling.Skip,
        AllowTrailingCommas = true,
        NumberHandling = JsonNumberHandling.Strict
    };

    /// <summary>Reads and checks the file. A missing field takes its default; a missing, unreadable or invalid file gives the defaults and the reason.</summary>
    public static LevelSettingsRead Load(string path)
    {
        if (!File.Exists(path))
        {
            return new LevelSettingsRead(LevelSettings.Default, false, []);
        }
        try
        {
            return Parse(File.ReadAllText(path));
        }
        catch (IOException)
        {
            return new LevelSettingsRead(LevelSettings.Default, true, ["file"]);
        }
    }

    public static LevelSettingsRead Parse(string json)
    {
        Dto? dto;
        try
        {
            dto = JsonSerializer.Deserialize<Dto>(json, Json);
        }
        catch (JsonException)
        {
            return new LevelSettingsRead(LevelSettings.Default, true, ["json"]);
        }
        if (dto is null)
        {
            return new LevelSettingsRead(LevelSettings.Default, true, ["json"]);
        }
        var d = LevelSettings.Default;
        var s = new LevelSettings(
            dto.Mode ?? d.Mode,
            Pair(dto.Backpressure, d.Backpressure),
            Pair(dto.Cpu, d.Cpu),
            Pair(dto.Heap, d.Heap),
            dto.Schedule?.Select(x => new LevelStep(x.AtMin ?? -1, (x.Level ?? "").ToUpperInvariant())).ToList() ?? d.Schedule,
            dto.PollSeconds ?? d.PollSeconds,
            dto.EscalatePolls ?? d.EscalatePolls,
            dto.CooldownPolls ?? d.CooldownPolls,
            Zones(dto.Zones, d.Zones));
        var errors = s.Validate();
        return errors.Count == 0
            ? new LevelSettingsRead(s, true, [])
            : new LevelSettingsRead(LevelSettings.Default, true, errors);
    }

    /// <summary>
    /// The file text in the committed layout: one line per threshold pair and per schedule step, two decimals, the
    /// zone block one field per line. Fields the settings do not know, at the top level and in the zone block, are
    /// taken over from <paramref name="existing"/> (the file as it is now), so a hand edit survives Apply.
    /// </summary>
    public static string Serialize(LevelSettings s, string? existing = null)
    {
        static string D(double v) => v.ToString("0.00", CultureInfo.InvariantCulture);
        static string I(int v) => v.ToString(CultureInfo.InvariantCulture);
        static string P(ThresholdPair p) => $"{{ \"toSummary\": {D(p.ToSummary)}, \"toNone\": {D(p.ToNone)} }}";
        var (topExtra, zoneExtra) = UnknownFields(existing);
        var steps = string.Join(",\n", s.Schedule.Select(x =>
            $"    {{ \"atMin\": {I(x.AtMin)}, \"level\": {JsonSerializer.Serialize(x.Level)} }}"));
        var z = s.Zones;
        var zoneLines = new List<string>
        {
            $"    \"maxDetailed\": {I(z.MaxDetailed)}",
            $"    \"dropPct\": {I(z.DropPct)}",
            $"    \"flowRisePct\": {I(z.FlowRisePct)}",
            $"    \"minSensorsDropped\": {I(z.MinSensorsDropped)}",
            $"    \"sensorDeviationPct\": {I(z.SensorDeviationPct)}",
            $"    \"consecutiveWindows\": {I(z.ConsecutiveWindows)}",
            $"    \"cleanWindows\": {I(z.CleanWindows)}"
        };
        zoneLines.AddRange(zoneExtra.Select(kv => $"    {JsonSerializer.Serialize(kv.Key)}: {kv.Value}"));
        var tail = string.Concat(topExtra.Select(kv => $",\n  {JsonSerializer.Serialize(kv.Key)}: {kv.Value}"));
        return "{\n"
            + $"  \"mode\": {JsonSerializer.Serialize(s.Mode)},\n"
            + $"  \"backpressure\": {P(s.Backpressure)},\n"
            + $"  \"cpu\": {P(s.Cpu)},\n"
            + $"  \"heap\": {P(s.Heap)},\n"
            + "  \"schedule\": [\n" + steps + "\n  ],\n"
            + $"  \"pollSeconds\": {I(s.PollSeconds)},\n"
            + $"  \"escalatePolls\": {I(s.EscalatePolls)},\n"
            + $"  \"cooldownPolls\": {I(s.CooldownPolls)},\n"
            + "  \"zones\": {\n" + string.Join(",\n", zoneLines) + "\n  }"
            + tail + "\n"
            + "}\n";
    }

    private static readonly HashSet<string> KnownTop = new(StringComparer.OrdinalIgnoreCase)
    {
        "mode", "backpressure", "cpu", "heap", "schedule", "pollSeconds", "escalatePolls", "cooldownPolls", "zones"
    };

    private static readonly HashSet<string> KnownZone = new(StringComparer.OrdinalIgnoreCase)
    {
        "maxDetailed", "dropPct", "flowRisePct", "minSensorsDropped", "sensorDeviationPct", "consecutiveWindows", "cleanWindows"
    };

    /// <summary>The fields of the file text that the settings do not hold, as name and compact JSON, in file order; nothing for a missing or unreadable file.</summary>
    private static (List<KeyValuePair<string, string>> Top, List<KeyValuePair<string, string>> Zone) UnknownFields(string? existing)
    {
        List<KeyValuePair<string, string>> top = [];
        List<KeyValuePair<string, string>> zone = [];
        if (string.IsNullOrWhiteSpace(existing))
        {
            return (top, zone);
        }
        try
        {
            using var doc = JsonDocument.Parse(existing, new JsonDocumentOptions { CommentHandling = JsonCommentHandling.Skip, AllowTrailingCommas = true });
            if (doc.RootElement.ValueKind != JsonValueKind.Object)
            {
                return (top, zone);
            }
            foreach (var p in doc.RootElement.EnumerateObject())
            {
                if (!KnownTop.Contains(p.Name))
                {
                    top.Add(new(p.Name, p.Value.GetRawText()));
                }
                else if (p.Name.Equals("zones", StringComparison.OrdinalIgnoreCase) && p.Value.ValueKind == JsonValueKind.Object)
                {
                    zone.AddRange(p.Value.EnumerateObject().Where(z => !KnownZone.Contains(z.Name)).Select(z => new KeyValuePair<string, string>(z.Name, z.Value.GetRawText())));
                }
            }
        }
        catch (JsonException)
        {
        }
        return (top, zone);
    }

    private static ThresholdPair Pair(PairDto? p, ThresholdPair d) => new(p?.ToSummary ?? d.ToSummary, p?.ToNone ?? d.ToNone);

    private static ZoneSettings Zones(ZonesDto? z, ZoneSettings d) => new(
        z?.MaxDetailed ?? d.MaxDetailed,
        z?.DropPct ?? d.DropPct,
        z?.FlowRisePct ?? d.FlowRisePct,
        z?.MinSensorsDropped ?? d.MinSensorsDropped,
        z?.SensorDeviationPct ?? d.SensorDeviationPct,
        z?.ConsecutiveWindows ?? d.ConsecutiveWindows,
        z?.CleanWindows ?? d.CleanWindows);

    private sealed record Dto(string? Mode, PairDto? Backpressure, PairDto? Cpu, PairDto? Heap, List<StepDto>? Schedule, int? PollSeconds, int? EscalatePolls, int? CooldownPolls, ZonesDto? Zones);

    private sealed record ZonesDto(int? MaxDetailed, int? DropPct, int? FlowRisePct, int? MinSensorsDropped, int? SensorDeviationPct, int? ConsecutiveWindows, int? CleanWindows);

    private sealed record PairDto(double? ToSummary, double? ToNone);

    private sealed record StepDto(int? AtMin, string? Level);
}

/// <summary>
/// Reads config/level-settings.json on every call (it is small and changes only on submission). The settings in
/// force are the running job's own when the status poller has read them from Flink (a job submitted with -Set
/// overrides runs with other values than the file), else the file's.
/// </summary>
public sealed class LevelSettingsStore(IOptions<DemoOptions> options, ILogger<LevelSettingsStore>? log = null)
{
    private readonly DemoOptions _o = options.Value;
    private bool _warned;
    private volatile IReadOnlyDictionary<string, string>? _runningKeys;

    public string Path => _o.ResolvePath(_o.LevelSettingsFile);

    public LevelSettingsRead Read()
    {
        var r = LevelSettingsFile.Load(Path);
        if (!r.Valid && !_warned)
        {
            _warned = true;
            log?.LogWarning("level settings file {File} rejected ({Errors}); defaults are shown", Path, string.Join(", ", r.Errors));
        }
        return r;
    }

    /// <summary>The settings in force: the running job's when known, else the file's.</summary>
    public LevelSettings Current
    {
        get
        {
            var file = Read().Settings;
            return Running(file) ?? file;
        }
    }

    /// <summary>The settings of the file, whatever the running job was submitted with.</summary>
    public LevelSettings FromFile => Read().Settings;

    /// <summary>The running job's settings, null while no job runs or its parameters are not known.</summary>
    public LevelSettings? RunningSettings => Running(Read().Settings);

    /// <summary>True when a job runs with other level settings than the file holds.</summary>
    public bool RunningDiffersFromFile
    {
        get
        {
            var file = Read().Settings;
            return Running(file) is { } running && !LevelSettingsJobKeys.Same(running, file);
        }
    }

    /// <summary>The run parameters of the running job (null: no job runs, or a new submission whose parameters are not read yet).</summary>
    public void SetRunning(IReadOnlyDictionary<string, string>? keys) => _runningKeys = keys;

    private LevelSettings? Running(LevelSettings file) =>
        _runningKeys is { } keys ? LevelSettingsJobKeys.From(keys, file) : null;

    /// <summary>Writes the settings (checked by the caller) through a temporary file, so a reader never sees half a file.</summary>
    public async Task WriteAsync(LevelSettings settings, CancellationToken ct)
    {
        var dir = System.IO.Path.GetDirectoryName(Path);
        if (!string.IsNullOrEmpty(dir))
        {
            Directory.CreateDirectory(dir);
        }
        var temp = Path + ".tmp";
        var existing = File.Exists(Path) ? await File.ReadAllTextAsync(Path, ct) : null;
        await File.WriteAllTextAsync(temp, LevelSettingsFile.Serialize(settings, existing), ct);
        File.Move(temp, Path, overwrite: true);
        _warned = false;
    }
}
