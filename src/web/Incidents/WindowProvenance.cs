using System.Text.Json;
using System.Text.Json.Serialization;
using Demo.Web.Infrastructure;
using Demo.Web.Live;
using Demo.Web.Storage;
using Microsoft.Extensions.Options;

namespace Demo.Web.Incidents;

/// <summary>The codes of the answer a window gives (contract 5.8).</summary>
public static class WindowAnswers
{
    public const string Detailed = "detailed";
    public const string Context = "context";
    public const string Summary = "summary";
    public const string None = "none";
    public const string Pending = "pending";

    /// <summary>The window was detailed, but its episode has left the detailed index: aged or deleted. Final, not pending.</summary>
    public const string Moved = "moved";
}

/// <summary>One reading of a device inside a detailed window: the raw value, the correction and what the check decided (documents 7.1).</summary>
public sealed record WindowReading(
    long? Timestamp,
    double? RawValue,
    string? RawUnit,
    double? Factor,
    double? ConvertedValue,
    double? CalibrationOffset,
    double? Value,
    string? Flag,
    string? ExcludedReason,
    int? RegistryVersion);

/// <summary>One device document of a detailed window; <see cref="Flags"/> counts the readings by flag.</summary>
public sealed record WindowDevice(
    string DeviceId,
    string? TypeId,
    string? Kind,
    string? Unit,
    int? ReadingCount,
    int? UsedCount,
    double? Avg,
    double? Min,
    double? Max,
    IReadOnlyDictionary<string, int> Flags,
    int? RegistryVersion,
    IReadOnlyList<WindowReading> Readings);

/// <summary>The zone document of a context window (documents 7.3); the nested parts are passed on as stored.</summary>
public sealed record WindowContext(
    int? TupleCount,
    JsonElement? Devices,
    JsonElement? RegistryVersions,
    JsonElement? FlagCounts,
    JsonElement? Window,
    JsonElement? Rule,
    bool? Suppressed);

/// <summary>The zone document of a summary window (documents 7.4).</summary>
public sealed record WindowSummary(int? TupleCount, double? ZoneMean, double? InletFlow);

/// <summary>One summary record of a window after the first aging step: the totals of one device.</summary>
public sealed record SummaryRecord(string DeviceId, int? ReadingCount, double? MinValue, double? MaxValue, long? MinTime, long? MaxTime);

/// <summary>One aggregated record after the second step: the totals of one device over a time bucket.</summary>
public sealed record AggregateRecord(string DeviceId, long? BucketStart, long? BucketEnd, int? WindowCount, long? ReadingCountTotal, double? MinValue, double? MaxValue);

/// <summary>The audit record of a deleted episode (the deletion record in provenance-tombstones).</summary>
public sealed record AuditRecord(
    long? DeletedAt,
    string? DeletedBy,
    string? StageAtDelete,
    int? Docs,
    long? FirstWindowStart,
    long? LastWindowEnd,
    string? ClosedBy,
    string? CloseReason,
    IReadOnlyList<string> LadderPath);

/// <summary>
/// The answer of one window (contract 8): what the storage holds for it at the level the window had. The level is
/// null only while the window has no result yet (answer pending).
/// </summary>
public sealed record WindowProvenanceAnswer(
    string ZoneId,
    long WindowStart,
    long WindowEnd,
    string Answer,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? Index,
    string? Level,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] IReadOnlyList<WindowDevice>? Devices,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] WindowContext? Context,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] WindowSummary? Summary,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? Stage = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] IReadOnlyList<SummaryRecord>? SummaryRecords = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] IReadOnlyList<AggregateRecord>? AggregateRecords = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] AuditRecord? Audit = null);

/// <summary>
/// The answer of a window of an incident's zone at any level. The level of the window always comes from its result
/// in zone-windows.aggregated (documents 7.5); the answer comes from where that level keeps its documents: the episode
/// index (detailed), provenance-summary-* (context, summary), nowhere (none).
/// </summary>
public sealed class WindowProvenance(IOpenSearchClient os, IncidentStore incidents, IOptions<DemoOptions> options)
{
    private const int DeviceSize = 200;

    private readonly DemoOptions _o = options.Value;

    /// <summary>The answer for the window that starts at <paramref name="windowStart"/>; null when the incident does not exist.</summary>
    public async Task<WindowProvenanceAnswer?> AnswerAsync(string incidentId, long windowStart, CancellationToken ct)
    {
        if (await incidents.GetAsync(incidentId, ct) is not { } incident)
        {
            return null;
        }
        var zoneId = IncidentStore.Str(incident, "zoneId") ?? "";
        var result = await WindowResultAsync(zoneId, windowStart, ct);
        var windowEnd = IncidentStore.Long(result, "windowEnd") ?? windowStart + _o.WindowSeconds * 1000L;
        var level = IncidentStore.Str(result, "level");
        var runId = IncidentStore.Str(result, "runId");
        WindowProvenanceAnswer Make(string answer, string? index = null, IReadOnlyList<WindowDevice>? devices = null, WindowContext? context = null, WindowSummary? summary = null, string? stage = null) =>
            new(zoneId, windowStart, windowEnd, answer, index, level, devices, context, summary, stage);

        switch (level)
        {
            case Levels.None:
                return Make(WindowAnswers.None);
            case Levels.Detailed:
                {
                    var (index, docs) = await DeviceDocsAsync(incident, zoneId, windowStart, windowEnd, runId, ct);
                    if (docs.Count > 0)
                    {
                        return Make(WindowAnswers.Detailed, index, docs);
                    }
                    var own = EpisodeOf(incident, windowStart, windowEnd);
                    if (await MovedStageAsync(own, ct) is { } stage)
                    {
                        return await WithRecordsAsync(Make(WindowAnswers.Moved, stage: stage), own, ct);
                    }
                    if (!IsClosed(incident) || own is not null)
                    {
                        return Make(WindowAnswers.Pending);
                    }
                    // a closed incident lists all its episodes: a detailed window none of them covers was collected
                    // for another incident of the zone, so this incident holds no records of it; once that episode has
                    // aged or been deleted, the window names the stage like a window of the incident's own episode
                    var other = await ZoneEpisodeAsync(zoneId, windowStart, windowEnd, ct);
                    return await MovedStageAsync(other, ct) is { } otherStage
                        ? await WithRecordsAsync(Make(WindowAnswers.Moved, stage: otherStage), other, ct)
                        : Make(WindowAnswers.None);
                }
            case Levels.Context:
                {
                    var doc = await ZoneDocAsync(Levels.Context, zoneId, windowEnd, runId, ct);
                    return doc is null ? Make(WindowAnswers.Pending) : Make(WindowAnswers.Context, context: ToContext(doc.Value));
                }
            case Levels.Summary:
                {
                    var doc = await ZoneDocAsync(Levels.Summary, zoneId, windowEnd, runId, ct);
                    return doc is null ? Make(WindowAnswers.Pending) : Make(WindowAnswers.Summary, summary: ToSummary(doc.Value));
                }
            default:
                return Make(WindowAnswers.Pending);
        }
    }

    /// <summary>The result of the window in zone-windows.aggregated; an undefined element when there is none yet.</summary>
    private async Task<JsonElement> WindowResultAsync(string zoneId, long windowStart, CancellationToken ct)
    {
        var body = new { size = 1, query = new { @bool = new { filter = new object[] { Term("zoneId", zoneId), Term("windowStart", windowStart) } } } };
        var found = await os.SearchAsync(_o.ZoneWindowsIndex, body, ct);
        return found is { Hits.Count: > 0 } ? found.Hits[0].Source : default;
    }

    /// <summary>
    /// The device documents of the window: first in the index of the episode of the incident that covers it, then, for a
    /// window the incident document does not list yet (the episode is still open), in every episode index.
    /// </summary>
    private async Task<(string? Index, IReadOnlyList<WindowDevice> Docs)> DeviceDocsAsync(
        JsonElement incident, string zoneId, long windowStart, long windowEnd, string? runId, CancellationToken ct)
    {
        var filters = new List<object> { Term("docKind", "device"), Term("zoneId", zoneId), Term("windowEnd", windowEnd) };
        if (runId is not null)
        {
            filters.Add(Term("runId", runId));
        }
        var targets = new List<(string Index, object Body)>();
        if (EpisodeIndex(incident, windowStart, windowEnd) is { } named)
        {
            targets.Add((named, new { size = DeviceSize, query = new { @bool = new { filter = filters } } }));
        }
        // every episode index, but only the documents of this incident: a window of the zone collected for an earlier
        // incident (the one before the opening of this one) lives in that incident's episode and is not this one's answer
        var own = new List<object>(filters) { Term("incidentId", IncidentStore.Str(incident, "incidentId") ?? "") };
        targets.Add((_o.DetailedPattern, new { size = DeviceSize, query = new { @bool = new { filter = own } } }));
        foreach (var (target, body) in targets)
        {
            var found = await os.SearchAsync(target, body, ct);
            if (found is { Hits.Count: > 0 })
            {
                var devices = found.Hits
                    .Select(h => ToDevice(h.Source))
                    .OrderBy(d => d.DeviceId, StringComparer.Ordinal)
                    .ToList();
                return (found.Hits[0].Index, devices);
            }
        }
        return (null, []);
    }

    /// <summary>
    /// Where the episode of a detailed window with no device documents lives now: deleted (a deletion record with the
    /// episode key), totals per device or summarised (an aged index of the episode); null while it is still detailed.
    /// </summary>
    private async Task<string?> MovedStageAsync(JsonElement? episode, CancellationToken ct)
    {
        if (episode is not { } e || EpisodeKey(e) is not { } key)
        {
            return null;
        }
        var ids = new { size = 1, query = new { ids = new { values = new[] { key } } } };
        if (await os.SearchAsync(_o.TombstonesIndex, ids, ct) is { Hits.Count: > 0 })
        {
            return EpisodeStages.Deleted;
        }
        var any = new { size = 1, query = new { match_all = new { } } };
        // while a step runs both indices exist and the new one is not complete: the window stays on the earlier stage
        if (await os.SearchAsync(EpisodeCatalog.AgedSummaryPrefix + key, any, ct) is { Hits.Count: > 0 })
        {
            return EpisodeStages.Summary;
        }
        if (await os.SearchAsync(EpisodeCatalog.AgedAggregatePrefix + key, any, ct) is { Hits.Count: > 0 })
        {
            return EpisodeStages.Aggregate;
        }
        return null;
    }

    /// <summary>What storage still returns for the window of a moved episode: the summary records, the aggregated records or the audit record.</summary>
    private async Task<WindowProvenanceAnswer> WithRecordsAsync(WindowProvenanceAnswer answer, JsonElement? episode, CancellationToken ct)
    {
        if (episode is not { } e || EpisodeKey(e) is not { } key)
        {
            return answer;
        }
        var seq = (int?)IncidentStore.Long(e, "episodeSeq") ?? EpisodeSeq(key);
        return answer.Stage switch
        {
            EpisodeStages.Summary when seq is { } n => answer with { SummaryRecords = await SummaryRecordsAsync(key, answer.ZoneId, n, answer.WindowStart, ct) },
            EpisodeStages.Aggregate when seq is { } n => answer with { AggregateRecords = await AggregateRecordsAsync(key, answer.ZoneId, n, answer.WindowStart, ct) },
            EpisodeStages.Deleted => answer with { Audit = await AuditRecordAsync(key, ct) },
            _ => answer
        };
    }

    /// <summary>The episode sequence from the key <c>z017-0001</c>, for an episode the incident lists without it.</summary>
    private static int? EpisodeSeq(string key) =>
        key.LastIndexOf('-') is var i and > 0 && int.TryParse(key[(i + 1)..], System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out var n) ? n : null;

    /// <summary>The summary records of the window: one per device, in the aged-summary index of the episode.</summary>
    private async Task<IReadOnlyList<SummaryRecord>> SummaryRecordsAsync(string key, string zoneId, int seq, long windowStart, CancellationToken ct)
    {
        var body = new { size = DeviceSize, query = new { @bool = new { filter = new object[] { Term("zoneId", zoneId), Term("episodeSeq", seq), Term("windowStart", windowStart) } } } };
        var found = await os.SearchAsync(EpisodeCatalog.AgedSummaryPrefix + key, body, ct);
        return (found?.Hits ?? [])
            .Select(h => new SummaryRecord(
                IncidentStore.Str(h.Source, "deviceId") ?? "", (int?)IncidentStore.Long(h.Source, "readingCount"),
                Dbl(h.Source, "minReadingValue"), Dbl(h.Source, "maxReadingValue"),
                IncidentStore.Long(h.Source, "minReadingTimestamp"), IncidentStore.Long(h.Source, "maxReadingTimestamp")))
            .OrderBy(r => r.DeviceId, StringComparer.Ordinal)
            .ToList();
    }

    /// <summary>The aggregated records of the time bucket that covers the window: one per device.</summary>
    private async Task<IReadOnlyList<AggregateRecord>> AggregateRecordsAsync(string key, string zoneId, int seq, long windowStart, CancellationToken ct)
    {
        // both bounds in the query: an episode holds many buckets per device, so a filter after the search could lose the covering one
        var starts = new { range = new Dictionary<string, object> { ["bucketStart"] = new { lte = windowStart } } };
        var ends = new { range = new Dictionary<string, object> { ["bucketEnd"] = new { gt = windowStart } } };
        var body = new { size = DeviceSize, query = new { @bool = new { filter = new object[] { Term("zoneId", zoneId), Term("episodeSeq", seq), starts, ends } } } };
        var found = await os.SearchAsync(EpisodeCatalog.AgedAggregatePrefix + key, body, ct);
        return (found?.Hits ?? [])
            .Select(h => new AggregateRecord(
                IncidentStore.Str(h.Source, "deviceId") ?? "", IncidentStore.Long(h.Source, "bucketStart"), IncidentStore.Long(h.Source, "bucketEnd"),
                (int?)IncidentStore.Long(h.Source, "windowCount"), IncidentStore.Long(h.Source, "readingCountTotal"),
                Dbl(h.Source, "minReadingValue"), Dbl(h.Source, "maxReadingValue")))
            .OrderBy(r => r.DeviceId, StringComparer.Ordinal)
            .ToList();
    }

    /// <summary>The audit record of the deleted episode: the deletion record whose id is the episode key.</summary>
    private async Task<AuditRecord?> AuditRecordAsync(string key, CancellationToken ct)
    {
        var found = await os.SearchAsync(_o.TombstonesIndex, new { size = 1, query = new { ids = new { values = new[] { key } } } }, ct);
        if (found is not { Hits.Count: > 0 })
        {
            return null;
        }
        var d = found.Hits[0].Source;
        var path = d.TryGetProperty("ladderPath", out var lp) && lp.ValueKind == JsonValueKind.Array
            ? lp.EnumerateArray().Select(x => x.ToString()).ToList()
            : [];
        return new AuditRecord(
            IncidentStore.Long(d, "deletedAt"), IncidentStore.Str(d, "deletedBy"), IncidentStore.Str(d, "stageAtDelete"), (int?)IncidentStore.Long(d, "docs"),
            IncidentStore.Long(d, "firstWindowStart"), IncidentStore.Long(d, "lastWindowEnd"), IncidentStore.Str(d, "closedBy"), IncidentStore.Str(d, "closeReason"), path);
    }

    /// <summary>The episode of any incident of the zone whose span covers the window; null when none does.</summary>
    private async Task<JsonElement?> ZoneEpisodeAsync(string zoneId, long windowStart, long windowEnd, CancellationToken ct)
    {
        var found = await os.SearchAsync(_o.IncidentsIndex, new { size = IncidentStore.MaxLimit, query = new { term = new { zoneId } } }, ct);
        return found?.Hits.Select(h => EpisodeOf(h.Source, windowStart, windowEnd)).FirstOrDefault(e => e is not null);
    }

    private static bool IsClosed(JsonElement incident) => IncidentStore.Str(incident, "status") == IncidentStatuses.Closed;

    /// <summary>The episode key (<c>z017-0001</c>) as the incident lists it, or from the episode's index name.</summary>
    private static string? EpisodeKey(JsonElement episode) =>
        IncidentStore.Str(episode, "episodeKey") ?? (IncidentStore.Str(episode, "index") is { } ix ? EpisodeCatalog.Parse(ix)?.EpisodeKey : null);

    /// <summary>The index of the episode of the incident whose span covers the window (an open episode has no end yet).</summary>
    private static string? EpisodeIndex(JsonElement incident, long windowStart, long windowEnd) =>
        EpisodeOf(incident, windowStart, windowEnd) is { } e ? IncidentStore.Str(e, "index") : null;

    /// <summary>The episode of the incident whose span covers the window (an open episode has no end yet).</summary>
    private static JsonElement? EpisodeOf(JsonElement incident, long windowStart, long windowEnd)
    {
        if (incident.ValueKind != JsonValueKind.Object || !incident.TryGetProperty("episodes", out var episodes) || episodes.ValueKind != JsonValueKind.Array)
        {
            return null;
        }
        foreach (var e in episodes.EnumerateArray())
        {
            var started = IncidentStore.Long(e, "startedAt");
            var ended = IncidentStore.Long(e, "endedAt");
            if ((started is null || windowEnd > started) && (ended is null || windowStart < ended))
            {
                return e;
            }
        }
        return null;
    }

    private async Task<JsonElement?> ZoneDocAsync(string level, string zoneId, long windowEnd, string? runId, CancellationToken ct)
    {
        var filters = new List<object> { Term("level", level), Term("zoneId", zoneId), Term("windowEnd", windowEnd) };
        if (runId is not null)
        {
            filters.Add(Term("runId", runId));
        }
        var found = await os.SearchAsync(_o.SummaryPattern, new { size = 1, query = new { @bool = new { filter = filters } } }, ct);
        return found is { Hits.Count: > 0 } ? found.Hits[0].Source : null;
    }

    private static WindowDevice ToDevice(JsonElement d)
    {
        var readings = new List<WindowReading>();
        if (Child(d, "provenance") is { } prov && Child(prov, "readings") is { ValueKind: JsonValueKind.Array } arr)
        {
            readings.AddRange(arr.EnumerateArray().Select(r => new WindowReading(
                IncidentStore.Long(r, "timestamp") ?? Iso(r, "timestamp"),
                Dbl(r, "rawValue"), IncidentStore.Str(r, "rawUnit"), Dbl(r, "factor"), Dbl(r, "convertedValue"),
                Dbl(r, "calibrationOffset"), Dbl(r, "value"), IncidentStore.Str(r, "flag"), IncidentStore.Str(r, "excludedReason"),
                (int?)IncidentStore.Long(r, "registryVersion"))));
        }
        var flags = readings.Where(r => r.Flag is not null).GroupBy(r => r.Flag!, StringComparer.Ordinal).ToDictionary(g => g.Key, g => g.Count(), StringComparer.Ordinal);
        int? version = null;
        if (Child(d, "registryVersions") is { ValueKind: JsonValueKind.Array } versions)
        {
            var all = versions.EnumerateArray().Select(v => IncidentStore.Long(v, "version")).Where(v => v is not null).ToList();
            version = all.Count == 0 ? null : (int)all.Max()!.Value;
        }
        version ??= readings.Select(r => r.RegistryVersion).Where(v => v is not null).DefaultIfEmpty(null).Max();
        return new WindowDevice(
            IncidentStore.Str(d, "deviceId") ?? "", IncidentStore.Str(d, "typeId"), IncidentStore.Str(d, "kind"), IncidentStore.Str(d, "unit"),
            (int?)IncidentStore.Long(d, "readingCount"), (int?)IncidentStore.Long(d, "usedCount"),
            Dbl(d, "avg"), Dbl(d, "min"), Dbl(d, "max"), flags, version, readings);
    }

    private static WindowContext ToContext(JsonElement d) => new(
        (int?)IncidentStore.Long(d, "tupleCount"), Child(d, "devices"), Child(d, "registryVersions"), Child(d, "flagCounts"),
        Child(d, "window"), Child(d, "rule"),
        d.TryGetProperty("suppressed", out var s) && s.ValueKind is JsonValueKind.True or JsonValueKind.False ? s.GetBoolean() : null);

    private static WindowSummary ToSummary(JsonElement d)
    {
        var s = Child(d, "summary");
        return new WindowSummary((int?)IncidentStore.Long(d, "tupleCount"), s is { } x ? Dbl(x, "zoneMean") : null, s is { } y ? Dbl(y, "inletFlow") : null);
    }

    private static JsonElement? Child(JsonElement e, string name) =>
        e.ValueKind == JsonValueKind.Object && e.TryGetProperty(name, out var v) && v.ValueKind is not (JsonValueKind.Null or JsonValueKind.Undefined) ? v.Clone() : null;

    private static double? Dbl(JsonElement e, string name) =>
        e.ValueKind == JsonValueKind.Object && e.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.Number ? v.GetDouble() : null;

    /// <summary>A reading time stored as an ISO date (the template maps it as a date) in milliseconds.</summary>
    private static long? Iso(JsonElement e, string name) =>
        IncidentStore.Str(e, name) is { } s && DateTimeOffset.TryParse(s, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.AssumeUniversal, out var t)
            ? t.ToUnixTimeMilliseconds()
            : null;

    private static object Term(string field, object value) => new { term = new Dictionary<string, object> { [field] = value } };
}
