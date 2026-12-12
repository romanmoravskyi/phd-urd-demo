using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using Demo.Web.Infrastructure;
using Demo.Web.Live;
using Demo.Web.SystemView;
using Microsoft.Extensions.Options;

namespace Demo.Web.Storage;

/// <summary>
/// One episode moved by a step: from which index to which, or the error that left it where it was. DocsBefore and
/// ZoneDocs are set by step D1 only: the records of the episode before the step and the zone-level records it does not
/// carry over.
/// </summary>
public sealed record AgingItem(string EpisodeKey, string From, string To, string FromStage, string ToStage, bool Ok, long Dropped, string? Error, long DocsBefore = 0, long ZoneDocs = 0);

/// <summary>The outcome of one press of «Виконати наступний крок зараз».</summary>
public sealed record AgingResult(long FinishedAt, double Seconds, IReadOnlyList<AgingItem> Items, IReadOnlyList<string> AlreadyDeleted);

public sealed record AgingProgress(int Done, int Total);

/// <summary>
/// «Виконати наступний крок зараз»: every closed episode of a zone moves one stage down the ladder, all in
/// parallel, with the operators of the provenance-aging study (bodies in deploy/opensearch/aging, grouped by
/// zone, episode and device): detailed to summary (R1 transform, then the integer fill, then DELETE of the
/// source), summary to totals per device (R2 transform with the bucket of the policy, then bucketEnd), totals
/// to a deletion record (contract 7.8, _id the episode key, so a repeat overwrites it; the record first, then a
/// direct DELETE, no ISM). The episode _meta (contract 6.3) goes along into each new index. One step at a time;
/// the state is in memory and pages hear it through the event hub.
/// The steps follow the history build script this replaces (see NOTICE).
/// </summary>
public sealed class AgingRunner(IOpenSearchAdmin os, EpisodeCatalog catalog, EventHub hub, IOptions<DemoOptions> options, ILogger<AgingRunner> log)
{
    public const string AgingDir = "deploy/opensearch/aging";
    public const string TransformPrefix = "demo-aging-";
    // the groups of contract 3.7: zone, episode and device (R1 adds the window, R2 the time bucket); a document without a device (the zone documents) falls out of the transform
    private const string ZoneEpisode = """{"zoneId":{"terms":{"field":"zoneId"}}},{"episodeSeq":{"terms":{"field":"episodeSeq"}}}""";
    private const string Window = """{"windowStart":{"terms":{"field":"windowStart"}}}""";
    private const string DeviceMissing = """{"deviceId":{"terms":{"field":"deviceId","missing_bucket":true}}}""";
    private const string DevicePlain = """{"deviceId":{"terms":{"field":"deviceId"}}}""";

    private readonly DemoOptions _o = options.Value;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private int _done;
    private int _clears;

    public bool Running { get; private set; }
    public AgingProgress Progress { get; private set; } = new(0, 0);
    public AgingResult? Last { get; private set; }

    /// <summary>
    /// Forgets the last result and the progress after a stand reset; open cards redraw on the "aging" event. A step that
    /// runs through the reset keeps its progress and leaves no result line, since it reports on the storage before it.
    /// </summary>
    public void Clear()
    {
        Interlocked.Increment(ref _clears);
        Last = null;
        if (!Running)
        {
            Interlocked.Exchange(ref _done, 0);
            Progress = new AgingProgress(0, 0);
        }
        hub.Publish("aging", Progress);
    }

    public TimeSpan PollInterval { get; set; } = TimeSpan.FromSeconds(2);
    public TimeSpan TransformTimeout { get; set; } = TimeSpan.FromMinutes(10);

    /// <summary>Runs one step; null when a step is already running (a second press starts nothing).</summary>
    public async Task<AgingResult?> StepAsync(CancellationToken ct)
    {
        if (!await _gate.WaitAsync(0, ct))
        {
            return null;
        }
        var sw = Stopwatch.StartNew();
        var clears = Volatile.Read(ref _clears);
        AgingResult? result = null;
        try
        {
            Running = true;
            catalog.AgingBusy = true;
            var rows = (await catalog.ListAsync(null, ct)).Rows;
            var work = rows.Where(r => r.Stage is EpisodeStages.Detailed or EpisodeStages.Summary or EpisodeStages.Aggregate).ToList();
            var gone = rows.Where(r => r.Stage == EpisodeStages.Deleted).Select(r => r.EpisodeKey).OrderBy(k => k, StringComparer.Ordinal).ToList();
            _done = 0;
            Progress = new AgingProgress(0, work.Count);
            hub.Publish("aging", Progress);
            var interval = AggregateInterval();
            var items = await Task.WhenAll(work.Select(r => MoveAsync(r, interval, ct)));
            result = new AgingResult(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), Math.Round(sw.Elapsed.TotalSeconds, 1),
                items.OrderByDescending(i => i.EpisodeKey, StringComparer.Ordinal).ToList(), gone);
            if (Volatile.Read(ref _clears) == clears)
            {
                Last = result;
            }
            log.LogInformation("aging step: {Moved} moved, {Failed} failed in {Seconds} s", items.Count(i => i.Ok), items.Count(i => !i.Ok), result.Seconds);
            // the groups a transform dropped (no shared block) go to the log; the zone-level records of D1 also reach the pages
            foreach (var i in items.Where(i => i.Dropped > 0))
            {
                log.LogInformation("aging step: {Episode} {From} -> {To}: {Dropped} groups without a shared block dropped", i.EpisodeKey, i.From, i.To, i.Dropped);
            }
            return result;
        }
        finally
        {
            Running = false;
            catalog.AgingBusy = false;
            _gate.Release();
            // the final event also carries a failed step's end (null result), so no page waits on a spinner
            hub.Publish("aging", (object?)result ?? new AgingProgress(Progress.Total, Progress.Total));
        }
    }

    private async Task<AgingItem> MoveAsync(EpisodeRow row, TimeSpan interval, CancellationToken ct)
    {
        var gen = row.EpisodeKey;
        AgingItem item;
        try
        {
            item = row.Stage switch
            {
                EpisodeStages.Detailed => await SummariseAsync(row, gen, ct),
                EpisodeStages.Summary => await AggregateAsync(row, gen, interval, ct),
                _ => await TombstoneAsync(row, ct)
            };
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or TimeoutException or InvalidOperationException or JsonException)
        {
            log.LogWarning("aging step failed on {Index}: {Error}", row.Index, ex.Message);
            item = new AgingItem(row.EpisodeKey, row.Index, row.Index, row.Stage, row.Stage, false, 0, ex.Message);
        }
        Progress = new AgingProgress(Interlocked.Increment(ref _done), Progress.Total);
        hub.Publish("aging", Progress);
        return item;
    }

    /// <summary>R1: detailed to one summary document per device and window of an episode of a zone.</summary>
    private async Task<AgingItem> SummariseAsync(EpisodeRow row, string gen, CancellationToken ct)
    {
        var target = EpisodeCatalog.AgedSummaryPrefix + gen;
        var withMissing = await GroupCountAsync(row.Index, $"[{ZoneEpisode},{DeviceMissing},{Window}]", ct);
        var withoutMissing = await GroupCountAsync(row.Index, $"[{ZoneEpisode},{DevicePlain},{Window}]", ct);
        var dropped = await TransformAsync("r1-" + gen, row, target, "target-index.aged-summary.json", "transform.r1-summary.json", null, withMissing, withoutMissing, ct);
        await FillAsync(target, Body("update.r1-counts.json"), ct);
        // the records of the episode before the step and the zone-level ones it does not carry over, so the count adds up on screen
        var before = await CountAsync(row.Index, ct);
        var zoneDocs = Math.Max(0, before - await CountAsync(target, ct));
        await SetMetaAsync(target, new JsonObject { [EpisodeCatalog.DocsBeforeD1] = before, [EpisodeCatalog.ZoneDocsNotCarried] = zoneDocs }, ct);
        await os.DeleteIndexAsync(row.Index, ct);
        return new AgingItem(row.EpisodeKey, row.Index, target, row.Stage, EpisodeStages.Summary, true, dropped, null, before, zoneDocs);
    }

    /// <summary>Adds fields to the _meta of an index, keeping the rest (the mapping update replaces the whole _meta).</summary>
    private async Task SetMetaAsync(string index, JsonObject add, CancellationToken ct)
    {
        var meta = (await os.MetaAsync(index, ct)).TryGetValue(index, out var m) && JsonNode.Parse(m.GetRawText()) is JsonObject o ? o : [];
        foreach (var (name, value) in add)
        {
            meta[name] = value?.DeepClone();
        }
        await os.PutAsync($"/{index}/_mapping", new JsonObject { ["_meta"] = meta }.ToJsonString(), ct);
    }

    /// <summary>R2: summary to totals per device of the episode and time bucket of the policy.</summary>
    private async Task<AgingItem> AggregateAsync(EpisodeRow row, string gen, TimeSpan interval, CancellationToken ct)
    {
        var target = EpisodeCatalog.AgedAggregatePrefix + gen;
        var seconds = (long)interval.TotalSeconds;
        var hist = """{"bucketStart":{"date_histogram":{"field":"windowStart","fixed_interval":"__S__s"}}}""".Replace("__S__", seconds.ToString(CultureInfo.InvariantCulture), StringComparison.Ordinal);
        var withMissing = await GroupCountAsync(row.Index, $"[{ZoneEpisode},{DeviceMissing},{hist}]", ct);
        var withoutMissing = await GroupCountAsync(row.Index, $"[{ZoneEpisode},{DevicePlain},{hist}]", ct);
        var dropped = await TransformAsync("r2-" + gen, row, target, "target-index.aged-aggregate.json", "transform.r2-aggregate.json", $"{seconds}s", withMissing, withoutMissing, ct);
        var fill = JsonNode.Parse(Body("update.r2-bucket-end.json"))!;
        fill["script"]!["params"]!["intervalMs"] = (long)interval.TotalMilliseconds;
        await FillAsync(target, fill.ToJsonString(), ct);
        await os.DeleteIndexAsync(row.Index, ct);
        return new AgingItem(row.EpisodeKey, row.Index, target, row.Stage, EpisodeStages.Aggregate, true, dropped, null);
    }

    /// <summary>
    /// R3: the deletion record (contract 7.8, deletedBy AGING) first, then one direct DELETE. The record's _id is the episode
    /// key, so a repeat after a failed DELETE writes the same record again.
    /// </summary>
    private async Task<AgingItem> TombstoneAsync(EpisodeRow row, CancellationToken ct)
    {
        var tombstones = catalog.TombstonesIndex;
        if (await os.GetAsync("/" + tombstones, ct) is null)
        {
            await os.PutAsync("/" + tombstones, Body("index.provenance-tombstones.json"), ct);
        }
        var agg = await os.PostAsync($"/{row.Index}/_search",
            """{"size":0,"aggs":{"first":{"min":{"field":"firstWindowStart"}},"last":{"max":{"field":"lastWindowEnd"}}}}""", ct)
            ?? throw new InvalidOperationException($"{row.Index} not found");
        long? Value(string name) => agg.TryGetProperty("aggregations", out var a) && a.TryGetProperty(name, out var v)
            && v.TryGetProperty("value", out var x) && x.ValueKind == JsonValueKind.Number ? (long)x.GetDouble() : null;
        var record = new JsonObject
        {
            ["sourceIndex"] = row.Index,
            ["episodeKey"] = row.EpisodeKey,
            ["zoneId"] = row.ZoneId,
            ["episodeSeq"] = row.EpisodeSeq,
            ["incidentId"] = row.IncidentId,
            ["closedBy"] = row.ClosedBy,
            ["closedByLevel"] = row.ClosedByLevel,
            ["closeReason"] = row.CloseReason,
            ["firstWindowStart"] = Value("first") ?? row.FirstWindowStart,
            ["lastWindowEnd"] = Value("last") ?? row.LastWindowEnd,
            ["docs"] = row.Docs,
            ["deletedBy"] = "AGING",
            ["stageAtDelete"] = row.Stage,
            ["deletedAt"] = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            ["ladderPath"] = new JsonArray("DETAILED", "SUMMARY", "AGGREGATE", "NONE")
        };
        await os.PostAsync($"/{tombstones}/_doc/{row.EpisodeKey}?refresh=true", record.ToJsonString(), ct);
        await os.DeleteIndexAsync(row.Index, ct);
        return new AgingItem(row.EpisodeKey, row.Index, tombstones, row.Stage, EpisodeStages.Deleted, true, 0, null);
    }

    /// <summary>
    /// A one-shot transform into a fresh target that carries the episode _meta, then the count check of the
    /// history build: the output must hold the group count with a bucket for a missing device
    /// or the count without it (those groups were dropped; the number is returned). On any failure the target
    /// is removed and the source stays, so the row stays on its stage.
    /// </summary>
    private async Task<long> TransformAsync(string id, EpisodeRow row, string target, string targetFile, string transformFile, string? fixedInterval,
        long withMissing, long withoutMissing, CancellationToken ct)
    {
        var transformId = TransformPrefix + id;
        try
        {
            await os.DeleteIndexAsync(target, ct);
            var targetBody = JsonNode.Parse(Body(targetFile))!;
            targetBody["mappings"]!["_meta"] = await EpisodeMetaAsync(row, targetBody["mappings"]!["_meta"] as JsonObject ?? [], ct);
            await os.PutAsync("/" + target, targetBody.ToJsonString(), ct);

            var transform = JsonNode.Parse(Body(transformFile).Replace("__SOURCE_INDEX__", row.Index, StringComparison.Ordinal).Replace("__TARGET_INDEX__", target, StringComparison.Ordinal))!;
            if (fixedInterval is not null)
            {
                foreach (var g in transform["transform"]!["groups"]!.AsArray())
                {
                    if (g?["date_histogram"] is JsonObject h)
                    {
                        h["fixed_interval"] = fixedInterval;
                    }
                }
            }
            // the schedule is anchored to the minute grid from the epoch (start_time 0), so a first run could fall almost a
            // minute away: start the grid 57 s ago and the first run comes about 3 s from now
            if (transform["transform"]!["schedule"]?["interval"] is JsonObject schedule)
            {
                schedule["start_time"] = DateTimeOffset.UtcNow.AddSeconds(-57).ToUnixTimeMilliseconds();
            }
            await RemoveTransformAsync(transformId, ct);
            await PutTransformAsync(transformId, transform.ToJsonString(), ct);
            await WaitFinishedAsync(transformId, ct);

            await os.PostAsync($"/{target}/_refresh", null, ct);
            var n = await CountAsync(target, ct);
            if (n == withMissing)
            {
                return 0;
            }
            if (n == withoutMissing)
            {
                return withMissing - withoutMissing;
            }
            throw new InvalidOperationException($"{target}: {n} documents, predicted {withMissing} (or {withoutMissing} without a device)");
        }
        catch
        {
            await os.DeleteIndexAsync(target, CancellationToken.None);
            throw;
        }
        finally
        {
            await RemoveTransformAsync(transformId, CancellationToken.None);
        }
    }

    /// <summary>
    /// The _meta of a new index: the description of the target file, then every field of the source index's _meta
    /// (contract 6.3, so jobCount, storeCount and sealedAt go along), then the fields the catalog row knows.
    /// </summary>
    private async Task<JsonObject> EpisodeMetaAsync(EpisodeRow row, JsonObject meta, CancellationToken ct)
    {
        if ((await os.MetaAsync(row.Index, ct)).TryGetValue(row.Index, out var source) && JsonNode.Parse(source.GetRawText()) is JsonObject from)
        {
            foreach (var (name, value) in from)
            {
                if (name != "source")
                {
                    meta[name] = value?.DeepClone();
                }
            }
        }
        void Set(string name, JsonNode? value)
        {
            if (value is not null)
            {
                meta[name] = value;
            }
        }
        Set("zoneId", JsonValue.Create(row.ZoneId));
        Set("episodeSeq", JsonValue.Create(row.EpisodeSeq));
        Set("episodeKey", JsonValue.Create(row.EpisodeKey));
        Set("incidentId", JsonValue.Create(row.IncidentId));
        Set("startedAt", JsonValue.Create(row.StartedAt));
        Set("endedAt", JsonValue.Create(row.EndedAt));
        Set("firstWindowStart", JsonValue.Create(row.FirstWindowStart));
        Set("lastWindowEnd", JsonValue.Create(row.LastWindowEnd));
        Set("closedBy", JsonValue.Create(row.ClosedBy));
        Set("closedByLevel", JsonValue.Create(row.ClosedByLevel));
        Set("closeReason", JsonValue.Create(row.CloseReason));
        return meta;
    }

    /// <summary>
    /// On a fresh cluster the first transforms create the plugin's config index; parallel episodes race on that
    /// creation and all but one PUT fail. The index exists after the first failure, so a short retry succeeds.
    /// </summary>
    private async Task PutTransformAsync(string id, string body, CancellationToken ct)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await os.PutAsync("/_plugins/_transform/" + id, body, ct);
                return;
            }
            catch (HttpRequestException ex) when (attempt < 3)
            {
                log.LogInformation("transform {Id} not created on attempt {Attempt}, retrying: {Error}", id, attempt, ex.Message);
                await Task.Delay(TimeSpan.FromSeconds(attempt), ct);
                await RemoveTransformAsync(id, ct);
            }
        }
    }

    private async Task WaitFinishedAsync(string id, CancellationToken ct)
    {
        var deadline = DateTimeOffset.UtcNow + TransformTimeout;
        while (true)
        {
            var exp = await os.GetAsync($"/_plugins/_transform/{id}/_explain", ct);
            var status = exp is { } e && e.TryGetProperty(id, out var t) && t.TryGetProperty("transform_metadata", out var m) && m.ValueKind == JsonValueKind.Object
                && m.TryGetProperty("status", out var s) ? s.GetString() : null;
            if (status == "finished")
            {
                return;
            }
            if (status == "failed")
            {
                var reason = exp!.Value.GetProperty(id).GetProperty("transform_metadata").TryGetProperty("failure_reason", out var r) ? r.ToString() : "";
                throw new InvalidOperationException($"transform {id} failed: {reason}");
            }
            if (DateTimeOffset.UtcNow > deadline)
            {
                throw new TimeoutException($"transform {id} not finished after {TransformTimeout.TotalMinutes} min");
            }
            await Task.Delay(PollInterval, ct);
        }
    }

    /// <summary>An enabled transform cannot be deleted, and a one-shot one may stay enabled after it finished: stop, then delete.</summary>
    private async Task RemoveTransformAsync(string id, CancellationToken ct)
    {
        try
        {
            if (await os.GetAsync("/_plugins/_transform/" + id, ct) is null)
            {
                return;
            }
            await os.PostAsync($"/_plugins/_transform/{id}/_stop", null, ct);
            await os.DeleteAsync("/_plugins/_transform/" + id, ct);
        }
        catch (HttpRequestException ex)
        {
            log.LogWarning("transform {Id} not removed: {Error}", id, ex.Message);
        }
    }

    /// <summary>The transforms write doubles (4.0, 1.7E12); the copied fill scripts turn counts and epoch fields back into integers.</summary>
    private async Task FillAsync(string target, string body, CancellationToken ct)
    {
        var res = await os.PostAsync($"/{target}/_update_by_query?refresh=true&conflicts=proceed", body, ct);
        if (res is { } r && r.TryGetProperty("failures", out var f) && f.ValueKind == JsonValueKind.Array && f.GetArrayLength() > 0)
        {
            throw new InvalidOperationException($"integer fill failed on {f.GetArrayLength()} documents of {target}");
        }
    }

    private async Task<long> CountAsync(string index, CancellationToken ct)
    {
        var res = await os.PostAsync($"/{index}/_count", null, ct);
        return res is { } r && r.TryGetProperty("count", out var c) ? c.GetInt64() : 0;
    }

    /// <summary>The exact number of groups, by a paginated composite aggregation.</summary>
    private async Task<long> GroupCountAsync(string index, string sources, CancellationToken ct)
    {
        long count = 0;
        string? after = null;
        while (true)
        {
            var afterClause = after is null ? "" : ",\"after\":" + after;
            var res = await os.PostAsync($"/{index}/_search", """{"size":0,"aggs":{"g":{"composite":{"size":1000,"sources":""" + sources + afterClause + "}}}}", ct);
            if (res is not { } r || !r.TryGetProperty("aggregations", out var a))
            {
                return count;
            }
            var g = a.GetProperty("g");
            var n = g.GetProperty("buckets").GetArrayLength();
            count += n;
            if (n < 1000 || !g.TryGetProperty("after_key", out var key))
            {
                return count;
            }
            after = key.GetRawText();
        }
    }

    private TimeSpan AggregateInterval()
    {
        var text = SystemEndpoints.LoadPolicy(_o.ResolvePath(_o.PolicyFile)).AggregateInterval ?? "5m";
        if (text.Length >= 2 && long.TryParse(text[..^1], NumberStyles.None, CultureInfo.InvariantCulture, out var n) && n > 0)
        {
            return text[^1] switch
            {
                'd' => TimeSpan.FromDays(n),
                'h' => TimeSpan.FromHours(n),
                'm' => TimeSpan.FromMinutes(n),
                's' => TimeSpan.FromSeconds(n),
                _ => TimeSpan.FromMinutes(5)
            };
        }
        return TimeSpan.FromMinutes(5);
    }

    private string Body(string file) => File.ReadAllText(Path.Combine(_o.ResolvePath(AgingDir), file));
}
