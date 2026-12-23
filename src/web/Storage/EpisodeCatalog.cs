using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using Demo.Web.Infrastructure;
using Microsoft.Extensions.Options;

namespace Demo.Web.Storage;

/// <summary>Where an episode of detailed collection sits on the storage ladder.</summary>
public static class EpisodeStages
{
    /// <summary>The index is not write-blocked and the episode has no end in water-incidents: the zone is still writing it.</summary>
    public const string Writing = "writing";
    /// <summary>Not write-blocked with the episode ended, or write-blocked without _meta.sealedAt: the sealer is closing it.</summary>
    public const string Sealing = "sealing";
    /// <summary>Detailed documents, write blocked, _meta.sealedAt set: the closed episode.</summary>
    public const string Detailed = "detailed";
    /// <summary>After the first aging step: one summary document per device.</summary>
    public const string Summary = "summary";
    /// <summary>After the second step: totals per device and time bucket.</summary>
    public const string Aggregate = "aggregate";
    /// <summary>After the third step (or an operator delete): the index is gone, a deletion record remains.</summary>
    public const string Deleted = "deleted";

    /// <summary>The translation key of a stage word; a deleted episode says by whom, when the audit record names it.</summary>
    public static string LabelKey(string stage, string? deletedBy) =>
        stage == Deleted && deletedBy is "OPERATOR" or "AGING" ? "storage.stage.deleted." + deletedBy : "storage.stage." + stage;

    /// <summary>The ladder position, 0 for writing, 1 for a closed detailed episode up to 4 for deleted.</summary>
    public static int Rank(string stage) => stage switch
    {
        Writing => 0,
        Sealing => 0,
        Detailed => 1,
        Summary => 2,
        Aggregate => 3,
        Deleted => 4,
        _ => 0
    };

    /// <summary>The bars of the state ladder on the Storage page: all of them filled while the records are detailed.</summary>
    public const int FullDetail = 3;

    /// <summary>How many bars stay filled: the detail that remains, none for a deleted episode. An index that is written or being sealed holds detailed records.</summary>
    public static int DetailLeft(string stage) => stage switch
    {
        Summary => 2,
        Aggregate => 1,
        Deleted => 0,
        _ => FullDetail
    };
}

/// <summary>
/// One episode of one zone: the index it lives in now (or the deletion record), its bounds and what ended it.
/// Fields are the EpisodeRow of contract 8; times are epoch milliseconds.
/// </summary>
public sealed record EpisodeRow(
    string EpisodeKey,
    string ZoneId,
    int EpisodeSeq,
    string? IncidentId,
    string Index,
    string Stage,
    long Docs,
    long? Bytes,
    long? StartedAt,
    long? EndedAt,
    long? FirstWindowStart,
    long? LastWindowEnd,
    string? ClosedBy,
    string? ClosedByLevel,
    string? CloseReason,
    string? DeletedBy,
    bool CanDelete,
    long? JobCount = null,
    long? StoreCount = null,
    long? SealedAt = null,
    long? Segments = null,
    long? DocsBeforeD1 = null,
    long? ZoneDocsNotCarried = null);

public sealed record EpisodeList(IReadOnlyList<EpisodeRow> Rows);

/// <summary>An index name of an episode, parsed (contract 6.2).</summary>
public sealed record EpisodeName(string Kind, string ZoneId, int EpisodeSeq, string EpisodeKey);

/// <summary>Outcome codes of the delete action (API codes, translated by the page).</summary>
public static class DeleteCodes
{
    public const string Deleted = "deleted";
    public const string NotFound = "not_found";
    public const string NotDeletable = "not_deletable";
    /// <summary>An aging step is running: indices are being moved, nothing is deleted meanwhile.</summary>
    public const string Busy = "busy";
}

/// <summary>Outcome codes of the export action (API codes, translated by the page).</summary>
public static class ExportCodes
{
    public const string NotFound = "not_found";
    /// <summary>The index is still written or being sealed.</summary>
    public const string NotExportable = "not_exportable";
    /// <summary>An aging step is running.</summary>
    public const string Busy = "busy";
}

/// <summary>The index of an export disappeared between the check and a page read.</summary>
public sealed class ExportIndexGoneException(string index) : Exception($"index {index} is gone");

/// <summary>
/// Builds the Storage table from OpenSearch alone, no store of its own: one row per episode of a zone,
/// whichever index holds it now (detailed, aged summary, aged aggregate) or, once the index is gone, the
/// record in provenance-tombstones. An index that still exists wins over the record. The episode key
/// (z017-0003) is in every index name, so the row keeps its identity at every stage.
/// </summary>
public sealed partial class EpisodeCatalog(IOpenSearchAdmin os, IOptions<DemoOptions> options)
{
    public const string DetailedPrefix = "provenance-detailed-ep-";
    public const string AgedSummaryPrefix = "provenance-aged-summary-ep-";
    public const string AgedAggregatePrefix = "provenance-aged-aggregate-ep-";
    /// <summary>The _meta fields step D1 writes: the records before the step and the zone-level ones it does not carry over.</summary>
    public const string DocsBeforeD1 = "docsBeforeD1";
    public const string ZoneDocsNotCarried = "zoneDocsNotCarried";
    private const string TombstoneFile = "deploy/opensearch/aging/index.provenance-tombstones.json";

    private readonly DemoOptions _o = options.Value;

    public string TombstonesIndex => _o.TombstonesIndex;

    /// <summary>Set by the aging runner while a step runs; a delete is refused with the busy code meanwhile.</summary>
    public volatile bool AgingBusy;

    /// <summary>
    /// No index with a record is this small. An empty index is one commit file of 208 bytes; one record already adds a
    /// segment of several kilobytes (OpenSearch 2.15).
    /// </summary>
    private const long SmallestWithRecords = 1024;

    /// <summary>
    /// The size of an index, or null while it cannot be right yet. OpenSearch counts the records live but caches the size
    /// for 10 s (index.store.stats_refresh_interval), so an index that just got its first records still reports the size of an empty one.
    /// </summary>
    public static long? KnownSize(long docs, long bytes) => docs > 0 && bytes < SmallestWithRecords ? null : bytes;

    /// <summary>The parts of a live episode index name; null for any other name.</summary>
    public static EpisodeName? Parse(string index)
    {
        var m = EpisodeIndex().Match(index);
        if (!m.Success)
        {
            return null;
        }
        var seq = int.Parse(m.Groups[3].Value, CultureInfo.InvariantCulture);
        var zone = m.Groups[2].Value;
        return new EpisodeName(m.Groups[1].Value, zone, seq, $"z{zone}-{m.Groups[3].Value}");
    }

    private sealed record IncidentEpisode(string? IncidentId, long? StartedAt, long? EndedAt, string? ClosedBy, string? ClosedByLevel);

    /// <summary>Rows of every zone, or of one zone (<c>"017"</c>); writing episodes first, then newest first.</summary>
    public async Task<EpisodeList> ListAsync(string? zone, CancellationToken ct)
    {
        var pattern = $"{DetailedPrefix}*,{AgedSummaryPrefix}*,{AgedAggregatePrefix}*";
        var stats = await os.CatIndicesAsync(pattern, ct);
        var blocks = await os.WriteBlocksAsync($"{DetailedPrefix}*", ct);
        var metas = await os.MetaAsync(pattern, ct);
        var incidents = await IncidentEpisodesAsync(ct);

        var byKey = new Dictionary<string, EpisodeRow>(StringComparer.Ordinal);
        void Offer(EpisodeRow row)
        {
            // while a step runs the source and the target exist together: the row stays on the earlier stage
            if (!byKey.TryGetValue(row.EpisodeKey, out var have) || EpisodeStages.Rank(row.Stage) < EpisodeStages.Rank(have.Stage))
            {
                byKey[row.EpisodeKey] = row;
            }
        }

        foreach (var s in stats)
        {
            if (Parse(s.Index) is not { } name)
            {
                continue;
            }
            var meta = metas.TryGetValue(s.Index, out var m) ? m : (JsonElement?)null;
            incidents.TryGetValue(name.EpisodeKey, out var inc);
            string stage;
            if (name.Kind == "detailed")
            {
                stage = blocks.GetValueOrDefault(s.Index)
                    ? (Long(meta, "sealedAt") is not null ? EpisodeStages.Detailed : EpisodeStages.Sealing)
                    : (inc is { EndedAt: null } ? EpisodeStages.Writing : EpisodeStages.Sealing);
            }
            else
            {
                stage = name.Kind == "aged-summary" ? EpisodeStages.Summary : EpisodeStages.Aggregate;
            }
            // the sealing check: shown for a sealed detailed index and carried by the aged ones; segments only for the index itself
            var isClosed = stage is EpisodeStages.Detailed or EpisodeStages.Summary or EpisodeStages.Aggregate;
            var deletable = isClosed && !AgingBusy;
            Offer(new EpisodeRow(name.EpisodeKey, name.ZoneId, name.EpisodeSeq,
                Str(meta, "incidentId") ?? inc?.IncidentId, s.Index, stage, s.Docs, KnownSize(s.Docs, s.Bytes),
                Long(meta, "startedAt") ?? inc?.StartedAt, Long(meta, "endedAt") ?? inc?.EndedAt,
                Long(meta, "firstWindowStart"), Long(meta, "lastWindowEnd"),
                Str(meta, "closedBy") ?? inc?.ClosedBy, Str(meta, "closedByLevel") ?? inc?.ClosedByLevel,
                Str(meta, "closeReason"), null, deletable,
                isClosed ? Long(meta, "jobCount") : null, isClosed ? Long(meta, "storeCount") : null, isClosed ? Long(meta, "sealedAt") : null,
                stage == EpisodeStages.Detailed ? s.Segments : null,
                Long(meta, DocsBeforeD1), Long(meta, ZoneDocsNotCarried)));
        }

        foreach (var t in await TombstonesAsync(ct))
        {
            // the deletion record has the window bounds only; the episode's own times come from its incident
            Offer(incidents.TryGetValue(t.EpisodeKey, out var inc) ? t with { StartedAt = inc.StartedAt, EndedAt = inc.EndedAt } : t);
        }

        var rows = byKey.Values
            .Where(r => zone is null || r.ZoneId == zone)
            .OrderBy(r => r.Stage == EpisodeStages.Writing ? 0 : 1)
            .ThenByDescending(r => r.StartedAt ?? r.FirstWindowStart ?? 0)
            .ThenByDescending(r => r.EpisodeSeq)
            .ThenBy(r => r.ZoneId, StringComparer.Ordinal)
            .ToList();
        return new EpisodeList(rows);
    }

    /// <summary>The episodes of water-incidents by key: the incident they belong to, their bounds and what ended them.</summary>
    private async Task<Dictionary<string, IncidentEpisode>> IncidentEpisodesAsync(CancellationToken ct)
    {
        var map = new Dictionary<string, IncidentEpisode>(StringComparer.Ordinal);
        foreach (var src in await SourcesAsync(_o.IncidentsIndex, ct))
        {
            if (!src.TryGetProperty("episodes", out var eps) || eps.ValueKind != JsonValueKind.Array)
            {
                continue;
            }
            var incidentId = Str(src, "incidentId");
            foreach (var e in eps.EnumerateArray())
            {
                if (Str(e, "episodeKey") is { } key)
                {
                    map[key] = new IncidentEpisode(incidentId, Long(e, "startedAt"), Long(e, "endedAt"), Str(e, "closedBy"), Str(e, "closedByLevel"));
                }
            }
        }
        return map;
    }

    private async Task<List<EpisodeRow>> TombstonesAsync(CancellationToken ct)
    {
        var rows = new List<EpisodeRow>();
        foreach (var src in await SourcesAsync(_o.TombstonesIndex, ct))
        {
            var key = Str(src, "episodeKey");
            var name = Str(src, "sourceIndex") is { } source ? Parse(source) : null;
            key ??= name?.EpisodeKey;
            var zone = Str(src, "zoneId") ?? name?.ZoneId;
            var seq = Int(src, "episodeSeq") ?? name?.EpisodeSeq;
            if (key is null || zone is null || seq is null)
            {
                continue;
            }
            rows.Add(new EpisodeRow(key, zone, seq.Value, Str(src, "incidentId"), _o.TombstonesIndex, EpisodeStages.Deleted,
                Long(src, "docs") ?? 0, null, null, null, Long(src, "firstWindowStart"), Long(src, "lastWindowEnd"),
                Str(src, "closedBy"), Str(src, "closedByLevel"), Str(src, "closeReason"), Str(src, "deletedBy"), false));
        }
        return rows;
    }

    /// <summary>The _source of every document of an index (up to 1000); a missing index has none.</summary>
    private async Task<List<JsonElement>> SourcesAsync(string index, CancellationToken ct)
    {
        var res = await os.PostAsync($"/{index}/_search?ignore_unavailable=true&allow_no_indices=true",
            """{"size":1000,"query":{"match_all":{}}}""", ct);
        var list = new List<JsonElement>();
        if (res is not { } root || !root.TryGetProperty("hits", out var hits) || !hits.TryGetProperty("hits", out var arr))
        {
            return list;
        }
        foreach (var h in arr.EnumerateArray())
        {
            if (h.TryGetProperty("_source", out var src) && src.ValueKind == JsonValueKind.Object)
            {
                list.Add(src);
            }
        }
        return list;
    }

    /// <summary>
    /// «Видалити епізод»: the deletion record first (contract 7.8, deletedBy OPERATOR, _id the episode key),
    /// then one DELETE of the index the episode lives in now. Only a closed episode in an index of its own;
    /// never a written or sealing index, the record index, or anything while an aging step runs.
    /// </summary>
    public async Task<string> DeleteAsync(string index, CancellationToken ct)
    {
        if (AgingBusy)
        {
            return DeleteCodes.Busy;
        }
        var row = (await ListAsync(null, ct)).Rows.FirstOrDefault(r => r.Index == index && r.Stage != EpisodeStages.Deleted);
        if (row is null)
        {
            return DeleteCodes.NotFound;
        }
        if (!row.CanDelete)
        {
            return DeleteCodes.NotDeletable;
        }
        await EnsureTombstonesAsync(ct);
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
            ["firstWindowStart"] = row.FirstWindowStart,
            ["lastWindowEnd"] = row.LastWindowEnd,
            ["docs"] = row.Docs,
            ["deletedBy"] = "OPERATOR",
            ["stageAtDelete"] = row.Stage,
            ["deletedAt"] = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            ["ladderPath"] = LadderPath(row.Stage)
        };
        await os.PostAsync($"/{_o.TombstonesIndex}/_doc/{row.EpisodeKey}?refresh=true", record.ToJsonString(), ct);
        await os.DeleteIndexAsync(index, ct);
        return DeleteCodes.Deleted;
    }

    /// <summary>
    /// The check before an export: the index must be the exact name of a catalog row of a closed episode
    /// (sealed detailed, summarised, aggregated), and no aging step may run. A null code means the row is exportable.
    /// </summary>
    public async Task<(string? Code, EpisodeRow? Row)> PrepareExportAsync(string index, CancellationToken ct)
    {
        if (AgingBusy)
        {
            return (ExportCodes.Busy, null);
        }
        if (Parse(index) is null)
        {
            return (ExportCodes.NotFound, null);
        }
        var row = (await ListAsync(null, ct)).Rows.FirstOrDefault(r => r.Index == index && r.Stage != EpisodeStages.Deleted);
        if (row is null)
        {
            return (ExportCodes.NotFound, null);
        }
        return row.Stage is EpisodeStages.Detailed or EpisodeStages.Summary or EpisodeStages.Aggregate
            ? (null, row)
            : (ExportCodes.NotExportable, null);
    }

    /// <summary>
    /// The lines of an export, one JSON object each: the header (index name and its _meta), then every document of
    /// that one index by exact name, page by page in _id order. The first page is read before the header is yielded,
    /// so a store that is down fails before anything is sent.
    /// </summary>
    public async IAsyncEnumerable<string> ExportLinesAsync(EpisodeRow row, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct)
    {
        var metas = await os.MetaAsync(row.Index, ct);
        var first = await ExportPageAsync(row.Index, null, ct);
        var header = new JsonObject { ["index"] = row.Index };
        header["_meta"] = metas.TryGetValue(row.Index, out var meta) ? JsonNode.Parse(meta.GetRawText()) : null;
        yield return header.ToJsonString();

        var page = first;
        while (page.Hits > 0)
        {
            foreach (var d in page.Docs)
            {
                yield return d;
            }
            if (page.Last is null || page.Hits < ExportPageSize)
            {
                yield break;
            }
            page = await ExportPageAsync(row.Index, page.Last, ct);
        }
    }

    private const int ExportPageSize = 1000;

    /// <summary>One page of the export. An index that is gone (deleted or aged while the file is sent) throws, so the
    /// download breaks off instead of ending as a file that looks complete.</summary>
    private async Task<(List<string> Docs, int Hits, string? Last)> ExportPageAsync(string index, string? after, CancellationToken ct)
    {
        var body = new JsonObject
        {
            ["size"] = ExportPageSize,
            ["query"] = new JsonObject { ["match_all"] = new JsonObject() },
            ["sort"] = new JsonArray(new JsonObject { ["_id"] = "asc" }),
            ["track_total_hits"] = false
        };
        if (after is not null)
        {
            body["search_after"] = new JsonArray(after);
        }
        var docs = new List<string>();
        var count = 0;
        string? last = null;
        var root = await os.PostAsync($"/{index}/_search", body.ToJsonString(), ct)
            ?? throw new ExportIndexGoneException(index);
        if (root.TryGetProperty("hits", out var hits) && hits.TryGetProperty("hits", out var arr))
        {
            foreach (var h in arr.EnumerateArray())
            {
                count++;
                if (h.TryGetProperty("_source", out var src) && src.ValueKind == JsonValueKind.Object)
                {
                    docs.Add(JsonSerializer.Serialize(src));
                }
                last = h.TryGetProperty("sort", out var s) && s.ValueKind == JsonValueKind.Array && s.GetArrayLength() > 0 ? s[0].GetString() : null;
            }
        }
        return (docs, count, last);
    }

    /// <summary>The levels the episode went through, ending at NONE: the ladder up to the stage it was deleted from.</summary>
    private static JsonArray LadderPath(string stage)
    {
        var path = new JsonArray("DETAILED");
        if (EpisodeStages.Rank(stage) >= 2)
        {
            path.Add("SUMMARY");
        }
        if (EpisodeStages.Rank(stage) >= 3)
        {
            path.Add("AGGREGATE");
        }
        path.Add("NONE");
        return path;
    }

    private async Task EnsureTombstonesAsync(CancellationToken ct)
    {
        if (await os.GetAsync("/" + _o.TombstonesIndex, ct) is not null)
        {
            return;
        }
        await os.PutAsync("/" + _o.TombstonesIndex, File.ReadAllText(_o.ResolvePath(TombstoneFile)), ct);
    }

    internal static long? Long(JsonElement? e, string name)
    {
        if (e is not { ValueKind: JsonValueKind.Object } o || !o.TryGetProperty(name, out var v))
        {
            return null;
        }
        return v.ValueKind switch
        {
            JsonValueKind.Number => v.TryGetInt64(out var l) ? l : (long)v.GetDouble(),
            JsonValueKind.String => long.TryParse(v.GetString(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var l) ? l : null,
            _ => null
        };
    }

    internal static int? Int(JsonElement? e, string name) => Long(e, name) is { } l ? (int)l : null;

    internal static string? Str(JsonElement? e, string name) =>
        e is { ValueKind: JsonValueKind.Object } o && o.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;

    [GeneratedRegex(@"^provenance-(detailed|aged-summary|aged-aggregate)-ep-z(\d{3})-(\d{4})$")]
    private static partial Regex EpisodeIndex();
}
