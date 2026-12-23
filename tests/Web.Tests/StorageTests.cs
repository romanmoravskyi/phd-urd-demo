using System.Text.Json;
using System.Text.Json.Nodes;
using Demo.Web.I18n;
using Demo.Web.Infrastructure;
using Demo.Web.Storage;
using Xunit;

namespace Demo.Web.Tests;

/// <summary>
/// In-memory OpenSearch for the Storage page and the aging step: indices with documents, a mapping _meta
/// and a write block, and the few JSON calls the two use
/// (search with match_all, composite counts and sum/min/max/value_count; count; doc; refresh;
/// update_by_query; one-shot transforms that finish on the first explain).
/// </summary>
public sealed class FakeAdmin : IOpenSearchAdmin
{
    public sealed class Index
    {
        public List<JsonObject> Docs { get; } = [];
        public JsonObject? Meta { get; set; }
        public bool WriteBlock { get; set; }
        public long? Bytes { get; set; }
        public long Segments { get; set; } = 1;
    }

    public Dictionary<string, Index> Indices { get; } = [];
    public Dictionary<string, JsonObject> Transforms { get; } = [];
    public List<string> Calls { get; } = [];
    /// <summary>Paths whose call fails with an HTTP error (a substring match).</summary>
    public List<string> FailOn { get; } = [];
    /// <summary>Called on every explain, so a test can look at the state while a step runs.</summary>
    public Action? OnExplain { get; set; }

    public Index Add(string name, int docs = 0, object? meta = null, bool blocked = false, Func<int, object>? doc = null)
    {
        var ix = new Index { WriteBlock = blocked, Meta = meta is null ? null : JsonSerializer.SerializeToNode(meta)!.AsObject() };
        for (var i = 0; i < docs; i++)
        {
            ix.Docs.Add(JsonSerializer.SerializeToNode(doc?.Invoke(i) ?? new { n = i })!.AsObject());
        }
        Indices[name] = ix;
        return ix;
    }

    private IEnumerable<string> Match(string pattern) =>
        pattern.Split(',').SelectMany(p => p.EndsWith('*')
            ? Indices.Keys.Where(k => k.StartsWith(p[..^1], StringComparison.Ordinal))
            : Indices.Keys.Where(k => k == p)).Distinct().OrderBy(k => k, StringComparer.Ordinal);

    private void Check(string what)
    {
        Calls.Add(what);
        if (FailOn.Any(f => what.Contains(f, StringComparison.Ordinal)))
        {
            throw new HttpRequestException("fake: " + what);
        }
    }

    public Task<IReadOnlyList<IndexStat>> CatIndicesAsync(string pattern, CancellationToken ct) =>
        Task.FromResult<IReadOnlyList<IndexStat>>(Match(pattern).Select(k => new IndexStat(k, Indices[k].Docs.Count, Indices[k].Bytes ?? Indices[k].Docs.Count * 600L, Indices[k].Segments)).ToList());

    public Task<string?> WriteIndexAsync(string alias, CancellationToken ct) => Task.FromResult<string?>(null);

    public Task<IReadOnlyDictionary<string, bool>> WriteBlocksAsync(string pattern, CancellationToken ct) =>
        Task.FromResult<IReadOnlyDictionary<string, bool>>(Match(pattern).ToDictionary(k => k, k => Indices[k].WriteBlock));

    public Task<IReadOnlyDictionary<string, JsonElement>> MetaAsync(string pattern, CancellationToken ct) =>
        Task.FromResult<IReadOnlyDictionary<string, JsonElement>>(Match(pattern).Where(k => Indices[k].Meta is not null)
            .ToDictionary(k => k, k => JsonSerializer.SerializeToElement(Indices[k].Meta)));

    public Task DeleteIndexAsync(string index, CancellationToken ct)
    {
        Check("DELETE /" + index);
        Indices.Remove(index);
        return Task.CompletedTask;
    }

    public Task DeleteAsync(string path, CancellationToken ct)
    {
        Check("DELETE " + path);
        if (path.StartsWith("/_plugins/_transform/", StringComparison.Ordinal))
        {
            Transforms.Remove(path["/_plugins/_transform/".Length..]);
        }
        return Task.CompletedTask;
    }

    public Task<JsonElement?> GetAsync(string path, CancellationToken ct)
    {
        Check("GET " + path);
        var p = path.Split('?')[0];
        if (p.StartsWith("/_plugins/_transform/", StringComparison.Ordinal))
        {
            var rest = p["/_plugins/_transform/".Length..];
            if (rest.EndsWith("/_explain", StringComparison.Ordinal))
            {
                var id = rest[..^"/_explain".Length];
                OnExplain?.Invoke();
                Run(id);
                return Json(new JsonObject { [id] = new JsonObject { ["transform_metadata"] = new JsonObject { ["status"] = "finished" } } });
            }
            return Transforms.ContainsKey(rest) ? Json(new JsonObject { ["_id"] = rest }) : Task.FromResult<JsonElement?>(null);
        }
        var name = p.TrimStart('/');
        return Indices.ContainsKey(name) ? Json(new JsonObject { [name] = new JsonObject() }) : Task.FromResult<JsonElement?>(null);
    }

    public Task<JsonElement?> PutAsync(string path, string json, CancellationToken ct)
    {
        Check("PUT " + path);
        var p = path.Split('?')[0];
        var body = JsonNode.Parse(json)!.AsObject();
        if (p.StartsWith("/_plugins/_transform/", StringComparison.Ordinal))
        {
            Transforms[p["/_plugins/_transform/".Length..]] = body["transform"]!.AsObject();
            return Json(new JsonObject());
        }
        var name = p.TrimStart('/');
        if (name.EndsWith("/_mapping", StringComparison.Ordinal))
        {
            Indices[name[..^"/_mapping".Length]].Meta = body["_meta"]!.AsObject();
            return Json(new JsonObject { ["acknowledged"] = true });
        }
        Indices[name] = new Index { Meta = body["mappings"]?["_meta"]?.DeepClone().AsObject() };
        return Json(new JsonObject { ["acknowledged"] = true });
    }

    public Task<JsonElement?> PostAsync(string path, string? json, CancellationToken ct)
    {
        Check("POST " + path);
        var p = path.Split('?')[0];
        if (p.StartsWith("/_plugins/", StringComparison.Ordinal))
        {
            return Json(new JsonObject());
        }
        var parts = p.TrimStart('/').Split('/');
        var name = parts[0];
        var op = parts.Length > 1 ? parts[1] : "";
        var body = string.IsNullOrEmpty(json) ? new JsonObject() : JsonNode.Parse(json)!.AsObject();
        var docs = Match(name).SelectMany(k => Indices[k].Docs).ToList();
        switch (op)
        {
            case "_doc":
                if (!Indices.TryGetValue(name, out var target))
                {
                    target = Add(name);
                }
                target.Docs.Add(body);
                return Json(new JsonObject { ["_id"] = "t" + target.Docs.Count });
            case "_count":
                return Json(new JsonObject { ["count"] = docs.Count });
            case "_refresh":
                return Json(new JsonObject());
            case "_update_by_query":
                return Json(new JsonObject { ["failures"] = new JsonArray() });
            case "_search":
                // a missing index answers 404 (null) unless the request ignores unavailable indices
                return !name.Contains('*') && !Indices.ContainsKey(name) && !path.Contains("ignore_unavailable=true", StringComparison.Ordinal)
                    ? Task.FromResult<JsonElement?>(null)
                    : Json(Search(docs, body));
            default:
                throw new InvalidOperationException("fake: no " + path);
        }
    }

    private static JsonObject Search(List<JsonObject> docs, JsonObject body)
    {
        var size = body["size"]?.GetValue<int>() ?? 10;
        var hits = new JsonArray(docs.Take(size).Select(d => (JsonNode)new JsonObject { ["_source"] = d.DeepClone() }).ToArray());
        if (body["sort"] is not null)
        {
            // sorted by _id, the position in the index here; search_after continues behind the last id of the page before
            var after = body["search_after"]?[0]?.GetValue<string>();
            hits = new JsonArray(docs.Select((d, i) => (Id: $"d{i:00000}", Doc: d)).Where(x => after is null || string.CompareOrdinal(x.Id, after) > 0).Take(size)
                .Select(x => (JsonNode)new JsonObject { ["_id"] = x.Id, ["_source"] = x.Doc.DeepClone(), ["sort"] = new JsonArray(x.Id) }).ToArray());
        }
        var result = new JsonObject { ["hits"] = new JsonObject { ["total"] = new JsonObject { ["value"] = docs.Count }, ["hits"] = hits } };
        if (body["aggs"] is JsonObject aggs)
        {
            var outAggs = new JsonObject();
            foreach (var (aggName, def) in aggs)
            {
                var (kind, spec) = def!.AsObject().First();
                if (kind == "composite")
                {
                    var keys = docs.Select(d => string.Join("|", spec!["sources"]!.AsArray().Select(src =>
                    {
                        var (srcName, srcDef) = src!.AsObject().First();
                        var (t, tdef) = srcDef!.AsObject().First();
                        var field = tdef!["field"]!.GetValue<string>();
                        var v = d[field];
                        if (v is null)
                        {
                            return tdef["missing_bucket"]?.GetValue<bool>() == true ? "\u0000" : null;
                        }
                        if (t == "date_histogram")
                        {
                            var ms = (long)Duration(tdef["fixed_interval"]!.GetValue<string>()).TotalMilliseconds;
                            return (v.GetValue<double>() - v.GetValue<double>() % ms).ToString(System.Globalization.CultureInfo.InvariantCulture);
                        }
                        return v.ToJsonString();
                    }))).ToList();
                    // a document without a value and no missing bucket falls out of the composite
                    var valid = docs.Select((d, i) => (d, i)).Where(x => spec!["sources"]!.AsArray().All(src =>
                    {
                        var tdef = src!.AsObject().First().Value!.AsObject().First().Value!;
                        return x.d[tdef["field"]!.GetValue<string>()] is not null || tdef["missing_bucket"]?.GetValue<bool>() == true;
                    })).Select(x => keys[x.i]).Distinct().Count();
                    outAggs[aggName] = new JsonObject { ["buckets"] = new JsonArray(Enumerable.Range(0, valid).Select(_ => (JsonNode)new JsonObject()).ToArray()) };
                    continue;
                }
                var f = spec!["field"]!.GetValue<string>();
                var values = docs.Select(d => d[f]).Where(v => v is not null).Select(v => v!.GetValue<double>()).ToList();
                double? value = kind switch
                {
                    "sum" => values.Sum(),
                    "min" => values.Count == 0 ? null : values.Min(),
                    "max" => values.Count == 0 ? null : values.Max(),
                    "value_count" => values.Count,
                    _ => null
                };
                outAggs[aggName] = new JsonObject { ["value"] = value };
            }
            result["aggregations"] = outAggs;
        }
        return result;
    }

    internal static TimeSpan Duration(string s)
    {
        var n = long.Parse(s[..^1], System.Globalization.CultureInfo.InvariantCulture);
        return s[^1] switch { 'd' => TimeSpan.FromDays(n), 'h' => TimeSpan.FromHours(n), 'm' => TimeSpan.FromMinutes(n), _ => TimeSpan.FromSeconds(n) };
    }

    /// <summary>A one-shot transform: one output document per group of the source; documents missing a group field are dropped, as OpenSearch does.</summary>
    private void Run(string id)
    {
        var t = Transforms[id];
        var source = t["source_index"]!.GetValue<string>();
        var target = t["target_index"]!.GetValue<string>();
        if (!Indices.TryGetValue(target, out var outIx) || outIx.Docs.Count > 0 || !Indices.TryGetValue(source, out var srcIx))
        {
            return;
        }
        var groups = t["groups"]!.AsArray().Select(g => g!.AsObject().First()).ToList();
        var buckets = new Dictionary<string, (JsonObject Key, List<JsonObject> Docs)>();
        foreach (var d in srcIx.Docs)
        {
            var key = new JsonObject();
            var ok = true;
            foreach (var (kind, def) in groups)
            {
                var v = d[def!["source_field"]!.GetValue<string>()];
                if (v is null)
                {
                    ok = false;
                    break;
                }
                if (kind == "date_histogram")
                {
                    var ms = (long)Duration(def["fixed_interval"]!.GetValue<string>()).TotalMilliseconds;
                    v = JsonValue.Create(v.GetValue<double>() - v.GetValue<double>() % ms);
                }
                key[def["target_field"]!.GetValue<string>()] = v.DeepClone();
            }
            if (!ok)
            {
                continue;
            }
            var k = key.ToJsonString();
            if (!buckets.TryGetValue(k, out var b))
            {
                b = (key, []);
                buckets[k] = b;
            }
            b.Docs.Add(d);
        }
        foreach (var (key, list) in buckets.Values)
        {
            var o = key.DeepClone().AsObject();
            foreach (var (name, agg) in t["aggregations"]!.AsObject())
            {
                var (kind, spec) = agg!.AsObject().First();
                var present = list.Select(d => d[spec!["field"]!.GetValue<string>()]).Where(v => v is not null).ToList();
                if (kind == "value_count")
                {
                    o[name] = (double)present.Count;
                    continue;
                }
                var vals = present.Select(v => v!.GetValue<double>()).ToList();
                o[name] = kind switch
                {
                    "sum" => vals.Sum(),
                    "min" => vals.Count == 0 ? null : vals.Min(),
                    "max" => vals.Count == 0 ? null : vals.Max(),
                    _ => (double)vals.Count
                };
            }
            outIx.Docs.Add(o);
        }
    }

    private static Task<JsonElement?> Json(JsonObject o) => Task.FromResult<JsonElement?>(JsonSerializer.SerializeToElement(o));
}

public sealed class StorageTests
{
    private const string Detailed = "provenance-detailed-ep-";

    private static object Meta(string key, long first, long last, string closedBy, string? level = null, bool sealedAt = true, int? jobCount = null, int? storeCount = null) =>
        new { episodeKey = key, firstWindowStart = first, lastWindowEnd = last, closedBy, closedByLevel = level, closeReason = (string?)null, sealedAt = sealedAt ? 1 : (int?)null, jobCount, storeCount };

    private static (EpisodeCatalog Catalog, FakeAdmin Os) Build()
    {
        var os = new FakeAdmin();
        return (new EpisodeCatalog(os, TestHelpers.Options(o => o.RepoRoot = TestHelpers.RepoRoot())), os);
    }

    /// <summary>One incident document with its episodes; an episode without an end is still written.</summary>
    private static void Incident(FakeAdmin os, string incidentId, params (string Key, long Start, long? End, string? ClosedBy, string? Level)[] episodes)
    {
        var ix = os.Indices.TryGetValue("water-incidents", out var have) ? have : os.Add("water-incidents");
        ix.Docs.Add(JsonNode.Parse(JsonSerializer.Serialize(new
        {
            incidentId,
            episodes = episodes.Select(e => new { episodeKey = e.Key, startedAt = e.Start, endedAt = e.End, closedBy = e.ClosedBy, closedByLevel = e.Level })
        }))!.AsObject());
    }

    private static async Task<IReadOnlyList<EpisodeRow>> Rows(EpisodeCatalog catalog, string? zone = null) =>
        (await catalog.ListAsync(zone, CancellationToken.None)).Rows;

    [Fact]
    public async Task OneRowPerEpisodeWritingFirstThenNewestFirstWithTheFieldsOfContract8()
    {
        var (catalog, os) = Build();
        os.Add(Detailed + "z017-0003", 30);
        Incident(os, "inc-z017-0003", ("z017-0003", 3000, null, null, null));
        os.Add(Detailed + "z031-0001", 20, Meta("z031-0001", 1000, 2000, "CEILING", "SUMMARY", jobCount: 20, storeCount: 21), blocked: true);
        Incident(os, "inc-z031-0001", ("z031-0001", 900, 2100, "CEILING", "SUMMARY"));
        os.Add("provenance-aged-summary-ep-z017-0002", 10, Meta("z017-0002", 500, 900, "MANUAL_CLOSE", jobCount: 10, storeCount: 10));
        os.Add("provenance-aged-aggregate-ep-z005-0001", 5, Meta("z005-0001", 100, 400, "RESTART"));
        os.Add("provenance-tombstones", 0).Docs.Add(JsonNode.Parse("""{"sourceIndex":"provenance-aged-aggregate-ep-z009-0004","episodeKey":"z009-0004","zoneId":"009","episodeSeq":4,"incidentId":"inc-z009-0001","closedBy":"CLEAN_WINDOWS","firstWindowStart":10,"lastWindowEnd":90,"docs":7,"deletedBy":"OPERATOR"}""")!.AsObject());
        // an index of the old naming is not an episode of a zone
        os.Add("provenance-detailed-000004", 7);

        var rows = await Rows(catalog);

        Assert.Equal(["z017-0003", "z031-0001", "z017-0002", "z005-0001", "z009-0004"], rows.Select(r => r.EpisodeKey));
        Assert.Equal([EpisodeStages.Writing, EpisodeStages.Detailed, EpisodeStages.Summary, EpisodeStages.Aggregate, EpisodeStages.Deleted], rows.Select(r => r.Stage));
        Assert.Equal([false, true, true, true, false], rows.Select(r => r.CanDelete));
        Assert.Equal(("017", 3, "inc-z017-0003", 3000L, (long?)null, 30L), (rows[0].ZoneId, rows[0].EpisodeSeq, rows[0].IncidentId, rows[0].StartedAt!.Value, rows[0].EndedAt, rows[0].Docs));
        var closed = rows[1];
        Assert.Equal(("031", Detailed + "z031-0001", "inc-z031-0001", 900L, 2100L, 1000L, 2000L, "CEILING", "SUMMARY"),
            (closed.ZoneId, closed.Index, closed.IncidentId, closed.StartedAt!.Value, closed.EndedAt!.Value, closed.FirstWindowStart!.Value, closed.LastWindowEnd!.Value, closed.ClosedBy, closed.ClosedByLevel));
        Assert.Equal("RESTART", rows[3].ClosedBy);
        // the sealing check: none while being written, all three numbers on the sealed index, two on the aged one
        Assert.Equal((null, null, null, null), (rows[0].JobCount, rows[0].StoreCount, rows[0].SealedAt, rows[0].Segments));
        Assert.Equal((20L, 21L, 1L, 1L), (closed.JobCount, closed.StoreCount, closed.SealedAt, closed.Segments));
        Assert.Equal((10L, 10L, 1L, (long?)null), (rows[2].JobCount, rows[2].StoreCount, rows[2].SealedAt, rows[2].Segments));
        var gone = rows[4];
        Assert.Equal(("provenance-tombstones", 7L, (long?)null, "OPERATOR", "inc-z009-0001", "009", 4), (gone.Index, gone.Docs, gone.Bytes, gone.DeletedBy, gone.IncidentId, gone.ZoneId, gone.EpisodeSeq));
    }

    [Fact]
    public async Task AnEpisodeSealedAfterAJobRestartHasNoJobCount()
    {
        var (catalog, os) = Build();
        os.Add(Detailed + "z017-0001", 5, Meta("z017-0001", 1, 2, "RESTART", storeCount: 5), blocked: true).Segments = 2;

        var row = Assert.Single(await Rows(catalog));
        Assert.Equal((EpisodeStages.Detailed, (long?)null, 5L, 2L), (row.Stage, row.JobCount, row.StoreCount, row.Segments));
    }

    [Fact]
    public void BoundsAreOneClockRangeWithTheDateOnlyForAnEarlierDay()
    {
        var now = new DateTimeOffset(new DateTime(2026, 12, 4, 12, 0, 0, DateTimeKind.Local));
        var today = now.AddHours(-3).ToUnixTimeMilliseconds();
        var earlier = now.AddDays(-1).ToUnixTimeMilliseconds();
        EpisodeRow Row(string stage, long start, long? end) =>
            new("z017-0001", "017", 1, null, "i", stage, 0, null, start, end, null, null, null, null, null, null, false);

        Assert.Equal($"{Fmt.Clock(today)}–{Fmt.Clock(today + 60_000)}", Components.Pages.StoragePage.Bounds(Row(EpisodeStages.Summary, today, today + 60_000), "uk", "зараз", now));
        Assert.Equal($"{Fmt.Clock(today)}–зараз", Components.Pages.StoragePage.Bounds(Row(EpisodeStages.Writing, today, null), "uk", "зараз", now));
        Assert.Equal(Fmt.Window(earlier, earlier + 60_000, "uk"), Components.Pages.StoragePage.Bounds(Row(EpisodeStages.Summary, earlier, earlier + 60_000), "uk", "зараз", now));
        Assert.Equal($"{Fmt.Time(earlier, "uk")}–зараз", Components.Pages.StoragePage.Bounds(Row(EpisodeStages.Writing, earlier, null), "uk", "зараз", now));
    }

    [Theory]
    [InlineData(32, 208, null)]
    [InlineData(32, 0, null)]
    [InlineData(1, 4040, 4040L)]
    [InlineData(32, 25597, 25597L)]
    [InlineData(0, 208, 208L)]
    public void ASizeOfAnEmptyIndexIsNotTheSizeOfOneWithRecords(long docs, long bytes, long? size) =>
        Assert.Equal(size, EpisodeCatalog.KnownSize(docs, bytes));

    [Fact]
    public async Task ARowHasNoSizeWhileTheStoreStillReportsTheOneOfAnEmptyIndex()
    {
        var (catalog, os) = Build();
        var index = os.Add("provenance-aged-summary-ep-z017-0001", 32, Meta("z017-0001", 1, 2, "CLEAN_WINDOWS"));
        index.Bytes = 208;
        var row = Assert.Single(await Rows(catalog));
        Assert.Equal((32L, (long?)null), (row.Docs, row.Bytes));

        index.Bytes = 25597;
        Assert.Equal(25597L, Assert.Single(await Rows(catalog)).Bytes);
    }

    [Fact]
    public async Task AnIndexThatStillExistsWinsOverTheDeletionRecord()
    {
        var (catalog, os) = Build();
        os.Add("provenance-aged-summary-ep-z017-0001", 3, Meta("z017-0001", 1, 2, "CLEAN_WINDOWS"));
        os.Add("provenance-tombstones", 0).Docs.Add(JsonNode.Parse("""{"sourceIndex":"provenance-aged-aggregate-ep-z017-0001","episodeKey":"z017-0001","zoneId":"017","episodeSeq":1}""")!.AsObject());

        var row = Assert.Single(await Rows(catalog));
        Assert.Equal((EpisodeStages.Summary, "provenance-aged-summary-ep-z017-0001"), (row.Stage, row.Index));
    }

    [Fact]
    public async Task WhileAStepRunsTheRowStaysOnTheEarlierStage()
    {
        var (catalog, os) = Build();
        os.Add(Detailed + "z017-0001", 9, Meta("z017-0001", 1, 2, "CLEAN_WINDOWS"), blocked: true);
        os.Add("provenance-aged-summary-ep-z017-0001", 3, Meta("z017-0001", 1, 2, "CLEAN_WINDOWS"));
        var row = Assert.Single(await Rows(catalog));
        Assert.Equal((Detailed + "z017-0001", EpisodeStages.Detailed), (row.Index, row.Stage));
    }

    [Fact]
    public async Task TheZoneFilterKeepsOneZone()
    {
        var (catalog, os) = Build();
        os.Add(Detailed + "z017-0001", 9, Meta("z017-0001", 1, 2, "MANUAL_CLOSE"), blocked: true);
        os.Add(Detailed + "z031-0001", 9, Meta("z031-0001", 1, 2, "CLEAN_WINDOWS"), blocked: true);
        Assert.Equal(["z031-0001"], (await Rows(catalog, "031")).Select(r => r.EpisodeKey));
        Assert.Empty(await Rows(catalog, "999"));
        Assert.Equal(2, (await Rows(catalog)).Count);
    }

    [Fact]
    public async Task WritingNeedsAnOpenEpisodeInTheIncidentsAndSealingIsEverythingElseUnsealed()
    {
        var (catalog, os) = Build();
        // no write block, open episode: writing
        os.Add(Detailed + "z017-0001", 5);
        Incident(os, "inc-z017-0001", ("z017-0001", 100, null, null, null));
        // no write block, the episode ended: sealing
        os.Add(Detailed + "z017-0002", 5);
        Incident(os, "inc-z017-0002", ("z017-0002", 200, 300, "MANUAL_CLOSE", null));
        // no write block, no incident document at all: sealing
        os.Add(Detailed + "z017-0003", 5);
        // write block set, sealedAt not yet: sealing
        os.Add(Detailed + "z017-0004", 5, Meta("z017-0004", 1, 2, "CLEAN_WINDOWS", sealedAt: false), blocked: true);

        var stages = (await Rows(catalog)).ToDictionary(r => r.EpisodeKey, r => r.Stage);

        Assert.Equal(EpisodeStages.Writing, stages["z017-0001"]);
        Assert.Equal([EpisodeStages.Sealing, EpisodeStages.Sealing, EpisodeStages.Sealing], [stages["z017-0002"], stages["z017-0003"], stages["z017-0004"]]);
        Assert.All(await Rows(catalog), r => Assert.False(r.CanDelete));
    }

    [Fact]
    public async Task TheListAnswersWithoutTheIncidentsIndex()
    {
        var (catalog, os) = Build();
        os.Add(Detailed + "z017-0001", 9, Meta("z017-0001", 1, 2, "CLEAN_WINDOWS"), blocked: true);
        Assert.Equal(EpisodeStages.Detailed, Assert.Single(await Rows(catalog)).Stage);
    }

    [Fact]
    public async Task AStorageThatDoesNotAnswerThrowsAnHttpErrorForTheEndpointToTurnInto503()
    {
        var (catalog, os) = Build();
        os.FailOn.Add("/_search");
        await Assert.ThrowsAsync<HttpRequestException>(() => catalog.ListAsync(null, CancellationToken.None));
    }

    [Fact]
    public async Task DeleteWritesTheRecordFirstThenRemovesOneClosedIndexAndNothingElse()
    {
        var (catalog, os) = Build();
        os.Add(Detailed + "z017-0003", 5);
        Incident(os, "inc-z017-0003", ("z017-0003", 3000, null, null, null));
        os.Add(Detailed + "z017-0002", 9, Meta("z017-0002", 10, 20, "MANUAL_CLOSE"), blocked: true);
        Incident(os, "inc-z017-0002", ("z017-0002", 5, 25, "MANUAL_CLOSE", null));
        os.Add("provenance-aged-summary-ep-z031-0001", 3, Meta("z031-0001", 1, 2, "CEILING", "NONE"));
        os.Add("provenance-tombstones");
        os.Calls.Clear();

        Assert.Equal(DeleteCodes.Deleted, await catalog.DeleteAsync(Detailed + "z017-0002", CancellationToken.None));

        Assert.Equal(["provenance-aged-summary-ep-z031-0001", Detailed + "z017-0003", "provenance-tombstones", "water-incidents"], os.Indices.Keys.Order());
        var writes = os.Calls.Where(c => c.StartsWith("POST /provenance-tombstones/_doc", StringComparison.Ordinal) || c.StartsWith("DELETE", StringComparison.Ordinal)).ToList();
        Assert.Equal(["POST /provenance-tombstones/_doc/z017-0002?refresh=true", "DELETE /" + Detailed + "z017-0002"], writes);
        var record = Assert.Single(os.Indices["provenance-tombstones"].Docs);
        Assert.Equal((Detailed + "z017-0002", "z017-0002", "017", 2, "inc-z017-0002", "MANUAL_CLOSE", 10L, 20L, 9L, "OPERATOR", "detailed"),
            (record["sourceIndex"]!.GetValue<string>(), record["episodeKey"]!.GetValue<string>(), record["zoneId"]!.GetValue<string>(), record["episodeSeq"]!.GetValue<int>(),
             record["incidentId"]!.GetValue<string>(), record["closedBy"]!.GetValue<string>(), record["firstWindowStart"]!.GetValue<long>(), record["lastWindowEnd"]!.GetValue<long>(),
             record["docs"]!.GetValue<long>(), record["deletedBy"]!.GetValue<string>(), record["stageAtDelete"]!.GetValue<string>()));
        Assert.Equal(["DETAILED", "NONE"], record["ladderPath"]!.AsArray().Select(x => x!.GetValue<string>()));
        Assert.NotNull(record["deletedAt"]);

        // the row now comes from the record
        var row = Assert.Single(await Rows(catalog, "017"), r => r.EpisodeKey == "z017-0002");
        Assert.Equal((EpisodeStages.Deleted, "OPERATOR", "provenance-tombstones"), (row.Stage, row.DeletedBy, row.Index));
    }

    [Fact]
    public async Task DeleteCreatesTheRecordIndexWhenItIsMissing()
    {
        var (catalog, os) = Build();
        os.Add(Detailed + "z017-0002", 9, Meta("z017-0002", 10, 20, "MANUAL_CLOSE"), blocked: true);

        Assert.Equal(DeleteCodes.Deleted, await catalog.DeleteAsync(Detailed + "z017-0002", CancellationToken.None));

        Assert.Single(os.Indices["provenance-tombstones"].Docs);
        Assert.True(os.Calls.IndexOf("PUT /provenance-tombstones") < os.Calls.IndexOf("DELETE /" + Detailed + "z017-0002"));
    }

    [Fact]
    public async Task ARecordThatCannotBeWrittenLeavesTheIndexInPlace()
    {
        var (catalog, os) = Build();
        os.Add(Detailed + "z017-0002", 9, Meta("z017-0002", 10, 20, "MANUAL_CLOSE"), blocked: true);
        os.Add("provenance-tombstones");
        os.FailOn.Add("POST /provenance-tombstones/_doc");

        await Assert.ThrowsAsync<HttpRequestException>(() => catalog.DeleteAsync(Detailed + "z017-0002", CancellationToken.None));

        Assert.True(os.Indices.ContainsKey(Detailed + "z017-0002"));
    }

    [Fact]
    public async Task DeleteIsRefusedAsBusyWhileAnAgingStepRuns()
    {
        var (catalog, os) = Build();
        os.Add(Detailed + "z017-0002", 9, Meta("z017-0002", 1, 2, "MANUAL_CLOSE"), blocked: true);

        catalog.AgingBusy = true;
        Assert.Equal(DeleteCodes.Busy, await catalog.DeleteAsync(Detailed + "z017-0002", CancellationToken.None));
        Assert.DoesNotContain(os.Calls, c => c.StartsWith("DELETE", StringComparison.Ordinal) || c.Contains("_doc", StringComparison.Ordinal));
        Assert.All(await Rows(catalog), r => Assert.False(r.CanDelete));

        catalog.AgingBusy = false;
        Assert.Equal(DeleteCodes.Deleted, await catalog.DeleteAsync(Detailed + "z017-0002", CancellationToken.None));
    }

    [Theory]
    [InlineData("provenance-detailed-ep-z017-0003", DeleteCodes.NotDeletable)]
    [InlineData("provenance-detailed-ep-z017-0002", DeleteCodes.NotDeletable)]
    [InlineData("provenance-detailed-ep-z017-0004", DeleteCodes.NotDeletable)]
    [InlineData("provenance-tombstones", DeleteCodes.NotFound)]
    [InlineData("sensors", DeleteCodes.NotFound)]
    [InlineData("provenance-detailed-ep-z017-0009", DeleteCodes.NotFound)]
    public async Task DeleteRefusesAWrittenIndexASealingOneAndAnythingNotAnEpisode(string index, string code)
    {
        var (catalog, os) = Build();
        // written: open episode
        os.Add(Detailed + "z017-0003", 5);
        Incident(os, "inc-z017-0003", ("z017-0003", 3000, null, null, null));
        // sealing: no write block, the episode ended
        os.Add(Detailed + "z017-0002", 9);
        Incident(os, "inc-z017-0002", ("z017-0002", 2000, 2500, "MANUAL_CLOSE", null));
        // sealing: write block set, no sealedAt
        os.Add(Detailed + "z017-0004", 9, Meta("z017-0004", 1, 2, "CLEAN_WINDOWS", sealedAt: false), blocked: true);
        os.Add("provenance-tombstones", 0).Docs.Add(JsonNode.Parse("""{"sourceIndex":"provenance-aged-aggregate-ep-z017-0001","episodeKey":"z017-0001","zoneId":"017","episodeSeq":1}""")!.AsObject());
        os.Add("sensors", 3);
        os.Calls.Clear();

        Assert.Equal(code, await catalog.DeleteAsync(index, CancellationToken.None));
        Assert.DoesNotContain(os.Calls, c => c.StartsWith("DELETE", StringComparison.Ordinal) || c.Contains("_doc", StringComparison.Ordinal));
    }

    private static async Task<(string? Code, List<string> Lines)> Export(EpisodeCatalog catalog, string index)
    {
        var (code, row) = await catalog.PrepareExportAsync(index, CancellationToken.None);
        var lines = new List<string>();
        if (row is not null)
        {
            await foreach (var l in catalog.ExportLinesAsync(row, CancellationToken.None))
            {
                lines.Add(l);
            }
        }
        return (code, lines);
    }

    [Theory]
    [InlineData(3)]
    [InlineData(2500)]
    public async Task ExportOfASealedIndexIsTheHeaderAndEveryDocumentOfExactlyThatIndex(int docs)
    {
        var (catalog, os) = Build();
        os.Add(Detailed + "z017-0001", 4, Meta("z017-0001", 1, 2, "CLEAN_WINDOWS"), blocked: true, doc: i => new { other = i });
        os.Add(Detailed + "z017-0002", docs, Meta("z017-0002", 10, 20, "MANUAL_CLOSE", jobCount: docs, storeCount: docs), blocked: true, doc: i => new { episode = 2, n = i });
        os.Add("provenance-aged-summary-ep-z017-0003", 2, Meta("z017-0003", 30, 40, "CEILING"), doc: i => new { episode = 3, n = i });
        Incident(os, "inc-z017-0002", ("z017-0002", 5, 25, "MANUAL_CLOSE", null));

        var (code, lines) = await Export(catalog, Detailed + "z017-0002");

        Assert.Null(code);
        var row = Assert.Single(await Rows(catalog), r => r.EpisodeKey == "z017-0002");
        Assert.Equal(row.Docs + 1, lines.Count);
        var header = JsonNode.Parse(lines[0])!;
        Assert.Equal((Detailed + "z017-0002", "z017-0002", 1L), (header["index"]!.GetValue<string>(), header["_meta"]!["episodeKey"]!.GetValue<string>(), header["_meta"]!["sealedAt"]!.GetValue<long>()));
        var body = lines.Skip(1).Select(l => JsonNode.Parse(l)!).ToList();
        Assert.All(body, d => Assert.Equal(2, d["episode"]!.GetValue<int>()));
        Assert.Equal(Enumerable.Range(0, docs), body.Select(d => d["n"]!.GetValue<int>()));
        Assert.All(lines, l => Assert.DoesNotContain('\n', l));
        Assert.All(os.Calls.Where(c => c.Contains("_search", StringComparison.Ordinal) && c.Contains("provenance-detailed", StringComparison.Ordinal)), c => Assert.StartsWith("POST /" + Detailed + "z017-0002/", c, StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("provenance-aged-summary-ep-z017-0003")]
    [InlineData("provenance-aged-aggregate-ep-z017-0004")]
    public async Task ExportOfAnAgedIndexReturnsItsOwnRecords(string index)
    {
        var (catalog, os) = Build();
        os.Add("provenance-aged-summary-ep-z017-0003", 2, Meta("z017-0003", 30, 40, "CEILING"));
        os.Add("provenance-aged-aggregate-ep-z017-0004", 5, Meta("z017-0004", 50, 60, "CEILING"));

        var (code, lines) = await Export(catalog, index);

        Assert.Null(code);
        Assert.Equal((await Rows(catalog)).Single(r => r.Index == index).Docs + 1, lines.Count);
    }

    [Theory]
    [InlineData("provenance-detailed-ep-z017-0003", ExportCodes.NotExportable)]
    [InlineData("provenance-detailed-ep-z017-0002", ExportCodes.NotExportable)]
    [InlineData("provenance-detailed-ep-z017-0004", ExportCodes.NotExportable)]
    [InlineData("provenance-detailed-ep-z017-0009", ExportCodes.NotFound)]
    [InlineData("provenance-tombstones", ExportCodes.NotFound)]
    [InlineData("water-incidents", ExportCodes.NotFound)]
    [InlineData("provenance-detailed-ep-*", ExportCodes.NotFound)]
    [InlineData("provenance-detailed-ep-z017-0001", ExportCodes.NotFound)]
    public async Task ExportRefusesAWrittenIndexASealingOneAndAnythingNotAnEpisode(string index, string code)
    {
        var (catalog, os) = Build();
        // written: open episode
        os.Add(Detailed + "z017-0003", 5);
        Incident(os, "inc-z017-0003", ("z017-0003", 3000, null, null, null));
        // sealing: no write block, the episode ended
        os.Add(Detailed + "z017-0002", 9);
        Incident(os, "inc-z017-0002", ("z017-0002", 2000, 2500, "MANUAL_CLOSE", null));
        // sealing: write block set, no sealedAt
        os.Add(Detailed + "z017-0004", 9, Meta("z017-0004", 1, 2, "CLEAN_WINDOWS", sealedAt: false), blocked: true);
        // deleted: only the record is left
        os.Add("provenance-tombstones", 0).Docs.Add(JsonNode.Parse("""{"sourceIndex":"provenance-detailed-ep-z017-0001","episodeKey":"z017-0001","zoneId":"017","episodeSeq":1}""")!.AsObject());
        os.Calls.Clear();

        var (got, lines) = await Export(catalog, index);

        Assert.Equal(code, got);
        Assert.Empty(lines);
        Assert.DoesNotContain(os.Calls, c => c.Contains("_search", StringComparison.Ordinal) && c.Contains(index, StringComparison.Ordinal));
    }

    [Fact]
    public async Task ExportIsRefusedAsBusyWhileAnAgingStepRuns()
    {
        var (catalog, os) = Build();
        os.Add(Detailed + "z017-0002", 9, Meta("z017-0002", 1, 2, "MANUAL_CLOSE"), blocked: true);

        catalog.AgingBusy = true;
        Assert.Equal(ExportCodes.Busy, (await Export(catalog, Detailed + "z017-0002")).Code);

        catalog.AgingBusy = false;
        Assert.Null((await Export(catalog, Detailed + "z017-0002")).Code);
    }

    [Fact]
    public async Task ExportFailsBeforeAnyLineWhenTheStoreIsDown()
    {
        var (catalog, os) = Build();
        os.Add(Detailed + "z017-0002", 9, Meta("z017-0002", 1, 2, "MANUAL_CLOSE"), blocked: true);
        var (_, row) = await catalog.PrepareExportAsync(Detailed + "z017-0002", CancellationToken.None);
        os.FailOn.Add("/_search");

        await using var e = catalog.ExportLinesAsync(row!, CancellationToken.None).GetAsyncEnumerator();
        await Assert.ThrowsAsync<HttpRequestException>(async () => await e.MoveNextAsync());
    }

    [Fact]
    public async Task ExportBreaksOffWhenTheIndexIsGoneBetweenPages()
    {
        var (catalog, os) = Build();
        os.Add(Detailed + "z017-0002", 2500, Meta("z017-0002", 1, 2, "MANUAL_CLOSE"), blocked: true);
        var (_, row) = await catalog.PrepareExportAsync(Detailed + "z017-0002", CancellationToken.None);
        var read = 0;

        await Assert.ThrowsAsync<ExportIndexGoneException>(async () =>
        {
            await foreach (var _ in catalog.ExportLinesAsync(row!, CancellationToken.None))
            {
                if (++read == 2)
                {
                    os.Indices.Remove(Detailed + "z017-0002");
                }
            }
        });
        Assert.Equal(1001, read);
    }

    [Theory]
    [InlineData("provenance-detailed-ep-z017-0004", "detailed", "017", 4, "z017-0004")]
    [InlineData("provenance-aged-summary-ep-z031-0012", "aged-summary", "031", 12, "z031-0012")]
    [InlineData("provenance-aged-aggregate-ep-z005-0001", "aged-aggregate", "005", 1, "z005-0001")]
    [InlineData("provenance-detailed-000004", null, null, 0, null)]
    [InlineData("provenance-detailed-ep-all-0003", null, null, 0, null)]
    [InlineData("provenance-summary-000001", null, null, 0, null)]
    [InlineData("provenance-aged-summary-h000003", null, null, 0, null)]
    [InlineData("provenance-tombstones", null, null, 0, null)]
    public void TheNameOfAnEpisodeIndexHoldsItsZoneNumberAndKey(string index, string? kind, string? zone, int seq, string? key)
    {
        var name = EpisodeCatalog.Parse(index);
        Assert.Equal((kind, zone, seq, key), name is null ? (null, null, 0, null) : (name.Kind, name.ZoneId, name.EpisodeSeq, name.EpisodeKey));
    }

    [Fact]
    public void ThePageAndTheSettingsCardsAreWired()
    {
        var web = Path.Combine(TestHelpers.RepoRoot(), "src", "web");
        var settings = File.ReadAllText(Path.Combine(web, "Components", "Pages", "SettingsPage.razor"));
        Assert.Contains("id=\"seal\"", settings, StringComparison.Ordinal);
        Assert.Contains("href=\"/storage\"", settings, StringComparison.Ordinal);
        var program = File.ReadAllText(Path.Combine(web, "Program.cs"));
        Assert.Contains("StorageEndpoints.Map(app);", program, StringComparison.Ordinal);
        var endpoints = File.ReadAllText(Path.Combine(web, "Storage", "StorageEndpoints.cs"));
        Assert.Contains("MapDelete", endpoints, StringComparison.Ordinal);
        Assert.Contains("AddEndpointFilter<LoopbackOnly>()", endpoints, StringComparison.Ordinal);
        Assert.Contains("store_unreachable", endpoints, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(EpisodeStages.Deleted, "OPERATOR", "storage.stage.deleted.OPERATOR")]
    [InlineData(EpisodeStages.Deleted, "AGING", "storage.stage.deleted.AGING")]
    [InlineData(EpisodeStages.Deleted, null, "storage.stage.deleted")]
    [InlineData(EpisodeStages.Detailed, "OPERATOR", "storage.stage.detailed")]
    public void TheStateOfADeletedEpisodeSaysWhoDeletedIt(string stage, string? deletedBy, string key) =>
        Assert.Equal(key, EpisodeStages.LabelKey(stage, deletedBy));

    [Theory]
    [InlineData(EpisodeStages.Writing, 3)]
    [InlineData(EpisodeStages.Sealing, 3)]
    [InlineData(EpisodeStages.Detailed, 3)]
    [InlineData(EpisodeStages.Summary, 2)]
    [InlineData(EpisodeStages.Aggregate, 1)]
    [InlineData(EpisodeStages.Deleted, 0)]
    public void TheFilledBarsAreTheDetailThatRemains(string stage, int bars) =>
        Assert.Equal(bars, EpisodeStages.DetailLeft(stage));

    [Fact]
    public void TheLadderIsDrawnFromTheDetailThatRemainsAndStaysDecorative()
    {
        var page = File.ReadAllText(Path.Combine(TestHelpers.RepoRoot(), "src", "web", "Components", "Pages", "StoragePage.razor"));
        Assert.Matches(@"<span class=""ladder"" aria-hidden=""true"">\s*@for \(var i = 1; i <= EpisodeStages\.FullDetail; i\+\+\)\s*\{\s*<span class=""@\(i <= EpisodeStages\.DetailLeft\(r\.Stage\) \? ""on"" : null\)""></span>", page);
    }

    [Fact]
    public async Task TheRowOfARecordWrittenByTheThirdStepCarriesAging()
    {
        var (catalog, os) = Build();
        os.Add("provenance-tombstones", 0).Docs.Add(JsonNode.Parse("""{"sourceIndex":"provenance-aged-aggregate-ep-z009-0004","episodeKey":"z009-0004","zoneId":"009","episodeSeq":4,"docs":24,"deletedBy":"AGING"}""")!.AsObject());

        var row = Assert.Single(await Rows(catalog));

        Assert.Equal((EpisodeStages.Deleted, "AGING", 24L), (row.Stage, row.DeletedBy, row.Docs));
    }

    [Fact]
    public void TheEpisodeCellOfADeletedRowDoesNotNameTheRecordIndex()
    {
        var page = File.ReadAllText(Path.Combine(TestHelpers.RepoRoot(), "src", "web", "Components", "Pages", "StoragePage.razor"));
        var cell = page[page.IndexOf("<td class=\"episode\">", StringComparison.Ordinal)..];
        cell = cell[..cell.IndexOf("</td>", StringComparison.Ordinal)];
        Assert.Matches(@"if \(r\.Stage != EpisodeStages\.Deleted\)\s*\{\s*<span class=""mono index"" title=""@r\.Index""><span>@IndexHead\(r\.Index\)</span><span>@IndexTail\(r\.Index\)</span></span>\s*\}", cell);
    }

    [Fact]
    public void TheActionCellOfADeletedRowStaysEmpty()
    {
        var page = File.ReadAllText(Path.Combine(TestHelpers.RepoRoot(), "src", "web", "Components", "Pages", "StoragePage.razor"));
        var cell = page[page.IndexOf("<td class=\"act\">", StringComparison.Ordinal)..];
        cell = cell[..cell.IndexOf("</td>", StringComparison.Ordinal)];
        Assert.Matches(@"^<td class=""act"">\s*(@\*.*?\*@\s*)?@if \(r\.Stage != EpisodeStages\.Deleted\)\s*\{[\s\S]*storage\.export[\s\S]*storage\.delete[\s\S]*\}\s*$", cell);
    }
}
