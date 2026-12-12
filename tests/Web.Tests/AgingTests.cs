using System.Text.Json.Nodes;
using Demo.Web.I18n;
using Demo.Web.Live;
using Demo.Web.Scenario;
using Demo.Web.Settings;
using Demo.Web.Storage;
using Demo.Web.SystemView;
using Xunit;

namespace Demo.Web.Tests;

public sealed class AgingTests
{
    /// <summary>The _meta the sealing step leaves on a closed episode index (contract 6.3).</summary>
    private static object Meta(int seq, string closedBy, string zone = "017") => new
    {
        zoneId = zone,
        episodeSeq = seq,
        episodeKey = $"z{zone}-{seq:0000}",
        incidentId = $"inc-z{zone}-0001",
        startedAt = 1000L * seq - 50,
        endedAt = 1000L * seq + 950,
        firstWindowStart = 1000L * seq,
        lastWindowEnd = 1000L * seq + 900,
        closedBy,
        closedByLevel = (string?)null,
        closeReason = (string?)null,
        jobCount = 7,
        storeCount = 7,
        sealedAt = 1
    };

    /// <summary>The incident document that holds an episode: open when no end is given.</summary>
    private static void Incident(FakeAdmin os, string episodeKey, long startedAt, long? endedAt = null)
    {
        var ix = os.Indices.TryGetValue("water-incidents", out var have) ? have : os.Add("water-incidents");
        ix.Docs.Add(JsonNode.Parse(System.Text.Json.JsonSerializer.Serialize(new
        {
            incidentId = "inc-" + episodeKey,
            episodes = new[] { new { episodeKey, startedAt, endedAt } }
        }))!.AsObject());
    }

    /// <summary>A detailed document of a device of an episode (contract 7.1); the fake reads the nested field by its flat name.</summary>
    private static object DeviceDoc(int seq, string device, int window) => new Dictionary<string, object>
    {
        ["docKind"] = "device",
        ["zoneId"] = "017",
        ["episodeSeq"] = seq,
        ["deviceId"] = device,
        ["windowStart"] = 1000L * seq + 60 * window,
        ["windowEnd"] = 1000L * seq + 60 * window + 60,
        ["provenance.readings.uid"] = 11L + window
    };

    /// <summary>The zone document of a window (contract 7.2): no deviceId, so the transform leaves it out.</summary>
    private static object ZoneDoc(int seq, int window) => new
    {
        docKind = "zone",
        zoneId = "017",
        episodeSeq = seq,
        windowStart = 1000L * seq + 60 * window,
        windowEnd = 1000L * seq + 60 * window + 60
    };

    /// <summary>The runner reads the copied operator bodies of deploy/opensearch/aging and the policy file of this checkout.</summary>
    private static (AgingRunner Runner, EpisodeCatalog Catalog, FakeAdmin Os, EventHub Hub) Build()
    {
        var os = new FakeAdmin();
        var opts = TestHelpers.Options(o => o.RepoRoot = TestHelpers.RepoRoot());
        var hub = new EventHub();
        var catalog = new EpisodeCatalog(os, opts);
        var runner = new AgingRunner(os, catalog, hub, opts, TestHelpers.Log<AgingRunner>()) { PollInterval = TimeSpan.Zero };
        return (runner, catalog, os, hub);
    }

    /// <summary>Episode 5 is written, 4 is closed, 3 summarised, 2 in totals, 1 already deleted.</summary>
    private static void Ladder(FakeAdmin os)
    {
        os.Add("provenance-detailed-ep-z017-0005", 4, doc: i => DeviceDoc(5, "d1", i));
        Incident(os, "z017-0005", 5000);
        // two devices with two windows each, and the zone document of each window: the zone documents fall out
        os.Add("provenance-detailed-ep-z017-0004", 6, Meta(4, "SUMMARY"), blocked: true,
            i => i < 4 ? DeviceDoc(4, i < 2 ? "d1" : "d2", i % 2) : ZoneDoc(4, i - 4));
        os.Add("provenance-aged-summary-ep-z017-0003", 3, Meta(3, "NONE"),
            doc: i => new { zoneId = "017", episodeSeq = 3, deviceId = "d" + i, windowStart = 3000 + i, windowEnd = 3060 + i, windowCount = 2, readingCount = 4 });
        os.Add("provenance-aged-aggregate-ep-z017-0002", 2, Meta(2, "RESTART"),
            doc: i => new { zoneId = "017", episodeSeq = 2, deviceId = "d" + i, bucketStart = 0, windowCount = 3, readingCountTotal = 12, firstWindowStart = 2000 + i, lastWindowEnd = 2900 + i });
        os.Add("provenance-tombstones").Docs.Add(JsonNode.Parse("""{"sourceIndex":"provenance-aged-aggregate-ep-z017-0001","firstWindowStart":10,"lastWindowEnd":90}""")!.AsObject());
    }

    [Fact]
    public async Task OneStepMovesEveryClosedEpisodeOneStageAndCarriesTheEpisodeMeta()
    {
        var (runner, catalog, os, _) = Build();
        Ladder(os);

        var r = await runner.StepAsync(CancellationToken.None);

        Assert.NotNull(r);
        Assert.All(r.Items, i => Assert.True(i.Ok, i.Error));
        Assert.Equal(["z017-0004", "z017-0003", "z017-0002"], r.Items.Select(i => i.EpisodeKey));
        Assert.Equal(["provenance-aged-summary-ep-z017-0004", "provenance-aged-aggregate-ep-z017-0003", "provenance-tombstones"], r.Items.Select(i => i.To));
        Assert.Equal(["z017-0001"], r.AlreadyDeleted);

        // sources gone, targets there, the write index untouched, no transform left behind
        Assert.False(os.Indices.ContainsKey("provenance-detailed-ep-z017-0004"));
        Assert.False(os.Indices.ContainsKey("provenance-aged-summary-ep-z017-0003"));
        Assert.False(os.Indices.ContainsKey("provenance-aged-aggregate-ep-z017-0002"));
        Assert.Equal(4, os.Indices["provenance-detailed-ep-z017-0005"].Docs.Count);
        Assert.Empty(os.Transforms);

        // one summary document per device and window of the episode; the zone documents of the two windows fell out and are counted
        var summary = os.Indices["provenance-aged-summary-ep-z017-0004"];
        Assert.Equal(["d1|4000", "d1|4060", "d2|4000", "d2|4060"], summary.Docs.Select(d => $"{d["deviceId"]!.GetValue<string>()}|{d["windowStart"]!.GetValue<double>()}").Order());
        Assert.All(summary.Docs, d => Assert.Equal((1.0, 1.0), (d["windowCount"]!.GetValue<double>(), d["readingCount"]!.GetValue<double>())));
        Assert.Equal(2, r.Items[0].Dropped);

        // the episode _meta went along with every field of contract 6.3
        var meta = summary.Meta!;
        string[] fields = ["zoneId", "episodeSeq", "episodeKey", "incidentId", "startedAt", "endedAt", "firstWindowStart", "lastWindowEnd", "closedBy", "closedByLevel", "closeReason", "jobCount", "storeCount", "sealedAt"];
        Assert.All(fields.Where(f => f is not ("closedByLevel" or "closeReason")), f => Assert.True(meta.ContainsKey(f) && meta[f] is not null, f));
        Assert.Equal(("017", 4, "z017-0004", "SUMMARY", 3000L, 4900L), (meta["zoneId"]!.GetValue<string>(), meta["episodeSeq"]!.GetValue<int>(), meta["episodeKey"]!.GetValue<string>(),
            meta["closedBy"]!.GetValue<string>(), meta["firstWindowStart"]!.GetValue<long>() - 1000, meta["lastWindowEnd"]!.GetValue<long>()));
        Assert.Equal((7, 7), (meta["jobCount"]!.GetValue<int>(), meta["storeCount"]!.GetValue<int>()));
        Assert.NotNull(meta["source"]);
        var listed = (await catalog.ListAsync(null, CancellationToken.None)).Rows.Single(x => x.EpisodeKey == "z017-0004");
        Assert.Equal((7L, 7L, (long?)null), (listed.JobCount, listed.StoreCount, listed.Segments));
        Assert.NotNull(listed.SealedAt);
        var next = os.Indices["provenance-aged-aggregate-ep-z017-0003"].Meta!;
        Assert.Equal(("NONE", "z017-0003", 7), (next["closedBy"]!.GetValue<string>(), next["episodeKey"]!.GetValue<string>(), next["storeCount"]!.GetValue<int>()));

        // the deletion record of contract 7.8: _id the episode key, deleted by aging, the whole ladder
        Assert.Contains("POST /provenance-tombstones/_doc/z017-0002?refresh=true", os.Calls);
        var record = os.Indices["provenance-tombstones"].Docs.Single(d => d["episodeKey"]?.GetValue<string>() == "z017-0002");
        Assert.Equal(("provenance-aged-aggregate-ep-z017-0002", "017", 2, "inc-z017-0001", "RESTART", "AGING", "aggregate", 2L),
            (record["sourceIndex"]!.GetValue<string>(), record["zoneId"]!.GetValue<string>(), record["episodeSeq"]!.GetValue<int>(), record["incidentId"]!.GetValue<string>(),
                record["closedBy"]!.GetValue<string>(), record["deletedBy"]!.GetValue<string>(), record["stageAtDelete"]!.GetValue<string>(), record["docs"]!.GetValue<long>()));
        Assert.Equal((2000L, 2901L), (record["firstWindowStart"]!.GetValue<long>(), record["lastWindowEnd"]!.GetValue<long>() + 0));
        Assert.Equal(["DETAILED", "SUMMARY", "AGGREGATE", "NONE"], record["ladderPath"]!.AsArray().Select(x => x!.GetValue<string>()));
        Assert.True(record["deletedAt"]!.GetValue<long>() > 0);
        Assert.Null(record["policyId"]);

        var rows = (await catalog.ListAsync(null, CancellationToken.None)).Rows;
        Assert.Equal([EpisodeStages.Writing, EpisodeStages.Summary, EpisodeStages.Aggregate, EpisodeStages.Deleted, EpisodeStages.Deleted], rows.Select(x => x.Stage));
        Assert.Equal("RESTART", rows.Single(x => x.EpisodeKey == "z017-0002").ClosedBy);
    }

    [Fact]
    public async Task ThreePressesBringOneEpisodeToItsDeletionRecord()
    {
        var (runner, catalog, os, _) = Build();
        os.Add("provenance-detailed-ep-z017-0001", 2, Meta(1, "SUMMARY"), blocked: true, i => DeviceDoc(1, "d1", i));
        for (var i = 0; i < 3; i++)
        {
            Assert.All((await runner.StepAsync(CancellationToken.None))!.Items, x => Assert.True(x.Ok, x.Error));
        }
        var row = Assert.Single((await catalog.ListAsync(null, CancellationToken.None)).Rows);
        Assert.Equal((EpisodeStages.Deleted, "provenance-tombstones", "SUMMARY"), (row.Stage, row.Index, row.ClosedBy));
        Assert.Equal(["provenance-tombstones"], os.Indices.Keys);
        Assert.Empty((await runner.StepAsync(CancellationToken.None))!.Items);
    }

    [Fact]
    public async Task ARepeatedThirdStepWritesTheSameRecordOnceMore()
    {
        var (runner, catalog, os, _) = Build();
        os.Add("provenance-aged-aggregate-ep-z017-0001", 2, Meta(1, "SUMMARY"),
            doc: i => new { zoneId = "017", episodeSeq = 1, deviceId = "d" + i, bucketStart = 0, windowCount = 1, readingCountTotal = 4, firstWindowStart = 1000 + i, lastWindowEnd = 1900 + i });
        // the DELETE fails after the record is written: the episode stays where it was
        os.FailOn.Add("DELETE /provenance-aged-aggregate-ep-z017-0001");
        var first = Assert.Single((await runner.StepAsync(CancellationToken.None))!.Items);
        Assert.False(first.Ok);
        Assert.True(os.Indices.ContainsKey("provenance-aged-aggregate-ep-z017-0001"));

        os.FailOn.Clear();
        var second = Assert.Single((await runner.StepAsync(CancellationToken.None))!.Items);

        Assert.True(second.Ok, second.Error);
        // both writes address the record by the episode key, so the store holds one record
        Assert.Equal(2, os.Calls.Count(c => c == "POST /provenance-tombstones/_doc/z017-0001?refresh=true"));
        Assert.Equal(EpisodeStages.Deleted, Assert.Single((await catalog.ListAsync(null, CancellationToken.None)).Rows).Stage);
    }

    [Fact]
    public async Task ZoneDocumentsWithoutADeviceAreCountedWhenTheTransformDropsThem()
    {
        var (runner, catalog, os, _) = Build();
        os.Add("provenance-detailed-ep-z017-0001", 3, Meta(1, "SUMMARY"), blocked: true,
            i => i == 0 ? ZoneDoc(1, 0) : DeviceDoc(1, "d" + i, 0));
        var item = Assert.Single((await runner.StepAsync(CancellationToken.None))!.Items);
        Assert.True(item.Ok, item.Error);
        Assert.Equal(1, item.Dropped);
        Assert.Equal(2, os.Indices["provenance-aged-summary-ep-z017-0001"].Docs.Count);
        Assert.Equal((3L, 1L), (item.DocsBefore, item.ZoneDocs));
        var meta = os.Indices["provenance-aged-summary-ep-z017-0001"].Meta!;
        Assert.Equal((3L, 1L), (meta["docsBeforeD1"]!.GetValue<long>(), meta["zoneDocsNotCarried"]!.GetValue<long>()));
        Assert.Equal("z017-0001", meta["episodeKey"]!.GetValue<string>());

        // the catalog row of the summarised episode reads both numbers back
        var row = Assert.Single((await catalog.ListAsync(null, CancellationToken.None)).Rows);
        Assert.Equal((2L, 3L, 1L), (row.Docs, row.DocsBeforeD1, row.ZoneDocsNotCarried));
    }

    [Fact]
    public void TheResultLineHasTheZoneSentenceOnlyWhenStepD1LeftZoneRecordsBehind()
    {
        static AgingItem Item(string key, long before, long zone) => new(key, "a", "b", EpisodeStages.Detailed, EpisodeStages.Summary, true, zone, null, before, zone);
        Assert.Equal((0L, 0L), Demo.Web.Components.Settings.AgingCard.ZoneDocs(new AgingResult(0, 0, [Item("z017-0001", 0, 0)], [])));
        // summed over every episode of step D1, also one without zone-level records; a failed episode and step D2 do not count
        var failed = new AgingItem("z017-0004", "a", "a", EpisodeStages.Detailed, EpisodeStages.Detailed, false, 0, "x", 50, 4);
        var d2 = new AgingItem("z017-0005", "b", "c", EpisodeStages.Summary, EpisodeStages.Aggregate, true, 0, null);
        Assert.Equal((8L, 81L), Demo.Web.Components.Settings.AgingCard.ZoneDocs(new AgingResult(0, 0, [Item("z017-0002", 40, 5), Item("z017-0001", 32, 3), Item("z017-0003", 9, 0), failed, d2], [])));
        var en = Texts("en");
        var uk = Texts("uk");
        Assert.Equal("Zone-level records without a device are not carried over: 8 of 72.", en["settings.aging.zoneDocs"].Replace("{n}", "8").Replace("{total}", "72"));
        Assert.Contains("{n}", uk["settings.aging.zoneDocs"], StringComparison.Ordinal);
        Assert.Contains("{total}", uk["storage.docs.afterD1"], StringComparison.Ordinal);
        Assert.Contains("Step D1", en["settings.aging.help"], StringComparison.Ordinal);
    }

    private static Dictionary<string, string> Texts(string lang) =>
        System.Text.Json.JsonSerializer.Deserialize<Dictionary<string, string>>(File.ReadAllText(Path.Combine(TestHelpers.RepoRoot(), "src", "web", "I18n", $"{lang}.json")))!;

    [Fact]
    public async Task TheTransformsRunWithTheGroupsOfContract37()
    {
        var (runner, _, os, _) = Build();
        os.Add("provenance-detailed-ep-z017-0001", 2, Meta(1, "SUMMARY"), blocked: true, i => DeviceDoc(1, "d1", i));
        os.Add("provenance-aged-summary-ep-z017-0002", 2, Meta(2, "SUMMARY"),
            doc: i => new { zoneId = "017", episodeSeq = 2, deviceId = "d1", windowStart = 100 + i, windowEnd = 160 + i, windowCount = 1, readingCount = 2 });
        var seen = new Dictionary<string, JsonNode>();
        os.OnExplain = () =>
        {
            foreach (var (id, t) in os.Transforms)
            {
                seen[id] = t.DeepClone();
            }
        };
        Assert.All((await runner.StepAsync(CancellationToken.None))!.Items, x => Assert.True(x.Ok, x.Error));

        string[] Groups(string id) => seen[id]["groups"]!.AsArray().Select(g => g!.AsObject().First().Value!["source_field"]!.GetValue<string>()).ToArray();
        Assert.Equal(["zoneId", "episodeSeq", "deviceId", "windowStart"], Groups("demo-aging-r1-z017-0001"));
        Assert.Equal(["zoneId", "episodeSeq", "deviceId", "windowStart"], Groups("demo-aging-r2-z017-0002"));
        Assert.Equal("provenance-detailed-ep-z017-0001", seen["demo-aging-r1-z017-0001"]["source_index"]!.GetValue<string>());
        Assert.Equal("provenance-aged-summary-ep-z017-0001", seen["demo-aging-r1-z017-0001"]["target_index"]!.GetValue<string>());
        Assert.Equal("provenance-aged-aggregate-ep-z017-0002", seen["demo-aging-r2-z017-0002"]["target_index"]!.GetValue<string>());
        Assert.Contains("readingCount", seen["demo-aging-r1-z017-0001"]["aggregations"]!.AsObject().Select(x => x.Key));
        Assert.Equal("deviceId", seen["demo-aging-r1-z017-0001"]["data_selection_query"]!["exists"]!["field"]!.GetValue<string>());
        Assert.Contains("windowCount", seen["demo-aging-r2-z017-0002"]["aggregations"]!.AsObject().Select(x => x.Key));
    }

    [Fact]
    public void TheFilesOfTheOperatorsDoNotMentionTheSharedBlock()
    {
        var dir = Path.Combine(TestHelpers.RepoRoot(), "deploy", "opensearch", "aging");
        foreach (var file in new[] { "transform.r1-summary.json", "transform.r2-aggregate.json", "target-index.aged-summary.json", "target-index.aged-aggregate.json", "update.r1-counts.json", "update.r2-bucket-end.json" })
        {
            var text = File.ReadAllText(Path.Combine(dir, file));
            Assert.DoesNotContain("sharedSubgraphRef", text, StringComparison.Ordinal);
            Assert.DoesNotContain("sensorId", text, StringComparison.Ordinal);
            Assert.Contains(file.StartsWith("update.", StringComparison.Ordinal) ? "episodeSeq" : "zoneId", text, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task TheSecondStepUsesTheBucketOfThePolicy()
    {
        var (runner, _, os, _) = Build();
        os.Add("provenance-aged-summary-ep-z017-0001", 2, Meta(1, "SUMMARY"),
            doc: i => new { zoneId = "017", episodeSeq = 1, deviceId = "d1", windowStart = 100 + i, windowEnd = 160 + i, windowCount = 1, readingCount = 2 });
        string? interval = null;
        os.OnExplain = () => interval ??= os.Transforms.Values.Single()["groups"]!.AsArray()
            .Select(g => g!["date_histogram"]?["fixed_interval"]?.GetValue<string>()).Single(v => v is not null);
        Assert.True(Assert.Single((await runner.StepAsync(CancellationToken.None))!.Items).Ok);
        var policy = SystemEndpoints.LoadPolicy(Path.Combine(TestHelpers.RepoRoot(), "config", "aging-policy.json"));
        Assert.Equal("5m", policy.AggregateInterval);
        Assert.Equal("300s", interval);
    }

    [Fact]
    public async Task TheTransformScheduleStartsAboutFiftySevenSecondsAgo()
    {
        var (runner, _, os, _) = Build();
        os.Add("provenance-aged-summary-ep-z017-0001", 2, Meta(1, "SUMMARY"),
            doc: i => new { zoneId = "017", episodeSeq = 1, deviceId = "d1", windowStart = 100 + i, windowEnd = 160 + i, windowCount = 1, readingCount = 2 });
        long? start = null;
        os.OnExplain = () => start ??= os.Transforms.Values.Single()["schedule"]!["interval"]!["start_time"]!.GetValue<long>();
        var before = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        Assert.True(Assert.Single((await runner.StepAsync(CancellationToken.None))!.Items).Ok);
        var after = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        Assert.NotNull(start);
        Assert.InRange(start.Value, before - 57_000, after - 57_000);
    }

    [Fact]
    public async Task ASecondPressWhileAStepRunsStartsNothing()
    {
        var (runner, _, os, _) = Build();
        os.Add("provenance-detailed-ep-z017-0001", 1, Meta(1, "SUMMARY"), blocked: true, i => DeviceDoc(1, "d1", i));
        AgingResult? second = new(0, 0, [], []);
        var runningSeen = false;
        os.OnExplain = () =>
        {
            runningSeen = runner.Running;
            second = runner.StepAsync(CancellationToken.None).Result;
        };
        Assert.NotNull(await runner.StepAsync(CancellationToken.None));
        Assert.True(runningSeen);
        Assert.Null(second);
        Assert.False(runner.Running);
    }

    [Fact]
    public async Task AFailedStepLeavesTheEpisodeOnItsStageAndNamesTheIndex()
    {
        var (runner, catalog, os, hub) = Build();
        os.Add("provenance-detailed-ep-z017-0002", 1, Meta(2, "NONE"), blocked: true, i => DeviceDoc(2, "d1", i));
        os.Add("provenance-aged-summary-ep-z017-0001", 1, Meta(1, "SUMMARY"), doc: _ => new { zoneId = "017", episodeSeq = 1, deviceId = "d1", windowStart = 1, windowCount = 1, readingCount = 1 });
        os.FailOn.Add("PUT /_plugins/_transform/demo-aging-r1-z017-0002");
        var events = new List<object>();
        using var sub = hub.Subscribe(e => events.Add(e.Payload));

        var r = (await runner.StepAsync(CancellationToken.None))!;

        var failed = r.Items.Single(i => i.EpisodeKey == "z017-0002");
        Assert.False(failed.Ok);
        Assert.Equal("provenance-detailed-ep-z017-0002", failed.From);
        Assert.True(r.Items.Single(i => i.EpisodeKey == "z017-0001").Ok);
        Assert.True(os.Indices.ContainsKey("provenance-detailed-ep-z017-0002"));
        Assert.False(os.Indices.ContainsKey("provenance-aged-summary-ep-z017-0002"));
        var rows = (await catalog.ListAsync(null, CancellationToken.None)).Rows;
        Assert.Equal(EpisodeStages.Detailed, rows.Single(x => x.EpisodeKey == "z017-0002").Stage);
        Assert.Same(r, events.Last());
    }

    [Fact]
    public async Task OnlyClosedEpisodesMove()
    {
        var (runner, _, os, _) = Build();
        // written: not blocked, the incident has no end for it
        os.Add("provenance-detailed-ep-z017-0003", 1);
        Incident(os, "z017-0003", 3000);
        // blocked, but the sealing step did not finish: no sealedAt
        os.Add("provenance-detailed-ep-z017-0002", 1, new { zoneId = "017", episodeSeq = 2, firstWindowStart = 1, lastWindowEnd = 2 }, blocked: true);
        // not blocked and the episode has ended: still being sealed
        os.Add("provenance-detailed-ep-z017-0001", 1);
        Incident(os, "z017-0001", 1000, 1900);
        var r = (await runner.StepAsync(CancellationToken.None))!;
        Assert.Empty(r.Items);
        Assert.DoesNotContain(os.Calls, c => c.StartsWith("PUT", StringComparison.Ordinal) || c.StartsWith("DELETE", StringComparison.Ordinal));
    }

    [Fact]
    public void TheTextsNameNoDurationAndNoMeterAndTheZoneChipHasAStyle()
    {
        var root = TestHelpers.RepoRoot();
        foreach (var lang in new[] { "en", "uk" })
        {
            var texts = System.Text.Json.JsonSerializer.Deserialize<Dictionary<string, string>>(File.ReadAllText(Path.Combine(root, "src", "web", "I18n", $"{lang}.json")))!;
            Assert.DoesNotContain("{s}", texts["settings.aging.result"], StringComparison.Ordinal);
            Assert.DoesNotContain("{s}", texts["storage.step.title"], StringComparison.Ordinal);
            Assert.DoesNotContain("лічильник", texts["settings.aging.stage.R2"], StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("meter", texts["settings.aging.stage.R2"], StringComparison.OrdinalIgnoreCase);
        }
        var css = File.ReadAllText(Path.Combine(root, "src", "web", "wwwroot", "css", "app.css"));
        Assert.Contains(".chip[data-tone=\"accent\"]", css, StringComparison.Ordinal);
    }

    [Fact]
    public void AnAgeIsWrittenWithItsUnitAndAMissingOneAsADash()
    {
        var t = new Translations(Path.Combine(TestHelpers.RepoRoot(), "src", "web", "I18n"));
        string Age(string? a, string lang) => Fmt.Age(a, code => t.Get(lang, "unit." + code), lang);
        Assert.Equal("1 d", Age("1d", "en"));
        Assert.Equal("1 дн.", Age("1d", "uk"));
        Assert.Equal("12 h", Age("12h", "en"));
        Assert.Equal("12 год", Age("12h", "uk"));
        Assert.Equal("30 min", Age("30m", "en"));
        Assert.Equal("30 хв", Age("30m", "uk"));
        Assert.Equal(Fmt.Dash, Age(null, "en"));
        Assert.Equal(Fmt.Dash, Age("", "en"));
        Assert.Equal(Fmt.Dash, Age("soon", "uk"));
    }

    [Fact]
    public void TheCardAsksForTheAgeAndManualRunKeysAndBothLanguagesHaveThem()
    {
        var root = TestHelpers.RepoRoot();
        var card = File.ReadAllText(Path.Combine(root, "src", "web", "Components", "Settings", "AgingCard.razor"));
        Assert.Contains("settings.aging.stage.age", card, StringComparison.Ordinal);
        Assert.Contains("settings.aging.manual", card, StringComparison.Ordinal);
        foreach (var lang in new[] { "en", "uk" })
        {
            var texts = System.Text.Json.JsonSerializer.Deserialize<Dictionary<string, string>>(File.ReadAllText(Path.Combine(root, "src", "web", "I18n", $"{lang}.json")))!;
            Assert.Contains("{age}", texts["settings.aging.stage.age"], StringComparison.Ordinal);
            Assert.False(string.IsNullOrWhiteSpace(texts["settings.aging.manual"]));
        }
    }

    [Fact]
    public async Task ClearForgetsTheLastResultAndTheProgressAndPublishesAgingOnce()
    {
        var (runner, _, os, hub) = Build();
        Ladder(os);
        await runner.StepAsync(CancellationToken.None);
        Assert.NotNull(runner.Last);
        var events = new List<string>();
        using var sub = hub.Subscribe(e => events.Add(e.Name));

        runner.Clear();

        Assert.Null(runner.Last);
        Assert.Equal(new AgingProgress(0, 0), runner.Progress);
        Assert.Equal(["aging"], events);
    }

    [Fact]
    public async Task AClearDuringAStepKeepsItsProgressAndLeavesNoResultLine()
    {
        var (runner, _, os, hub) = Build();
        Ladder(os);
        AgingProgress? atClear = null;
        var cleared = false;
        using var sub = hub.Subscribe(e =>
        {
            if (!cleared && e.Payload is AgingProgress { Done: 1 })
            {
                cleared = true;
                runner.Clear();
                atClear = runner.Progress;
            }
        });

        var r = await runner.StepAsync(CancellationToken.None);

        Assert.NotNull(r);
        Assert.Equal(1, atClear!.Done);
        Assert.Equal(3, atClear.Total);
        Assert.Null(runner.Last);
    }

    [Fact]
    public async Task AStandResetClearsTheAgingResultLine()
    {
        var (runner, _, os, hub) = Build();
        Ladder(os);
        await runner.StepAsync(CancellationToken.None);
        Assert.NotNull(runner.Last);
        var events = new List<string>();
        using var sub = hub.Subscribe(e => events.Add(e.Name));
        var opts = TestHelpers.Options();
        var service = new ScenarioService(new FakeProcessRunner(), new FakeToxiproxy(), new ScenarioConfig(opts), new LevelSettingsStore(opts),
            new Timeline(hub), new LevelLog(), new SystemState(hub), hub, new AlertFeedGate(), opts, TestHelpers.Log<ScenarioService>(), aging: runner);

        await service.RunAsync(ScenarioActions.Reset, CancellationToken.None);

        Assert.Null(runner.Last);
        Assert.Contains("aging", events);
    }

    [Fact]
    public void TheCardIsWiredAndThePreparedSnapshotIsGone()
    {
        var root = TestHelpers.RepoRoot();
        Assert.Contains("<AgingCard />", File.ReadAllText(Path.Combine(root, "src", "web", "Components", "Pages", "SettingsPage.razor")), StringComparison.Ordinal);
        Assert.Contains("/aging/step", File.ReadAllText(Path.Combine(root, "src", "web", "Storage", "StorageEndpoints.cs")), StringComparison.Ordinal);
        Assert.False(File.Exists(Path.Combine(root, "scripts", "Build-History-Snapshot.ps1")));
        foreach (var file in new[] { "scripts/Reset-Demo.ps1", "scripts/Start-Demo.ps1", "deploy/docker-compose.yml" })
        {
            var text = File.ReadAllText(Path.Combine(root, file));
            Assert.DoesNotContain("path.repo", text, StringComparison.Ordinal);
            Assert.DoesNotContain("_restore", text, StringComparison.Ordinal);
            Assert.DoesNotContain("data/snapshot", text, StringComparison.Ordinal);
        }
    }
}
