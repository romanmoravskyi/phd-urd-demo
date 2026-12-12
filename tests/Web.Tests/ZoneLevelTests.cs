using System.Net.Http.Json;
using System.Text.Json;
using Demo.Web.Live;
using Demo.Web.SystemView;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Demo.Web.Tests;

/// <summary>
/// The zone level log on records written the way the job writes output.zone-level (tests/Web.Tests/Data/zone-level.jsonl):
/// run r1 raises zones 017 and 031, closes 017 by hand, lowers and lifts the ceiling, defers 040 by the limit and frees its
/// slot; run r2 starts over. Lines are applied one by one, so a test stops where it wants to look.
/// </summary>
public sealed class ZoneLevelTests
{
    private static readonly string[] Lines = File.ReadAllLines(Path.Combine(TestHelpers.RepoRoot(), "tests", "Web.Tests", "Data", "zone-level.jsonl"));

    // line counts that end a step of the file
    private const int TwoZonesRaised = 3;
    private const int ManualClose = 4;
    private const int CeilingDown = 7;
    private const int CeilingUp = 9;
    private const int Deferred = 10;
    private const int CleanWindows = 11;
    private const int SlotFreed = 12;
    private const int Raised = 13;
    private const int SecondStart = 14;

    private static ZoneLevelLog Until(int lines)
    {
        var log = new ZoneLevelLog();
        foreach (var line in Lines.Take(lines))
        {
            Assert.NotNull(log.TryApply(line));
        }
        return log;
    }

    [Fact]
    public void TheFileHasTheLinesTheTestsCountOn() => Assert.Equal(15, Lines.Length);

    [Fact]
    public void AnAnomalyRaisesAZoneToDetailedWithItsEpisode()
    {
        var log = Until(TwoZonesRaised);

        Assert.Equal(["017", "031"], log.Zones.Select(z => z.ZoneId));
        Assert.All(log.Zones, z => Assert.Equal((Levels.Detailed, (string?)null), (z.Level, z.Deferred)));
        var z17 = log.Zones[0];
        Assert.Equal((1, "z017-0001", "inc-z017-0001", 2000L), (z17.EpisodeSeq, z17.EpisodeKey, z17.IncidentId, z17.Since));
        Assert.Equal((Levels.Detailed, Levels.Context), (log.Ceiling, log.StreamLevel));
        Assert.Equal(Levels.Context, log.LevelOf("099"));
    }

    [Fact]
    public void AManualCloseEndsTheZoneAndItFallsBackToTheStreamLevel()
    {
        var log = Until(ManualClose);

        Assert.Equal(["031"], log.Zones.Select(z => z.ZoneId));
        Assert.Equal(Levels.Context, log.LevelOf("017"));
        Assert.Equal(Levels.Detailed, log.LevelOf("031"));
        var close = log.Journal(1).Single();
        Assert.Equal(("MANUAL_CLOSE", "BURST"), (close.Reason, close.CloseReason));
    }

    [Fact]
    public void CleanWindowsEndTheZone()
    {
        var log = Until(CleanWindows);

        Assert.Equal(["040"], log.Zones.Select(z => z.ZoneId));
        Assert.Equal(Levels.Context, log.LevelOf("031"));
    }

    [Fact]
    public void TheCeilingChangesTheStreamLevelAndTheLevelOfAZoneThatHasNoRecordAnyMore()
    {
        var log = Until(CeilingDown);

        // 017 was released with its last record at CONTEXT; the ceiling in force decides now, not that record
        Assert.Equal((Levels.Summary, Levels.Summary), (log.Ceiling, log.StreamLevel));
        Assert.Equal(Levels.Summary, log.LevelOf("017"));
        Assert.Equal(Levels.Summary, log.LevelOf("099"));
        var ceiling = log.Journal(10).Single(c => c.Kind == "CEILING");
        Assert.Equal(("CONTEXT", "SUMMARY", "CEILING_DOWN"), (ceiling.From, ceiling.To, ceiling.Reason));
        // the zone under watch ended its episode and waits for the ceiling
        var z31 = Assert.Single(log.Zones);
        Assert.Equal((Levels.Summary, "CEILING", (int?)null, (string?)null, 5000L), (z31.Level, z31.Deferred, z31.EpisodeSeq, z31.EpisodeKey, z31.Since));

        var up = Until(CeilingUp);
        Assert.Equal((Levels.Detailed, Levels.Context), (up.Ceiling, up.StreamLevel));
        Assert.Equal(Levels.Context, up.LevelOf("017"));
        var back = up.Journal(10).Single(c => c.Kind == "CEILING" && c.Reason == "CEILING_UP");
        Assert.Equal(("SUMMARY", "CONTEXT"), (back.From, back.To));
        var raised = Assert.Single(up.Zones);
        Assert.Equal((Levels.Detailed, (string?)null, 2, "z031-0002"), (raised.Level, raised.Deferred, raised.EpisodeSeq, raised.EpisodeKey));
    }

    [Fact]
    public void ALimitDeferralIsFreedByASlotAndThenRaised()
    {
        var waiting = Until(Deferred).Zones.Single(z => z.ZoneId == "040");
        Assert.Equal((Levels.Context, "LIMIT", (int?)null, 7000L), (waiting.Level, waiting.Deferred, waiting.EpisodeSeq, waiting.Since));

        // the slot record changes nothing about the zone; the raise record that follows does
        var freed = Until(SlotFreed);
        var still = freed.Zones.Single(z => z.ZoneId == "040");
        Assert.Equal((Levels.Context, "LIMIT", 7000L), (still.Level, still.Deferred, still.Since));
        Assert.Equal("SLOT_FREED", freed.Journal(1).Single().Reason);

        var raised = Until(Raised).Zones.Single(z => z.ZoneId == "040");
        Assert.Equal((Levels.Detailed, (string?)null, 1, "z040-0001", 8000L), (raised.Level, raised.Deferred, raised.EpisodeSeq, raised.EpisodeKey, raised.Since));
        Assert.Equal(["ANOMALY", "SLOT_FREED", "CLEAN_WINDOWS"], Until(Raised).Journal(3).Select(c => c.Reason));
    }

    [Fact]
    public void ASecondStartClearsTheStateAndTheOldHistoryDoesNotComeBack()
    {
        var log = Until(SecondStart);

        Assert.Empty(log.Zones);
        var only = Assert.Single(log.Journal(100));
        Assert.Equal(("r2", "START"), (only.RunId, only.Kind));
        Assert.Equal((Levels.Detailed, Levels.Context), (log.Ceiling, log.StreamLevel));
        Assert.Equal(Levels.Context, log.LevelOf("040"));

        var next = Until(Lines.Length);
        Assert.Equal(["017"], next.Zones.Select(z => z.ZoneId));
        Assert.Equal(["ANOMALY", "START"], next.Journal(100).Select(c => c.Reason));
    }

    [Fact]
    public void TheJournalIsNewestFirstAndLimited()
    {
        var log = Until(TwoZonesRaised);

        Assert.Equal([2000L, 3000L], log.Journal(2).Select(c => c.At).Order());
        Assert.Equal(["031", "017"], log.Journal(2).Select(c => c.ZoneId));
        Assert.Equal(3, log.Journal(100).Count);
        Assert.Empty(log.Journal(0));
    }

    [Fact]
    public void AnOffsetBelowTheOneReadMeansARecreatedTopicAndClearsTheLevels()
    {
        var log = Until(TwoZonesRaised);
        Assert.False(log.NoteOffset(0, 0, false));
        Assert.False(log.NoteOffset(0, 2, false));
        Assert.False(log.NoteOffset(0, 3, true), "the end of the partition after the last record");
        Assert.NotEmpty(log.Zones);
        Assert.True(log.NoteOffset(0, 0, true), "a reset run as a script: the new topic is empty");
        Assert.Empty(log.Zones);
        Assert.Empty(log.Journal(100));
        Assert.Null(log.Ceiling);
        Assert.False(log.NoteOffset(0, 0, false), "the first record of the new topic");
    }

    [Fact]
    public void BeforeAnyRecordNothingIsKnown()
    {
        var log = new ZoneLevelLog();

        Assert.Null(log.Ceiling);
        Assert.Null(log.StreamLevel);
        Assert.Null(log.LevelOf("017"));
        Assert.Empty(log.Zones);
    }

    [Theory]
    [InlineData("")]
    [InlineData("not json")]
    [InlineData("{}")]
    [InlineData("""{"kind":"ZONE"}""")]
    [InlineData("""{"kind":"OTHER","from":"A","to":"B","reason":"X","ceiling":"DETAILED"}""")]
    public void TextThatIsNotARecordChangesNothing(string text)
    {
        var log = Until(TwoZonesRaised);

        Assert.Null(log.TryApply(text));
        Assert.Equal(3, log.Journal(100).Count);
        Assert.Equal(2, log.Zones.Count);
    }

    [Fact]
    public void TheJournalKeepsTheNewestThousandRecords()
    {
        var log = new ZoneLevelLog();
        for (var i = 0; i < ZoneLevelLog.Capacity + 5; i++)
        {
            log.Apply(new ZoneLevelChange("r", i, i, "ZONE", "017", "CONTEXT", "CONTEXT", "DEFERRED_LIMIT", "DETAILED", null, null, null, null));
        }

        var all = log.Journal(int.MaxValue);
        Assert.Equal(ZoneLevelLog.Capacity, all.Count);
        Assert.Equal(ZoneLevelLog.Capacity + 4, all[0].ChangeSeq);
    }

    private static async Task<(WebApplication App, HttpClient Client)> StartAsync(ZoneLevelLog log, Action<DemoOptions>? configure = null)
    {
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Services.AddSingleton(TestHelpers.Options(configure));
        builder.Services.AddSingleton(log);
        var app = builder.Build();
        LevelsEndpoints.Map(app);
        await app.StartAsync();
        return (app, app.GetTestClient());
    }

    [Fact]
    public async Task TheZonesRouteGivesTheShapeOfContract8()
    {
        var (app, client) = await StartAsync(Until(CeilingDown));
        await using var _ = app;
        using var __ = client;

        var body = await client.GetFromJsonAsync<JsonElement>("/api/levels/zones");

        Assert.Equal(("SUMMARY", "SUMMARY", 5), (body.GetProperty("ceiling").GetString(), body.GetProperty("streamLevel").GetString(), body.GetProperty("maxDetailed").GetInt32()));
        var z = Assert.Single(body.GetProperty("zones").EnumerateArray().ToList());
        Assert.Equal(["zoneId", "level", "episodeSeq", "episodeKey", "incidentId", "since", "deferred"], z.EnumerateObject().Select(p => p.Name));
        Assert.Equal(("031", "SUMMARY", "CEILING", 5000L), (z.GetProperty("zoneId").GetString(), z.GetProperty("level").GetString(), z.GetProperty("deferred").GetString(), z.GetProperty("since").GetInt64()));
        Assert.Equal(JsonValueKind.Null, z.GetProperty("episodeKey").ValueKind);
    }

    [Fact]
    public async Task TheJournalRouteGivesTheRecordsNewestFirstUpToTheLimit()
    {
        var (app, client) = await StartAsync(Until(TwoZonesRaised));
        await using var _ = app;
        using var __ = client;

        var two = await client.GetFromJsonAsync<JsonElement>("/api/levels/journal?limit=2");
        var all = await client.GetFromJsonAsync<JsonElement>("/api/levels/journal");

        Assert.Equal(["031", "017"], two.EnumerateArray().Select(c => c.GetProperty("zoneId").GetString()));
        Assert.Equal(3, all.GetArrayLength());
        Assert.Equal("START", all[2].GetProperty("kind").GetString());
        Assert.Equal(["runId", "changeSeq", "at", "kind", "zoneId", "from", "to", "reason", "ceiling", "episodeSeq", "episodeKey", "incidentId", "closeReason"],
            all[0].EnumerateObject().Select(p => p.Name));
    }

    [Fact]
    public async Task TheRoutesAnswerBeforeTheFirstRecordAndMaxDetailedComesFromTheSettingsFile()
    {
        var root = TestHelpers.TempRoot();
        Directory.CreateDirectory(Path.Combine(root, "config"));
        File.WriteAllText(Path.Combine(root, "config", "level-settings.json"), """{"mode":"backpressure","zones":{"maxDetailed":7}}""");
        var (app, client) = await StartAsync(new ZoneLevelLog(), o => o.RepoRoot = root);
        await using var _ = app;
        using var __ = client;

        var body = await client.GetFromJsonAsync<JsonElement>("/api/levels/zones");

        Assert.Equal(JsonValueKind.Null, body.GetProperty("ceiling").ValueKind);
        Assert.Equal(7, body.GetProperty("maxDetailed").GetInt32());
        Assert.Empty(body.GetProperty("zones").EnumerateArray());
        Assert.Equal(0, (await client.GetFromJsonAsync<JsonElement>("/api/levels/journal")).GetArrayLength());
    }

    [Theory]
    [InlineData("""{"zones":{"maxDetailed":0}}""")]
    [InlineData("""{"zones":{"maxDetailed":61}}""")]
    [InlineData("""{"zones":{"maxDetailed":"x"}}""")]
    [InlineData("""{"mode":"cpu"}""")]
    [InlineData("{ half")]
    public void AnotherMaxDetailedFallsBackToFive(string file)
    {
        var root = TestHelpers.TempRoot();
        Directory.CreateDirectory(Path.Combine(root, "config"));
        File.WriteAllText(Path.Combine(root, "config", "level-settings.json"), file);

        Assert.Equal(5, LevelsEndpoints.MaxDetailed(new DemoOptions { RepoRoot = root }));
    }
}
