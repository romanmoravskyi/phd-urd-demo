using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Demo.Web.Incidents;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Demo.Web.Tests;

public sealed class WindowProvenanceTests
{
    private const string Ep1 = "provenance-detailed-ep-z017-0001";
    private const string Ep2 = "provenance-detailed-ep-z017-0002";
    private const long Minute = 60_000;

    private sealed record Rig(WebApplication App, FakeOpenSearch Os, HttpClient Client) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            Client.Dispose();
            await App.DisposeAsync();
        }
    }

    private static async Task<Rig> StartAsync(Action<FakeOpenSearch> seed)
    {
        var os = new FakeOpenSearch();
        seed(os);
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Services.AddSingleton(TestHelpers.Options());
        builder.Services.AddSingleton<Demo.Web.Infrastructure.IOpenSearchClient>(os);
        builder.Services.AddSingleton<IncidentStore>();
        builder.Services.AddSingleton<WindowProvenance>();
        var app = builder.Build();
        IncidentEndpoints.Map(app);
        await app.StartAsync();
        return new Rig(app, os, app.GetTestClient());
    }

    /// <summary>An incident with two episodes: windows 10–12 and 20–22 (minutes), the second one still open when endedAt is null.</summary>
    private static void Incident(FakeOpenSearch os, bool secondEpisodeListed = true)
    {
        var episodes = new List<object> { new { episodeKey = "z017-0001", episodeSeq = 1, index = Ep1, startedAt = 10 * Minute, endedAt = 12 * Minute } };
        if (secondEpisodeListed)
        {
            episodes.Add(new { episodeKey = "z017-0002", episodeSeq = 2, index = Ep2, startedAt = 20 * Minute, endedAt = (long?)null });
        }
        os.Add("water-incidents", "inc-z017-0001", new { incidentId = "inc-z017-0001", zoneId = "017", districtId = "02", status = "OPEN", openedAt = 9 * Minute, updatedAt = 1, episodes });
    }

    private static void WindowResult(FakeOpenSearch os, long start, string level) =>
        os.Add("zone-windows.aggregated", $"run1-017-{start + Minute}", new { zoneId = "017", runId = "run1", level, windowStart = start, windowEnd = start + Minute, zoneMean = 4.0 });

    private static void DeviceDoc(FakeOpenSearch os, string index, string device, long start, string incidentId = "inc-z017-0001")
    {
        os.Add(index, $"run1-z017-0001-{device}-{start + Minute}", new
        {
            docKind = "device",
            level = "DETAILED",
            runId = "run1",
            zoneId = "017",
            incidentId,
            episodeKey = "z017-0001",
            deviceId = device,
            typeId = "PT-NET",
            kind = "pressure",
            unit = "bar",
            windowStart = start,
            windowEnd = start + Minute,
            readingCount = 2,
            usedCount = 1,
            avg = 3.9,
            min = 3.8,
            max = 4.0,
            registryVersions = new[] { new { version = 41 }, new { version = 42 } },
            provenance = new
            {
                readings = new object[]
                {
                    new { uid = 1, timestamp = start + 1000, rawValue = 390000.0, rawUnit = "Pa", factor = 0.00001, convertedValue = 3.9, calibrationOffset = 0.02, value = 3.92, registryVersion = 42, flag = "OK", excludedReason = (string?)null },
                    new { uid = 2, timestamp = start + 3000, rawValue = 2000000.0, rawUnit = "Pa", factor = 0.00001, convertedValue = 20.0, calibrationOffset = 0.02, value = 20.02, registryVersion = 42, flag = "UNUSABLE", excludedReason = "RANGE" }
                }
            }
        });
    }

    private static async Task<(HttpStatusCode Status, JsonElement Body)> GetAsync(Rig rig, long start, string id = "inc-z017-0001")
    {
        using var r = await rig.Client.GetAsync($"/api/incidents/{id}/windows/{start}");
        return (r.StatusCode, await r.Content.ReadFromJsonAsync<JsonElement>());
    }

    [Fact]
    public async Task ADetailedWindowAnswersWithTheDevicesOfTheEpisodeIndex()
    {
        await using var rig = await StartAsync(os =>
        {
            Incident(os);
            WindowResult(os, 10 * Minute, "DETAILED");
            DeviceDoc(os, Ep1, "P-017-1", 10 * Minute);
            DeviceDoc(os, Ep1, "F-017", 10 * Minute);
            DeviceDoc(os, Ep1, "P-017-1", 11 * Minute);
        });

        var (status, body) = await GetAsync(rig, 10 * Minute);

        Assert.Equal(HttpStatusCode.OK, status);
        Assert.Equal("detailed", body.GetProperty("answer").GetString());
        Assert.Equal("DETAILED", body.GetProperty("level").GetString());
        Assert.Equal(Ep1, body.GetProperty("index").GetString());
        Assert.Equal("017", body.GetProperty("zoneId").GetString());
        Assert.Equal(11 * Minute, body.GetProperty("windowEnd").GetInt64());
        var devices = body.GetProperty("devices");
        Assert.Equal(["F-017", "P-017-1"], devices.EnumerateArray().Select(d => d.GetProperty("deviceId").GetString()));
        var p = devices[1];
        Assert.Equal(2, p.GetProperty("readingCount").GetInt32());
        Assert.Equal(42, p.GetProperty("registryVersion").GetInt32());
        Assert.Equal(1, p.GetProperty("flags").GetProperty("OK").GetInt32());
        Assert.Equal(1, p.GetProperty("flags").GetProperty("UNUSABLE").GetInt32());
        var readings = p.GetProperty("readings");
        Assert.Equal(390000.0, readings[0].GetProperty("rawValue").GetDouble());
        Assert.Equal(0.02, readings[0].GetProperty("calibrationOffset").GetDouble());
        Assert.Equal("RANGE", readings[1].GetProperty("excludedReason").GetString());
        Assert.False(body.TryGetProperty("context", out _));
        Assert.False(body.TryGetProperty("summary", out _));
    }

    [Fact]
    public async Task AWindowOfTheSecondEpisodeReadsTheSecondIndex()
    {
        await using var rig = await StartAsync(os =>
        {
            Incident(os);
            WindowResult(os, 20 * Minute, "DETAILED");
            DeviceDoc(os, Ep2, "P-017-1", 20 * Minute);
            DeviceDoc(os, Ep1, "P-017-2", 20 * Minute);
        });

        var (_, body) = await GetAsync(rig, 20 * Minute);

        Assert.Equal(Ep2, body.GetProperty("index").GetString());
        Assert.Equal(["P-017-1"], body.GetProperty("devices").EnumerateArray().Select(d => d.GetProperty("deviceId").GetString()));
    }

    [Fact]
    public async Task AnEpisodeTheIncidentDocumentDoesNotListYetIsFoundByThePattern()
    {
        await using var rig = await StartAsync(os =>
        {
            Incident(os, secondEpisodeListed: false);
            WindowResult(os, 20 * Minute, "DETAILED");
            DeviceDoc(os, Ep2, "P-017-1", 20 * Minute);
        });

        var (_, body) = await GetAsync(rig, 20 * Minute);

        Assert.Equal("detailed", body.GetProperty("answer").GetString());
        Assert.Equal(Ep2, body.GetProperty("index").GetString());
    }

    [Fact]
    public async Task AWindowOfAnEarlierIncidentIsNotAnsweredFromItsEpisode()
    {
        const string earlier = "provenance-detailed-ep-z017-0009";
        await using var rig = await StartAsync(os =>
        {
            os.Add("water-incidents", "inc-z017-0002", new
            {
                incidentId = "inc-z017-0002",
                zoneId = "017",
                status = "CLOSED",
                openedAt = 20 * Minute,
                closedAt = 25 * Minute,
                episodes = new[] { new { episodeKey = "z017-0002", episodeSeq = 2, index = Ep2, startedAt = 21 * Minute, endedAt = (long?)(25 * Minute) } }
            });
            WindowResult(os, 19 * Minute, "DETAILED");
            DeviceDoc(os, earlier, "P-017-1", 19 * Minute, incidentId: "inc-z017-0001");
        });

        var (_, body) = await GetAsync(rig, 19 * Minute, "inc-z017-0002");

        Assert.Equal("none", body.GetProperty("answer").GetString());
        Assert.False(body.TryGetProperty("index", out _));
    }

    [Fact]
    public async Task AWindowOfAnEarlierIncidentWhoseEpisodeHasAgedNamesItsStage()
    {
        await using var rig = await StartAsync(os =>
        {
            os.Add("water-incidents", "inc-z017-0001", new
            {
                incidentId = "inc-z017-0001",
                zoneId = "017",
                status = "CLOSED",
                openedAt = 17 * Minute,
                closedAt = 20 * Minute,
                episodes = new[] { new { episodeKey = "z017-0001", episodeSeq = 1, index = Ep1, startedAt = 18 * Minute, endedAt = (long?)(20 * Minute) } }
            });
            os.Add("water-incidents", "inc-z017-0002", new
            {
                incidentId = "inc-z017-0002",
                zoneId = "017",
                status = "CLOSED",
                openedAt = 20 * Minute,
                closedAt = 25 * Minute,
                episodes = new[] { new { episodeKey = "z017-0002", episodeSeq = 2, index = Ep2, startedAt = 21 * Minute, endedAt = (long?)(25 * Minute) } }
            });
            WindowResult(os, 19 * Minute, "DETAILED");
            os.Add("provenance-aged-summary-ep-z017-0001", "s1", new { zoneId = "017", episodeSeq = 1, deviceId = "P-017-1", windowStart = 19 * Minute, readingCount = 3 });
        });

        var (_, body) = await GetAsync(rig, 19 * Minute, "inc-z017-0002");

        Assert.Equal("moved", body.GetProperty("answer").GetString());
        Assert.Equal("summary", body.GetProperty("stage").GetString());
        var rows = body.GetProperty("summaryRecords");
        Assert.Equal(1, rows.GetArrayLength());
        Assert.Equal(3, rows[0].GetProperty("readingCount").GetInt32());
    }

    [Fact]
    public async Task AnAgedWindowWithoutSummaryRecordsAnswersWithAnEmptyList()
    {
        await using var rig = await StartAsync(os =>
        {
            Incident(os);
            WindowResult(os, 10 * Minute, "DETAILED");
            os.Add("provenance-aged-summary-ep-z017-0001", "s2", new { zoneId = "017", episodeSeq = 1, deviceId = "P-017-1", windowStart = 11 * Minute, readingCount = 99 });
        });

        var (_, body) = await GetAsync(rig, 10 * Minute);

        Assert.Equal("summary", body.GetProperty("stage").GetString());
        Assert.Equal(0, body.GetProperty("summaryRecords").GetArrayLength());
    }

    [Fact]
    public async Task ADetailedWindowWhoseDocumentsAreNotWrittenYetIsPending()
    {
        await using var rig = await StartAsync(os =>
        {
            Incident(os);
            WindowResult(os, 10 * Minute, "DETAILED");
        });

        var (status, body) = await GetAsync(rig, 10 * Minute);

        Assert.Equal(HttpStatusCode.OK, status);
        Assert.Equal("pending", body.GetProperty("answer").GetString());
        Assert.Equal("DETAILED", body.GetProperty("level").GetString());
        Assert.False(body.TryGetProperty("devices", out _));
    }

    [Fact]
    public async Task ADetailedWindowOfADeletedEpisodeIsMovedNotPending()
    {
        await using var rig = await StartAsync(os =>
        {
            Incident(os);
            WindowResult(os, 10 * Minute, "DETAILED");
            os.Add("provenance-tombstones", "z017-0001", new
            {
                episodeKey = "z017-0001",
                zoneId = "017",
                episodeSeq = 1,
                deletedBy = "OPERATOR",
                stageAtDelete = "aggregate",
                deletedAt = 99 * Minute,
                docs = 12,
                firstWindowStart = 10 * Minute,
                lastWindowEnd = 12 * Minute,
                closedBy = "CLEAN_WINDOWS",
                ladderPath = new[] { "DETAILED", "SUMMARY", "AGGREGATE", "NONE" }
            });
        });

        var (_, body) = await GetAsync(rig, 10 * Minute);

        Assert.Equal("moved", body.GetProperty("answer").GetString());
        Assert.Equal("deleted", body.GetProperty("stage").GetString());
        var audit = body.GetProperty("audit");
        Assert.Equal("OPERATOR", audit.GetProperty("deletedBy").GetString());
        Assert.Equal("aggregate", audit.GetProperty("stageAtDelete").GetString());
        Assert.Equal(99 * Minute, audit.GetProperty("deletedAt").GetInt64());
        Assert.Equal(12, audit.GetProperty("docs").GetInt32());
        Assert.Equal("CLEAN_WINDOWS", audit.GetProperty("closedBy").GetString());
        Assert.Equal(4, audit.GetProperty("ladderPath").GetArrayLength());
    }

    [Fact]
    public async Task ADetailedWindowOfAnAgedEpisodeNamesItsStage()
    {
        await using var rig = await StartAsync(os =>
        {
            Incident(os);
            WindowResult(os, 10 * Minute, "DETAILED");
            os.Add("provenance-aged-summary-ep-z017-0001", "s1", new
            {
                zoneId = "017",
                episodeSeq = 1,
                deviceId = "P-017-1",
                windowStart = 10 * Minute,
                readingCount = 7,
                minReadingValue = 3.5,
                maxReadingValue = 4.5,
                minReadingTimestamp = 10 * Minute + 1000,
                maxReadingTimestamp = 11 * Minute - 1000
            });
            os.Add("provenance-aged-summary-ep-z017-0001", "s2", new { zoneId = "017", episodeSeq = 1, deviceId = "P-017-1", windowStart = 11 * Minute, readingCount = 99 });
        });

        var (_, body) = await GetAsync(rig, 10 * Minute);

        Assert.Equal("moved", body.GetProperty("answer").GetString());
        Assert.Equal("summary", body.GetProperty("stage").GetString());
        var rows = body.GetProperty("summaryRecords");
        Assert.Equal(1, rows.GetArrayLength());
        Assert.Equal("P-017-1", rows[0].GetProperty("deviceId").GetString());
        Assert.Equal(7, rows[0].GetProperty("readingCount").GetInt32());
        Assert.Equal(3.5, rows[0].GetProperty("minValue").GetDouble());
        Assert.Equal(4.5, rows[0].GetProperty("maxValue").GetDouble());
        Assert.Equal(10 * Minute + 1000, rows[0].GetProperty("minTime").GetInt64());
    }

    [Fact]
    public async Task ADetailedWindowOfAnAggregatedEpisodeAnswersFromItsTimeBucket()
    {
        await using var rig = await StartAsync(os =>
        {
            Incident(os);
            WindowResult(os, 10 * Minute, "DETAILED");
            os.Add("provenance-aged-aggregate-ep-z017-0001", "a1", new
            {
                zoneId = "017",
                episodeSeq = 1,
                deviceId = "P-017-1",
                bucketStart = 10 * Minute,
                bucketEnd = 15 * Minute,
                windowCount = 2,
                readingCountTotal = 14,
                minReadingValue = 3.5,
                maxReadingValue = 4.5
            });
            os.Add("provenance-aged-aggregate-ep-z017-0001", "a2", new { zoneId = "017", episodeSeq = 1, deviceId = "P-017-1", bucketStart = 15 * Minute, bucketEnd = 20 * Minute, windowCount = 9 });
            os.Add("provenance-aged-aggregate-ep-z017-0001", "a0", new { zoneId = "017", episodeSeq = 1, deviceId = "P-017-1", bucketStart = 5 * Minute, bucketEnd = 10 * Minute, windowCount = 5 });
        });

        var (_, body) = await GetAsync(rig, 10 * Minute);

        Assert.Equal("aggregate", body.GetProperty("stage").GetString());
        var rows = body.GetProperty("aggregateRecords");
        Assert.Equal(1, rows.GetArrayLength());
        Assert.Equal(2, rows[0].GetProperty("windowCount").GetInt32());
        Assert.Equal(14, rows[0].GetProperty("readingCountTotal").GetInt64());
        Assert.Equal(15 * Minute, rows[0].GetProperty("bucketEnd").GetInt64());
    }

    [Fact]
    public async Task WhileAStepBuildsTheAggregatedIndexTheWindowStaysSummarised()
    {
        await using var rig = await StartAsync(os =>
        {
            Incident(os);
            WindowResult(os, 10 * Minute, "DETAILED");
            os.Add("provenance-aged-summary-ep-z017-0001", "s1", new { zoneId = "017", episodeSeq = 1, deviceId = "P-017-1", windowStart = 10 * Minute, readingCount = 7 });
            os.Add("provenance-aged-aggregate-ep-z017-0001", "a1", new { zoneId = "017", episodeSeq = 1, deviceId = "P-017-1", bucketStart = 10 * Minute });
        });

        var (_, during) = await GetAsync(rig, 10 * Minute);
        rig.Os.Indices.Remove("provenance-aged-summary-ep-z017-0001");
        var (_, after) = await GetAsync(rig, 10 * Minute);

        Assert.Equal("summary", during.GetProperty("stage").GetString());
        Assert.Equal(1, during.GetProperty("summaryRecords").GetArrayLength());
        Assert.Equal("aggregate", after.GetProperty("stage").GetString());
    }

    [Fact]
    public async Task AContextWindowBeforeTheFirstEpisodeAnswersFromTheSummaryIndex()
    {
        await using var rig = await StartAsync(os =>
        {
            Incident(os);
            WindowResult(os, 9 * Minute, "CONTEXT");
            os.Add("provenance-summary-000001", "run1-ctx-017-" + 10 * Minute, new
            {
                docKind = "zone",
                level = "CONTEXT",
                runId = "run1",
                zoneId = "017",
                windowStart = 9 * Minute,
                windowEnd = 10 * Minute,
                tupleCount = 56,
                devices = new[] { new { deviceId = "P-017-1", readingCount = 7, avg = 3.9 } },
                registryVersions = new[] { 41 },
                flagCounts = new { range = 0 },
                window = new { zoneMean = 3.9, inletFlow = 120.0, sensorsUsable = 7, sensorsTotal = 7 },
                suppressed = false
            });
            // a summary document of the same window at another level must not be taken
            os.Add("provenance-summary-000001", "run1-sum-017-" + 10 * Minute, new { docKind = "zone", level = "SUMMARY", runId = "run1", zoneId = "017", windowEnd = 10 * Minute, tupleCount = 99 });
        });

        var (_, body) = await GetAsync(rig, 9 * Minute);

        Assert.Equal("context", body.GetProperty("answer").GetString());
        Assert.Equal("CONTEXT", body.GetProperty("level").GetString());
        var ctx = body.GetProperty("context");
        Assert.Equal(56, ctx.GetProperty("tupleCount").GetInt32());
        Assert.Equal(7, ctx.GetProperty("devices")[0].GetProperty("readingCount").GetInt32());
        Assert.Equal(7, ctx.GetProperty("window").GetProperty("sensorsUsable").GetInt32());
        Assert.False(body.TryGetProperty("devices", out _));
        Assert.False(body.TryGetProperty("index", out _));
    }

    [Fact]
    public async Task AWindowBetweenTwoEpisodesAnswersAtItsOwnLevelNotFromAnEpisodeIndex()
    {
        await using var rig = await StartAsync(os =>
        {
            Incident(os);
            WindowResult(os, 15 * Minute, "CONTEXT");
            DeviceDoc(os, Ep1, "P-017-1", 15 * Minute);
            os.Add("provenance-summary-000001", "run1-ctx-017-" + 16 * Minute, new { docKind = "zone", level = "CONTEXT", runId = "run1", zoneId = "017", windowEnd = 16 * Minute, tupleCount = 10 });
        });

        var (_, body) = await GetAsync(rig, 15 * Minute);

        Assert.Equal("context", body.GetProperty("answer").GetString());
        Assert.Equal(10, body.GetProperty("context").GetProperty("tupleCount").GetInt32());
        Assert.DoesNotContain(rig.Os.Searches, s => s.Index.StartsWith("provenance-detailed", StringComparison.Ordinal));
    }

    [Fact]
    public async Task ASummaryWindowGivesTheMeans()
    {
        await using var rig = await StartAsync(os =>
        {
            Incident(os);
            WindowResult(os, 13 * Minute, "SUMMARY");
            os.Add("provenance-summary-000001", "run1-sum-017-" + 14 * Minute, new
            {
                docKind = "zone",
                level = "SUMMARY",
                runId = "run1",
                zoneId = "017",
                windowStart = 13 * Minute,
                windowEnd = 14 * Minute,
                tupleCount = 56,
                summary = new { zoneMean = 3.5, inletFlow = 118.5 }
            });
        });

        var (_, body) = await GetAsync(rig, 13 * Minute);

        Assert.Equal("summary", body.GetProperty("answer").GetString());
        var s = body.GetProperty("summary");
        Assert.Equal(3.5, s.GetProperty("zoneMean").GetDouble());
        Assert.Equal(118.5, s.GetProperty("inletFlow").GetDouble());
        Assert.Equal(56, s.GetProperty("tupleCount").GetInt32());
    }

    [Fact]
    public async Task ANoneWindowCollectedNothing()
    {
        await using var rig = await StartAsync(os =>
        {
            Incident(os);
            WindowResult(os, 13 * Minute, "NONE");
        });

        var (status, body) = await GetAsync(rig, 13 * Minute);

        Assert.Equal(HttpStatusCode.OK, status);
        Assert.Equal("none", body.GetProperty("answer").GetString());
        Assert.Equal("NONE", body.GetProperty("level").GetString());
        Assert.False(body.TryGetProperty("devices", out _));
        Assert.False(body.TryGetProperty("context", out _));
        Assert.False(body.TryGetProperty("summary", out _));
    }

    [Fact]
    public async Task AWindowWithoutAResultYetIsPendingWithNoLevel()
    {
        await using var rig = await StartAsync(os => Incident(os));

        var (status, body) = await GetAsync(rig, 30 * Minute);

        Assert.Equal(HttpStatusCode.OK, status);
        Assert.Equal("pending", body.GetProperty("answer").GetString());
        Assert.Equal(JsonValueKind.Null, body.GetProperty("level").ValueKind);
        Assert.Equal(31 * Minute, body.GetProperty("windowEnd").GetInt64());
    }

    [Fact]
    public async Task AnUnknownIncidentIs404NotFound()
    {
        await using var rig = await StartAsync(os => Incident(os));

        var (status, body) = await GetAsync(rig, 10 * Minute, "inc-z099-0001");

        Assert.Equal(HttpStatusCode.NotFound, status);
        Assert.Equal("not_found", body.GetProperty("code").GetString());
    }

    [Fact]
    public async Task WithoutOpenSearchTheAnswerIs503StoreUnreachable()
    {
        await using var rig = await StartAsync(os => Incident(os));
        rig.Os.Unreachable = true;

        var (status, body) = await GetAsync(rig, 10 * Minute);

        Assert.Equal(HttpStatusCode.ServiceUnavailable, status);
        Assert.Equal("store_unreachable", body.GetProperty("code").GetString());
    }
}
