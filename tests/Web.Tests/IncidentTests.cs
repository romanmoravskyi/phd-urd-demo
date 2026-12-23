using System.Net;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Demo.Contracts;
using Demo.Web.Components.Pages;
using Demo.Web.Incidents;
using Demo.Web.Live;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Demo.Web.Tests;

public sealed class IncidentTests
{
    private sealed record Rig(WebApplication App, FakeOpenSearch Os, FakeKafkaProducer Kafka, HttpClient Client) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            Client.Dispose();
            await App.DisposeAsync();
        }
    }

    private static void Doc(FakeOpenSearch os, string id, string zone, string status, long openedAt, string? district = "02", long updatedAt = 1)
    {
        os.Add("water-incidents", id, new { incidentId = id, zoneId = zone, districtId = district, status, openedAt, updatedAt, episodes = Array.Empty<object>() });
    }

    private static async Task<Rig> StartAsync(Action<FakeOpenSearch>? seed = null)
    {
        var os = new FakeOpenSearch();
        seed?.Invoke(os);
        var kafka = new FakeKafkaProducer();
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Services.AddSingleton(TestHelpers.Options());
        builder.Services.AddSingleton<Demo.Web.Infrastructure.IOpenSearchClient>(os);
        builder.Services.AddSingleton<Demo.Web.Incidents.IKafkaJsonProducer>(kafka);
        builder.Services.AddSingleton<IncidentStore>();
        builder.Services.AddSingleton<IncidentCommands>();
        var app = builder.Build();
        // TestServer has no remote address; the filter wants a loopback caller
        app.Use((ctx, next) =>
        {
            ctx.Connection.RemoteIpAddress = IPAddress.Loopback;
            return next(ctx);
        });
        IncidentEndpoints.Map(app);
        await app.StartAsync();
        return new Rig(app, os, kafka, app.GetTestClient());
    }

    private static Task<HttpResponseMessage> Close(Rig rig, string id, string? body)
    {
        var req = new HttpRequestMessage(HttpMethod.Post, $"/api/incidents/{id}/close");
        if (body is not null)
        {
            req.Content = new StringContent(body, Encoding.UTF8, "application/json");
        }
        return rig.Client.SendAsync(req);
    }

    private static async Task<string?> Code(HttpResponseMessage r) => (await r.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("code").GetString();

    [Fact]
    public async Task TheListHasOpenIncidentsOnTopAndFiltersByZoneStatusAndDistrict()
    {
        await using var rig = await StartAsync(os =>
        {
            Doc(os, "inc-z005-0001", "005", "CLOSED", 9000, "01");
            Doc(os, "inc-z017-0001", "017", "OPEN", 1000, "02");
            Doc(os, "inc-z031-0001", "031", "OPEN", 2000, "02");
            Doc(os, "inc-z017-0002", "017", "CLOSED", 5000, "02");
        });

        var all = await rig.Client.GetFromJsonAsync<JsonElement>("/api/incidents");
        Assert.Equal(["inc-z031-0001", "inc-z017-0001", "inc-z005-0001", "inc-z017-0002"], Ids(all));
        Assert.Equal(["OPEN", "OPEN", "CLOSED", "CLOSED"], all.EnumerateArray().Select(d => d.GetProperty("status").GetString()));

        Assert.Equal(["inc-z017-0001", "inc-z017-0002"], Ids(await rig.Client.GetFromJsonAsync<JsonElement>("/api/incidents?zone=017")));
        Assert.Equal(["inc-z031-0001", "inc-z017-0001"], Ids(await rig.Client.GetFromJsonAsync<JsonElement>("/api/incidents?status=OPEN")));
        Assert.Equal(["inc-z005-0001"], Ids(await rig.Client.GetFromJsonAsync<JsonElement>("/api/incidents?district=01")));
        await rig.Client.GetAsync("/api/incidents?limit=1");
        Assert.Contains("\"size\":1,", rig.Os.Searches.Last().Body, StringComparison.Ordinal);
    }

    private static List<string?> Ids(JsonElement list) => list.EnumerateArray().Select(d => d.GetProperty("incidentId").GetString()).ToList();

    [Fact]
    public async Task DistrictFilterUsesTheDistrictIdOfTheDocument()
    {
        await using var rig = await StartAsync(os =>
        {
            Doc(os, "inc-z017-0001", "017", "OPEN", 1000, "02");
            Doc(os, "inc-z031-0001", "031", "OPEN", 2000, "07");
        });

        Assert.Equal(["inc-z031-0001"], Ids(await rig.Client.GetFromJsonAsync<JsonElement>("/api/incidents?district=07")));
        Assert.Contains("\"districtId\"", rig.Os.Searches.Last().Body, StringComparison.Ordinal);
    }

    [Fact]
    public async Task OneIncidentByIdOr404()
    {
        await using var rig = await StartAsync(os => Doc(os, "inc-z017-0001", "017", "OPEN", 1000));

        var one = await rig.Client.GetFromJsonAsync<JsonElement>("/api/incidents/inc-z017-0001");
        Assert.Equal("017", one.GetProperty("zoneId").GetString());
        using var missing = await rig.Client.GetAsync("/api/incidents/inc-z099-0001");
        Assert.Equal(HttpStatusCode.NotFound, missing.StatusCode);
        Assert.Equal("not_found", await Code(missing));
    }

    [Fact]
    public async Task ReadsAnswer503StoreUnreachableWithoutOpenSearch()
    {
        await using var rig = await StartAsync();
        rig.Os.Unreachable = true;

        foreach (var path in new[] { "/api/incidents", "/api/incidents/inc-z017-0001" })
        {
            using var r = await rig.Client.GetAsync(path);
            Assert.Equal(HttpStatusCode.ServiceUnavailable, r.StatusCode);
            Assert.Equal("store_unreachable", await Code(r));
        }
    }

    [Fact]
    public async Task ClosingSendsOneMessageWithExactlyTheFieldsOfContract32AndAnswers202()
    {
        await using var rig = await StartAsync(os => Doc(os, "inc-z017-0001", "017", "OPEN", 1000));

        using var r = await Close(rig, "inc-z017-0001", """{"reason":"BURST"}""");

        Assert.Equal(HttpStatusCode.Accepted, r.StatusCode);
        Assert.Equal("sent", await Code(r));
        var (topic, key, json) = Assert.Single(rig.Kafka.Sent);
        Assert.Equal(("control.zone-watch", "017"), (topic, key));
        using var msg = JsonDocument.Parse(json);
        var o = msg.RootElement;
        Assert.Equal(["zoneId", "districtId", "action", "reason", "closeReason", "incidentId", "at", "source"], o.EnumerateObject().Select(p => p.Name));
        Assert.Equal(("017", "RELEASE", "MANUAL_CLOSE", "BURST", "inc-z017-0001", "web"),
            (o.GetProperty("zoneId").GetString(), o.GetProperty("action").GetString(), o.GetProperty("reason").GetString(),
                o.GetProperty("closeReason").GetString(), o.GetProperty("incidentId").GetString(), o.GetProperty("source").GetString()));
        Assert.Equal(JsonValueKind.Null, o.GetProperty("districtId").ValueKind);
        Assert.True(o.GetProperty("at").GetInt64() > 0);
    }

    [Theory]
    [InlineData("""{"reason":"FIRE"}""")]
    [InlineData("""{"reason":null}""")]
    [InlineData("""{}""")]
    [InlineData("not json")]
    [InlineData(null)]
    public async Task AReasonOutsideTheThreeIs400BadReasonAndSendsNothing(string? body)
    {
        await using var rig = await StartAsync(os => Doc(os, "inc-z017-0001", "017", "OPEN", 1000));

        using var r = await Close(rig, "inc-z017-0001", body);

        Assert.Equal(HttpStatusCode.BadRequest, r.StatusCode);
        Assert.Equal("bad_reason", await Code(r));
        Assert.Empty(rig.Kafka.Sent);
    }

    [Fact]
    public async Task ClosingAnUnknownIncidentIs404AndAClosedOneIs409()
    {
        await using var rig = await StartAsync(os => Doc(os, "inc-z017-0001", "017", "CLOSED", 1000));

        using var missing = await Close(rig, "inc-z099-0001", """{"reason":"COMMS"}""");
        using var closed = await Close(rig, "inc-z017-0001", """{"reason":"COMMS"}""");

        Assert.Equal((HttpStatusCode.NotFound, "not_found"), (missing.StatusCode, await Code(missing)));
        Assert.Equal((HttpStatusCode.Conflict, "already_closed"), (closed.StatusCode, await Code(closed)));
        Assert.Empty(rig.Kafka.Sent);
    }

    [Fact]
    public async Task ADownBrokerIs503BrokerUnreachableAndADownStoreIs503StoreUnreachable()
    {
        await using var rig = await StartAsync(os => Doc(os, "inc-z017-0001", "017", "OPEN", 1000));
        rig.Kafka.Fail = true;
        using var broker = await Close(rig, "inc-z017-0001", """{"reason":"SENSOR_FAULT"}""");
        rig.Kafka.Fail = false;
        rig.Os.Unreachable = true;
        using var store = await Close(rig, "inc-z017-0001", """{"reason":"SENSOR_FAULT"}""");

        Assert.Equal((HttpStatusCode.ServiceUnavailable, "broker_unreachable"), (broker.StatusCode, await Code(broker)));
        Assert.Equal((HttpStatusCode.ServiceUnavailable, "store_unreachable"), (store.StatusCode, await Code(store)));
        Assert.Empty(rig.Kafka.Sent);
    }

    [Fact]
    public async Task ClosingNeedsALoopbackCaller()
    {
        await using var rig = await StartAsync(os => Doc(os, "inc-z017-0001", "017", "OPEN", 1000));
        // a second app without the loopback middleware: TestServer gives no remote address
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Services.AddSingleton(TestHelpers.Options());
        builder.Services.AddSingleton<Demo.Web.Infrastructure.IOpenSearchClient>(rig.Os);
        builder.Services.AddSingleton<Demo.Web.Incidents.IKafkaJsonProducer>(rig.Kafka);
        builder.Services.AddSingleton<IncidentStore>();
        builder.Services.AddSingleton<IncidentCommands>();
        await using var remote = builder.Build();
        IncidentEndpoints.Map(remote);
        await remote.StartAsync();
        using var client = remote.GetTestClient();

        using var r = await client.PostAsJsonAsync("/api/incidents/inc-z017-0001/close", new { reason = "BURST" });

        Assert.Equal(HttpStatusCode.Forbidden, r.StatusCode);
        Assert.Empty(rig.Kafka.Sent);
    }

    [Fact]
    public async Task AScenarioCommandGoesToTheScenarioTopicWithoutAKey()
    {
        var kafka = new FakeKafkaProducer();
        var commands = new IncidentCommands(kafka, TestHelpers.Options());

        await commands.SendScenarioAsync(new ScenarioCommand("c-1", "burst", 1234), CancellationToken.None);

        var (topic, key, json) = Assert.Single(kafka.Sent);
        Assert.Equal(("control.scenario", (string?)null), (topic, key));
        Assert.Equal("""{"commandId":"c-1","event":"burst","at":1234}""", json);
    }

    [Fact]
    public async Task ThePollerPublishesOneEventPerChangeOfUpdatedAt()
    {
        var os = new FakeOpenSearch();
        Doc(os, "inc-z017-0001", "017", "OPEN", 1000, updatedAt: 10);
        var hub = new EventHub();
        var events = new List<string>();
        using var sub = hub.Subscribe(e => events.Add(e.Name));
        var options = TestHelpers.Options();
        var poller = new IncidentPoller(new IncidentStore(os, options), hub, options, TestHelpers.Log<IncidentPoller>());

        Assert.True(await poller.PollOnceAsync(CancellationToken.None));
        Assert.False(await poller.PollOnceAsync(CancellationToken.None));
        Assert.False(await poller.PollOnceAsync(CancellationToken.None));
        Assert.Equal(["incidents"], events);

        os.Indices["water-incidents"].Clear();
        Doc(os, "inc-z017-0001", "017", "CLOSED", 1000, updatedAt: 20);
        Assert.True(await poller.PollOnceAsync(CancellationToken.None));
        Doc(os, "inc-z031-0001", "031", "OPEN", 2000, updatedAt: 5);
        Assert.True(await poller.PollOnceAsync(CancellationToken.None));
        Assert.False(await poller.PollOnceAsync(CancellationToken.None));
        Assert.Equal(["incidents", "incidents", "incidents"], events);
    }

    [Fact]
    public async Task APollerThatCannotReadStaysQuietAndKeepsItsPicture()
    {
        var os = new FakeOpenSearch();
        Doc(os, "inc-z017-0001", "017", "OPEN", 1000, updatedAt: 10);
        var hub = new EventHub();
        var count = 0;
        using var sub = hub.Subscribe(_ => count++);
        var options = TestHelpers.Options();
        var poller = new IncidentPoller(new IncidentStore(os, options), hub, options, TestHelpers.Log<IncidentPoller>());
        await poller.PollOnceAsync(CancellationToken.None);

        os.Unreachable = true;
        Assert.False(await poller.PollOnceAsync(CancellationToken.None));
        os.Unreachable = false;
        Assert.False(await poller.PollOnceAsync(CancellationToken.None));

        Assert.Equal(1, count);
    }

    [Theory]
    [InlineData("OPEN", null, true)]
    [InlineData("CLOSED", 0, true)]
    [InlineData("CLOSED", 299, true)]
    [InlineData("CLOSED", 300, false)]
    [InlineData("CLOSED", null, false)]
    public void TheCardFollowsAnIncidentForFiveMinutesAfterTheClosing(string status, int? secondsAgo, bool follows)
    {
        var now = DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_000);
        long? closedAt = secondsAgo is { } s ? now.AddSeconds(-s).ToUnixTimeMilliseconds() : null;

        Assert.Equal(follows, IncidentPage.ExpectsWindows(status, closedAt, now));
    }

    [Fact]
    public void EveryCodeOfTheClosingHasATextInBothLanguages()
    {
        var dir = Path.Combine(TestHelpers.RepoRoot(), "src", "web", "I18n");
        foreach (var lang in new[] { "en", "uk" })
        {
            var texts = JsonSerializer.Deserialize<Dictionary<string, string>>(File.ReadAllText(Path.Combine(dir, $"{lang}.json")))!;
            foreach (var code in new[] { "sent", "bad_reason", "not_found", "already_closed", "broker_unreachable", "store_unreachable" })
            {
                Assert.True(texts.ContainsKey(IncidentCommands.TextKey(code)), $"{lang}: {code}");
            }
        }
    }
}
