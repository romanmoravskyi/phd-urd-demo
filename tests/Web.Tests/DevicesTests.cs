using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Demo.Web.Devices;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Demo.Web.Tests;

public sealed class DevicesTests
{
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
        builder.Services.AddSingleton<ZoneWindows>();
        builder.Services.AddSingleton<DeviceRegistry>();
        var app = builder.Build();
        DevicesEndpoints.Map(app);
        await app.StartAsync();
        return new Rig(app, os, app.GetTestClient());
    }

    private static void Device(FakeOpenSearch os, string id, string type, string district, string zone, int version, string kind = "pressure", string? serial = null) =>
        os.Add("device-registry", $"{id}-{version}", new
        {
            deviceId = id,
            typeId = type,
            districtId = district,
            zoneId = zone,
            sectionId = zone + "-1",
            serialNumber = serial ?? "SN-" + id,
            version,
            validFrom = version * 1000L,
            active = true,
            measurements = new[] { new { kind, rawUnit = "Pa", unit = "bar", factor = 0.00001, min = 0, max = 16 } }
        });

    private static void Seed(FakeOpenSearch os)
    {
        Device(os, "P-017-0", "PT-NET", "02", "017", 1);
        Device(os, "P-017-1", "PT-NET", "02", "017", 1);
        Device(os, "F-017", "FM-IN", "02", "017", 1, "flow");
        Device(os, "P-031-0", "PT-IN", "03", "031", 1);
    }

    private static async Task<JsonElement> GetAsync(Rig rig, string url) =>
        await rig.Client.GetFromJsonAsync<JsonElement>(url);

    [Fact]
    public async Task TheLatestVersionOfEveryDeviceIsListedOnce()
    {
        await using var rig = await StartAsync(os =>
        {
            Seed(os);
            Device(os, "P-017-0", "PT-NET", "02", "017", 3);
            Device(os, "P-017-0", "PT-NET", "02", "017", 2);
        });
        var list = await GetAsync(rig, "/api/devices");
        Assert.Equal(4, list.GetProperty("total").GetInt32());
        var items = list.GetProperty("items").EnumerateArray().ToList();
        Assert.Equal(["F-017", "P-017-0", "P-017-1", "P-031-0"], items.Select(i => i.GetProperty("deviceId").GetString()));
        var first = items.Single(i => i.GetProperty("deviceId").GetString() == "P-017-0");
        Assert.Equal(3, first.GetProperty("version").GetInt32());
        Assert.Equal("pressure", first.GetProperty("kinds")[0].GetString());
        Assert.Equal("02", first.GetProperty("districtId").GetString());
        Assert.Equal("017-1", first.GetProperty("sectionId").GetString());
    }

    [Fact]
    public async Task DistrictZoneAndTypeFiltersNarrowTheList()
    {
        await using var rig = await StartAsync(Seed);
        Assert.Equal(1, (await GetAsync(rig, "/api/devices?district=03")).GetProperty("total").GetInt32());
        Assert.Equal(3, (await GetAsync(rig, "/api/devices?zone=017")).GetProperty("total").GetInt32());
        Assert.Equal(2, (await GetAsync(rig, "/api/devices?type=PT-NET")).GetProperty("total").GetInt32());
        Assert.Equal(1, (await GetAsync(rig, "/api/devices?zone=017&type=FM-IN")).GetProperty("total").GetInt32());
        Assert.Equal(0, (await GetAsync(rig, "/api/devices?zone=999")).GetProperty("total").GetInt32());
    }

    [Fact]
    public async Task SearchMatchesTheNameAndTheSerialNumber()
    {
        await using var rig = await StartAsync(os =>
        {
            Seed(os);
            Device(os, "P-040-0", "PT-NET", "03", "040", 1, serial: "WM-77001");
        });
        Assert.Equal(1, (await GetAsync(rig, "/api/devices?q=p-031")).GetProperty("total").GetInt32());
        var bySerial = await GetAsync(rig, "/api/devices?q=wm-770");
        Assert.Equal("P-040-0", bySerial.GetProperty("items")[0].GetProperty("deviceId").GetString());
    }

    [Fact]
    public async Task PagesCutTheListAndKeepTheTotal()
    {
        await using var rig = await StartAsync(Seed);
        var second = await GetAsync(rig, "/api/devices?size=3&page=1");
        Assert.Equal(4, second.GetProperty("total").GetInt32());
        Assert.Equal(["P-031-0"], second.GetProperty("items").EnumerateArray().Select(i => i.GetProperty("deviceId").GetString()));
        var past = await GetAsync(rig, "/api/devices?size=3&page=5");
        Assert.Equal(0, past.GetProperty("items").GetArrayLength());
    }

    [Fact]
    public async Task TheLastReadingComesFromTheNewestWindowOfTheZone()
    {
        await using var rig = await StartAsync(os =>
        {
            Seed(os);
            os.Add("zone-windows.aggregated", "run1-017-1", new { zoneId = "017", windowStart = 0L, windowEnd = Minute, devices = new[] { new { deviceId = "P-017-0", kind = "pressure", avg = 3.0 } } });
            os.Add("zone-windows.aggregated", "run1-017-2", new
            {
                zoneId = "017",
                windowStart = Minute,
                windowEnd = 2 * Minute,
                devices = new[] { new { deviceId = "P-017-0", kind = "pressure", avg = 3.9 }, new { deviceId = "F-017", kind = "flow", avg = 120.5 } }
            });
        });
        var items = (await GetAsync(rig, "/api/devices?zone=017")).GetProperty("items").EnumerateArray().ToList();
        var p0 = items.Single(i => i.GetProperty("deviceId").GetString() == "P-017-0");
        Assert.Equal(3.9, p0.GetProperty("lastValue").GetDouble());
        Assert.Equal(2 * Minute, p0.GetProperty("lastAt").GetInt64());
        Assert.Equal(120.5, items.Single(i => i.GetProperty("deviceId").GetString() == "F-017").GetProperty("lastValue").GetDouble());
        var none = items.Single(i => i.GetProperty("deviceId").GetString() == "P-017-1");
        Assert.Equal(JsonValueKind.Null, none.GetProperty("lastValue").ValueKind);
        Assert.Equal(JsonValueKind.Null, none.GetProperty("lastAt").ValueKind);
    }

    [Fact]
    public async Task PlacesListTheDistrictsAndZonesOfTheRegistry()
    {
        await using var rig = await StartAsync(Seed);
        var places = await GetAsync(rig, "/api/devices/places");
        Assert.Equal(["02", "03"], places.GetProperty("districts").EnumerateArray().Select(x => x.GetString()));
        Assert.Equal(["017", "031"], places.GetProperty("zones").EnumerateArray().Select(x => x.GetString()));
    }

    [Fact]
    public async Task AnEmptyRegistryGivesAnEmptyListNotAnError()
    {
        await using var rig = await StartAsync(_ => { });
        var list = await GetAsync(rig, "/api/devices");
        Assert.Equal(0, list.GetProperty("total").GetInt32());
        Assert.Equal(0, list.GetProperty("items").GetArrayLength());
    }

    [Fact]
    public async Task AnUnreachableStoreAnswers503WithTheCode()
    {
        await using var rig = await StartAsync(Seed);
        rig.Os.Unreachable = true;
        foreach (var url in new[] { "/api/devices", "/api/devices/places" })
        {
            var res = await rig.Client.GetAsync(url);
            Assert.Equal(HttpStatusCode.ServiceUnavailable, res.StatusCode);
            Assert.Equal("store_unreachable", (await res.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("code").GetString());
        }
    }

    [Fact]
    public void TheStripAndTheDialogCarryNoInlineStyles()
    {
        var shared = Path.Combine(TestHelpers.RepoRoot(), "src", "web", "Components", "Shared");
        foreach (var file in new[] { "WindowStrip.razor", "ConfirmDialog.razor" })
        {
            Assert.DoesNotContain("style=", File.ReadAllText(Path.Combine(shared, file)), StringComparison.Ordinal);
        }
        Assert.Contains(".window-cell", File.ReadAllText(Path.Combine(TestHelpers.RepoRoot(), "src", "web", "wwwroot", "css", "app.css")), StringComparison.Ordinal);
    }

    [Fact]
    public void TheDeviceListNamesEveryTypeKindAndUnitInBothLanguages()
    {
        var page = File.ReadAllText(Path.Combine(TestHelpers.RepoRoot(), "src", "web", "Components", "Pages", "DevicesPage.razor"));
        Assert.Contains("@page \"/devices\"", page, StringComparison.Ordinal);
        foreach (var lang in new[] { "en", "uk" })
        {
            var strings = JsonSerializer.Deserialize<Dictionary<string, string>>(File.ReadAllText(Path.Combine(TestHelpers.RepoRoot(), "src", "web", "I18n", $"{lang}.json")))!;
            foreach (var key in new[] { "deviceType.FM-IN", "deviceType.PT-IN", "deviceType.PT-NET", "kind.pressure", "kind.flow", "unit.bar", "unit.m3h" })
            {
                Assert.True(strings.ContainsKey(key), $"{lang}: {key}");
            }
        }
    }
}
