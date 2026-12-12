using Demo.Contracts;
using PhD.ProvAging.LoadDriver.Water;
using Xunit;

namespace Demo.Generator.Tests;

public class ScenarioEngineTests
{
    private static readonly string FilePath = Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "scenarios", "water-incident.json");
    private static readonly ScenarioFile File = ScenarioFile.Parse(System.IO.File.ReadAllText(FilePath));
    private static readonly IReadOnlyList<DeviceRow> Rows = RegistryBuilder.Build(WaterOptions.DefaultSeed);

    private static DeviceRow Device(string id) => Rows.Single(r => r.DeviceId == id);

    private static ScenarioEngine Engine(string name) => new(File.Get(name), WaterOptions.DefaultSeed);

    private static TimeSpan T(string time) => ScenarioFile.ParseTime(time, "test");

    [Fact]
    public void FileHoldsTheThreeScenarios()
    {
        Assert.Equal(["burst", "sensor-fault", "two-incidents"], File.Names.Order().ToArray());
        Assert.Equal(T("6:00"), File.Get("burst").Duration);
        Assert.Equal(T("7:00"), File.Get("sensor-fault").Duration);
        Assert.Equal(T("8:00"), File.Get("two-incidents").Duration);
    }

    [Fact]
    public void BurstDropsThePhysicalSectionByThirtyThreePercent()
    {
        var engine = Engine("burst");
        foreach (var id in new[] { "P-017-3", "P-017-4" })
        {
            Assert.Equal(0.67, engine.Scale(Device(id), T("0:30")), 9);
        }
    }

    [Fact]
    public void BurstDropsTheRestOfTheZoneByFifteenToTwentyPercent()
    {
        var engine = Engine("burst");
        foreach (var id in new[] { "P-017-0", "P-017-1", "P-017-2", "P-017-5", "P-017-6" })
        {
            var scale = engine.Scale(Device(id), T("1:00"));
            Assert.InRange(scale, 0.80, 0.85);
        }
    }

    [Fact]
    public void RestShareIsFixedPerDeviceAndNotTheSameForAll()
    {
        var engine = Engine("burst");
        var ids = new[] { "P-017-0", "P-017-1", "P-017-2", "P-017-5", "P-017-6" };
        Assert.Equal(engine.Scale(Device("P-017-1"), T("0:10")), engine.Scale(Device("P-017-1"), T("5:00")));
        Assert.True(ids.Select(id => engine.Scale(Device(id), T("1:00"))).Distinct().Count() > 1);
    }

    [Fact]
    public void P0175FallsLikeTheRestOfTheZoneForItIsPhysicallyOnSection3()
    {
        var device = Device("P-017-5");
        Assert.Equal("017-2", device.SectionId); // the registry maps it wrongly; stage 1 does not care
        Assert.Equal(3, ScenarioEngine.PhysicalSection(device.DeviceId));
        Assert.InRange(Engine("burst").Scale(device, T("1:00")), 0.80, 0.85);
    }

    [Fact]
    public void BurstRaisesTheZoneFlowBySeventyPercent()
    {
        Assert.Equal(1.70, Engine("burst").Scale(Device("F-017"), T("3:00")), 9);
    }

    [Fact]
    public void BurstLeavesOtherZonesAlone()
    {
        var engine = Engine("burst");
        foreach (var id in new[] { "F-031", "P-031-4", "P-018-3", "P-001-1" })
        {
            Assert.Equal(1.0, engine.Scale(Device(id), T("3:00")));
        }
    }

    [Fact]
    public void BurstIsOverAtBurstFixed()
    {
        var engine = Engine("burst");
        Assert.NotEqual(1.0, engine.Scale(Device("P-017-3"), T("5:59")));
        foreach (var id in new[] { "F-017", "P-017-0", "P-017-3", "P-017-5" })
        {
            Assert.Equal(1.0, engine.Scale(Device(id), T("6:00")));
            Assert.Equal(1.0, engine.Scale(Device(id), T("20:00")));
        }
    }

    [Fact]
    public void NothingHappensBeforeTheFirstEvent()
    {
        Assert.Equal(1.0, Engine("two-incidents").Scale(Device("P-031-4"), T("0:59")));
    }

    [Fact]
    public void SensorFaultShiftsOnlyP0314ByMinusTwentyFivePercentUntilSevenMinutes()
    {
        var engine = Engine("sensor-fault");
        Assert.Equal(0.75, engine.Scale(Device("P-031-4"), T("0:00")), 9);
        Assert.Equal(0.75, engine.Scale(Device("P-031-4"), T("6:59")), 9);
        Assert.Equal(1.0, engine.Scale(Device("P-031-4"), T("7:00")));
        foreach (var id in new[] { "P-031-3", "P-031-5", "F-031", "P-017-4" })
        {
            Assert.Equal(1.0, engine.Scale(Device(id), T("3:00")));
        }
    }

    [Fact]
    public void TwoIncidentsAreBurstAndSensorFaultShiftedByOneMinute()
    {
        var two = File.Get("two-incidents").Events;
        var burst = File.Get("burst").Events;
        var fault = File.Get("sensor-fault").Events;
        Assert.Equal(burst.Count + fault.Count, two.Count);
        foreach (var e in burst)
        {
            Assert.Contains(e, two);
        }
        foreach (var e in fault)
        {
            Assert.Contains(e with { At = e.At + TimeSpan.FromMinutes(1) }, two);
        }
        var engine = Engine("two-incidents");
        Assert.Equal(1.0, engine.Scale(Device("P-031-4"), T("0:30")));
        Assert.Equal(0.75, engine.Scale(Device("P-031-4"), T("1:00")), 9);
        Assert.Equal(1.0, engine.Scale(Device("P-031-4"), T("8:00")));
        Assert.Equal(0.67, engine.Scale(Device("P-017-3"), T("0:30")), 9);
        Assert.Equal(1.0, engine.Scale(Device("P-017-3"), T("6:00")));
    }

    [Fact]
    public void ActiveZonesFollowTheEvents()
    {
        var engine = Engine("two-incidents");
        Assert.Equal(["017"], engine.ActiveZones(T("0:30")));
        Assert.Equal(["017", "031"], engine.ActiveZones(T("2:00")));
        Assert.Equal(["031"], engine.ActiveZones(T("6:30")));
        Assert.Empty(engine.ActiveZones(T("8:00")));
    }

    [Fact]
    public void ScaleChangesTheWireValueThroughTheWorkload()
    {
        var workload = new WaterWorkload(Rows, RegistryBuilder.Types, new GeneratorSettings(), 1_796_256_001_000L, noise: false);
        var device = Device("P-017-3");
        var t = workload.NextStepMs(1_796_256_061_000L);
        var normal = workload.TrueValue(device, t);
        var burst = workload.TrueValue(device, t, Engine("burst").Scale(device, T("1:00")));
        Assert.Equal(normal * 0.67, burst, 9);
    }

    [Fact]
    public void IncludeExpandsWithTheShiftAndAnIncludeOfAnIncludeToo()
    {
        var file = ScenarioFile.Parse("""
        {"scenarios":{
          "a":[{"at":"0:10","type":"sensor-fault","device":"P-001-1","shiftPercent":-5}],
          "b":[{"include":"a","shift":"1:00"}],
          "c":[{"include":"b","shift":"2:00"},{"at":"0:00","type":"sensor-replaced","device":"P-001-1"}]}}
        """);
        var events = file.Get("c").Events;
        Assert.Equal([T("0:00"), T("3:10")], events.Select(e => e.At).ToArray());
    }

    [Theory]
    [InlineData("""{"scenarios":{"a":[{"at":"0:00","type":"leak","zone":"017"}]}}""")]
    [InlineData("""{"scenarios":{"a":[{"at":"0:00","type":"burst-fixed"}]}}""")]
    [InlineData("""{"scenarios":{"a":[{"at":"0:00","type":"burst-fixed","zone":"017","depth":3}]}}""")]
    [InlineData("""{"scenarios":{"a":[{"at":"1:5","type":"burst-fixed","zone":"017"}]}}""")]
    [InlineData("""{"scenarios":{"a":[{"at":"0:00","type":"burst","zone":"017","section":"031-2","sectionDropPercent":30,"zoneDropMinPercent":10,"zoneDropMaxPercent":15,"flowRisePercent":40}]}}""")]
    [InlineData("""{"scenarios":{"a":[{"include":"missing"}]}}""")]
    [InlineData("""{"scenarios":{"a":[{"include":"b"}],"b":[{"include":"a"}]}}""")]
    [InlineData("""{"scenarios":{"a":[{"include":"a","shift":"x"}]}}""")]
    [InlineData("""{"generator":{}}""")]
    public void BadFileGivesAParseError(string json)
    {
        Assert.Throws<ArgumentException>(() => ScenarioFile.Parse(json));
    }

    [Fact]
    public void UnknownScenarioNameIsAnError()
    {
        Assert.Throws<ArgumentException>(() => File.Get("stop"));
        Assert.False(File.Contains("stop"));
    }
}
