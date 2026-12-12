using System.Text;
using System.Text.Json;
using Demo.Contracts;
using Demo.Web.Infrastructure;
using Demo.Web.Live;
using Demo.Web.Scenario;
using Demo.Web.SystemView;
using Xunit;

namespace Demo.Web.Tests;

public sealed class LevelLogTests
{
    [Fact]
    public void RecordsChangesAndAnswersLevelAtTime()
    {
        var log = new LevelLog();
        Assert.Equal(Levels.Unknown, log.LevelAt(5));
        Assert.Equal(Levels.Unknown, log.Record(Levels.Detailed, 10));
        Assert.Null(log.Record(Levels.Detailed, 20));
        Assert.Equal(Levels.Detailed, log.Record(Levels.Summary, 30));
        Assert.Equal(Levels.Unknown, log.LevelAt(5));
        Assert.Equal(Levels.Detailed, log.LevelAt(25));
        Assert.Equal(Levels.Summary, log.LevelAt(30));
        Assert.Equal(Levels.Summary, log.Current);
    }

    [Theory]
    [InlineData(2.0, Levels.Detailed)]
    [InlineData(1.0, Levels.Summary)]
    [InlineData(0.0, Levels.None)]
    [InlineData(null, Levels.Unknown)]
    public void MapsTheGaugeScore(double? score, string expected) => Assert.Equal(expected, Levels.FromScore(score));

    [Fact]
    public void ContextIsNeverReadFromTheGaugeScore()
    {
        Assert.Equal("CONTEXT", Levels.Context);
        foreach (var score in new double?[] { null, 0.0, 0.5, 1.0, 1.5, 2.0 })
        {
            Assert.NotEqual(Levels.Context, Levels.FromScore(score));
        }
    }
}

public sealed class ScenarioConfigTests
{
    [Fact]
    public void FallsBackToPlaceholdersWithoutAFile()
    {
        var cfg = new ScenarioConfig(TestHelpers.Options(o => o.Placeholders.SlowdownLatencyMs = 123));
        var v = cfg.Load();
        Assert.False(v.FileFound);
        Assert.Equal(123, v.SlowdownLatencyMs);
        Assert.Empty(v.FromFile);
    }

    [Fact]
    public void ReadsTopLevelAndNestedKeys()
    {
        using var doc = JsonDocument.Parse("""{"slowdown":{"normal":{"latencyMs":400},"severe":{"latencyMs":2000}},"level":{"source":"scheduled"}}""");
        var v = ScenarioConfig.Parse(doc.RootElement, new PlaceholderOptions());
        Assert.Equal(400, v.SlowdownLatencyMs);
        Assert.Equal(2000, v.SevereSlowdownLatencyMs);
        Assert.Equal("scheduled", v.ControlSource);
        Assert.Equal(3, v.FromFile.Count);
    }

    [Fact]
    public void ReadsTheFileWhenPresent()
    {
        var opts = TestHelpers.Options();
        var path = opts.Value.ResolvePath(opts.Value.ScenarioFile);
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        File.WriteAllText(path, """{"slowdown": {"normal": {"latencyMs": 750}}}""");
        var v = new ScenarioConfig(opts).Load();
        Assert.True(v.FileFound);
        Assert.Equal(750, v.SlowdownLatencyMs);
        Assert.Equal(opts.Value.Placeholders.SevereSlowdownLatencyMs, v.SevereSlowdownLatencyMs);
        Assert.Equal(["slowdownLatencyMs"], v.FromFile);
    }
}

public sealed class PolicyViewTests
{
    [Fact]
    public void MissingFileGivesPlaceholderDefaults()
    {
        var p = SystemEndpoints.LoadPolicy(Path.Combine(TestHelpers.TempRoot(), "none.json"));
        Assert.False(p.Found);
        Assert.True(p.Placeholder);
        Assert.Equal(["1d", "2d", "3d"], p.Stages.Select(s => s.Age));
    }

    [Fact]
    public void ReadsAStagesArray()
    {
        var path = Path.Combine(TestHelpers.TempRoot(), "aging-policy.json");
        File.WriteAllText(path, """{"stages":[{"id":"R1","from":"DETAILED","to":"SUMMARY","age":"1d"},{"id":"R2","to":"AGGREGATE","age":"2d"},{"id":"R3","to":"TOMBSTONE","age":"3d"}],"snapshotInterval":"5m"}""");
        var p = SystemEndpoints.LoadPolicy(path);
        Assert.True(p.Found);
        Assert.False(p.Placeholder);
        Assert.Equal("5m", p.AggregateInterval);
        Assert.Equal("SUMMARY", p.Stages[1].From);
    }

    [Fact]
    public void ReadsFlatKeys()
    {
        var path = Path.Combine(TestHelpers.TempRoot(), "aging-policy.json");
        File.WriteAllText(path, """{"r1":"12h","r2":{"minIndexAge":"1d"},"r3":"36h"}""");
        var p = SystemEndpoints.LoadPolicy(path);
        Assert.Equal(["12h", "1d", "36h"], p.Stages.Select(s => s.Age));
    }

    [Theory]
    [InlineData("{not json")]
    [InlineData("[1, 2]")]
    [InlineData("\"1d\"")]
    [InlineData("""{"stages":["1d","2d"]}""")]
    public void AGarbageFileGivesPlaceholderDefaults(string text)
    {
        var path = Path.Combine(TestHelpers.TempRoot(), "aging-policy.json");
        File.WriteAllText(path, text);
        var p = SystemEndpoints.LoadPolicy(path);
        Assert.True(p.Found);
        Assert.True(p.Placeholder);
        Assert.Null(p.AggregateInterval);
    }
}
