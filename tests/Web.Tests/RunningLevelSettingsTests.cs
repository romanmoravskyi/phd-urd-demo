using System.Text.Json;
using Demo.Web.Infrastructure;
using Demo.Web.Live;
using Demo.Web.Settings;
using Xunit;

namespace Demo.Web.Tests;

/// <summary>The level settings of the running job: read from its run parameters, in force over the file while it runs.</summary>
public sealed class RunningLevelSettingsTests
{
    private static Dictionary<string, string> Scheduled() => new(LevelSettings.Default.JobKeys())
    {
        ["control.source.type"] = "scheduled",
        ["control.schedule"] = "0s:DETAILED,180s:SUMMARY,360s:NONE"
    };

    [Fact]
    public void TheJobKeysOfTheDefaultsReadBackAsTheDefaults()
    {
        var s = LevelSettingsJobKeys.From(LevelSettings.Default.JobKeys(), LevelSettings.Default);
        Assert.NotNull(s);
        Assert.True(LevelSettingsJobKeys.Same(LevelSettings.Default, s));
    }

    [Fact]
    public void AScheduledSubmissionReadsBackItsModeAndSchedule()
    {
        var s = LevelSettingsJobKeys.From(Scheduled(), LevelSettings.Default)!;
        Assert.Equal(LevelSettings.ModeScheduled, s.Mode);
        Assert.Equal([new LevelStep(0, Levels.Detailed), new LevelStep(3, Levels.Summary), new LevelStep(6, Levels.None)], s.Schedule);
        Assert.Equal(LevelSettings.Default.Backpressure, s.Backpressure);
    }

    [Fact]
    public void ParametersWithoutTheLevelKeysOrWithABadScheduleGiveNothing()
    {
        Assert.Null(LevelSettingsJobKeys.From(new Dictionary<string, string>(), LevelSettings.Default));
        var bad = Scheduled();
        bad["control.source.type"] = "manual";
        Assert.Null(LevelSettingsJobKeys.From(bad, LevelSettings.Default));
        Assert.Null(LevelSettingsJobKeys.Schedule("0:DETAILED"));
    }

    [Fact]
    public void TheUserConfigOfTheFlinkAnswerIsTheRunParameters()
    {
        using var doc = JsonDocument.Parse("""
            {"jid":"j1","name":"URD-water-network-x","execution-config":{"execution-mode":"PIPELINED",
             "user-config":{"control.source.type":"scheduled","control.schedule":"0s:DETAILED"}}}
            """);
        var keys = FlinkClient.ParseJobParameters(doc.RootElement);
        Assert.Equal("scheduled", keys["control.source.type"]);
        Assert.Equal(2, keys.Count);
        using var none = JsonDocument.Parse("""{"jid":"j1","execution-config":{}}""");
        Assert.Empty(FlinkClient.ParseJobParameters(none.RootElement));
    }

    [Fact]
    public async Task ThePollerPutsTheRunningJobsSettingsInForceAndDropsThemWhenNoJobRuns()
    {
        var hub = new EventHub();
        var flink = new FakeFlink { Parameters = Scheduled() };
        var opts = TestHelpers.Options();
        var store = new LevelSettingsStore(opts);
        var poller = new StatusPoller(flink, new FakePrometheus(), new FakeOpenSearch(), new FakeToxiproxy(), new SystemState(hub),
            new LevelLog(), new Timeline(hub), hub, opts, TestHelpers.Log<StatusPoller>(), null, store);

        await poller.PollOnceAsync(opts.Value, CancellationToken.None);
        Assert.Equal(LevelSettings.ModeScheduled, store.Current.Mode);
        Assert.Equal(LevelSettings.ModeBackpressure, store.FromFile.Mode);
        Assert.True(store.RunningDiffersFromFile);

        // the same job is not asked again
        await poller.PollOnceAsync(opts.Value, CancellationToken.None);
        Assert.Equal(1, flink.ParameterCalls);

        flink.Overview = new FlinkOverview([], 1);
        await poller.PollOnceAsync(opts.Value, CancellationToken.None);
        Assert.Equal(LevelSettings.ModeBackpressure, store.Current.Mode);
        Assert.Null(store.RunningSettings);
    }

    [Fact]
    public async Task AJobThatDidNotAnswerIsAskedAgainOnTheNextPoll()
    {
        var hub = new EventHub();
        var flink = new FakeFlink { Parameters = null };
        var opts = TestHelpers.Options();
        var store = new LevelSettingsStore(opts);
        var poller = new StatusPoller(flink, new FakePrometheus(), new FakeOpenSearch(), new FakeToxiproxy(), new SystemState(hub),
            new LevelLog(), new Timeline(hub), hub, opts, TestHelpers.Log<StatusPoller>(), null, store);

        await poller.PollOnceAsync(opts.Value, CancellationToken.None);
        Assert.Null(store.RunningSettings);
        flink.Parameters = Scheduled();
        await poller.PollOnceAsync(opts.Value, CancellationToken.None);
        Assert.Equal(2, flink.ParameterCalls);
        Assert.Equal(LevelSettings.ModeScheduled, store.Current.Mode);
    }
}
