using Demo.Web.Components.Pages;
using Demo.Web.Components.Shared;
using Demo.Web.Live;
using Demo.Web.Settings;
using Xunit;

namespace Demo.Web.Tests;

/// <summary>The Overview: chart geometry, the reasons in the level journal, the signal history and the poller's job runs.</summary>
public sealed class OverviewTests
{
    private const long T0 = 1_800_000_000_000;
    private const long Step = SignalHistory.StepSeconds * 1000;

    private static SignalPoint P(long at, double? bp, string level = Levels.Detailed) => new(at, bp, null, null, level);

    [Fact]
    public void ValuesMapOntoTheZeroToOneScale()
    {
        Assert.Equal(SignalChart.Bottom, SignalChart.Y(0));
        Assert.Equal(SignalChart.Top, SignalChart.Y(1));
        Assert.Equal(SignalChart.Bottom - 0.3 * (SignalChart.Bottom - SignalChart.Top), SignalChart.Y(0.3), 6);
        Assert.Equal(SignalChart.Top, SignalChart.Y(1.7));
        Assert.Equal(SignalChart.Left, SignalChart.X(T0, T0, T0 + SignalHistory.SpanMs));
        Assert.Equal(SignalChart.Right, SignalChart.X(T0 + SignalHistory.SpanMs, T0, T0 + SignalHistory.SpanMs));
        Assert.Equal((SignalChart.Left + SignalChart.Right) / 2, SignalChart.X(T0 + SignalHistory.SpanMs / 2, T0, T0 + SignalHistory.SpanMs), 6);
    }

    [Fact]
    public void UnderAScheduleTheLevelsAreTheAxisAndTheLineSteps()
    {
        Assert.Equal(1.0, SignalChart.LevelValue(Levels.Detailed));
        Assert.Equal(0.0, SignalChart.LevelValue(Levels.None));
        Assert.Equal([Levels.Detailed, Levels.Summary, Levels.None], SignalChart.LevelOrder);
        Assert.Equal(0.5, SignalChart.LevelValue(Levels.Summary));
        Assert.Null(SignalChart.LevelValue(Levels.Context));
        Assert.Null(SignalChart.LevelValue(Levels.Unknown));
        Assert.Equal("M10 20 L30 20 L30 40", SignalChart.Step([(10, 20), (30, 40)]));
    }

    [Fact]
    public void TheLineBreaksAtGapsAndMissingValues()
    {
        var points = new[] { P(T0, 0.1), P(T0 + Step, 0.2), P(T0 + 2 * Step, null), P(T0 + 3 * Step, 0.3), P(T0 + 10 * Step, 0.4), P(T0 + 11 * Step, 0.5) };
        var parts = SignalChart.Paths(points, p => p.Backpressure, T0, T0 + SignalHistory.SpanMs);
        Assert.Equal([2, 1, 2], parts.Select(p => p.Count));
        Assert.StartsWith("M", SignalChart.Line(parts[0]), StringComparison.Ordinal);
        Assert.EndsWith("Z", SignalChart.Area(parts[0]), StringComparison.Ordinal);
    }

    [Fact]
    public void TheBandFollowsTheLevelAndMarksEachChange()
    {
        var points = new[]
        {
            P(T0, 0, Levels.Detailed), P(T0 + Step, 0.5, Levels.Detailed), P(T0 + 2 * Step, 0.5, Levels.Summary),
            P(T0 + 3 * Step, null, Levels.Unknown), P(T0 + 4 * Step, 0.9, Levels.None)
        };
        var to = T0 + SignalHistory.SpanMs;
        var bands = SignalChart.Bands(points, T0, to);
        Assert.Equal([Levels.Detailed, Levels.Summary, Levels.Unknown, Levels.None], bands.Select(b => b.Level));
        Assert.Equal(bands[0].X2, bands[1].X1);
        Assert.Equal(SignalChart.X(T0 + 2 * Step, T0, to), bands[1].X1);
        // the unknown stretch is no change; DETAILED to SUMMARY and SUMMARY to NONE are
        Assert.Equal([SignalChart.X(T0 + 2 * Step, T0, to), SignalChart.X(T0 + 4 * Step, T0, to)], SignalChart.Changes(points, T0, to));
    }

    [Fact]
    public void ChartLabelsAreHtmlPlacedByChartCoordinates()
    {
        // the drawing stretches with the card; the labels do not, so they are HTML, never SVG text
        Assert.Equal("left: 50%; top: 89px", SignalChart.Pos(SignalChart.W / 2, 100));
        Assert.Equal("left: 0%; top: 0px", SignalChart.Pos(0, 11));
        var chart = File.ReadAllText(Path.Combine(TestHelpers.RepoRoot(), "src", "web", "Components", "Shared", "SignalChart.razor"));
        Assert.DoesNotContain("<text", chart, StringComparison.Ordinal);
        Assert.Contains("preserveAspectRatio=\"none\"", chart, StringComparison.Ordinal);
        var overview = File.ReadAllText(Path.Combine(TestHelpers.RepoRoot(), "src", "web", "Components", "Pages", "OverviewPage.razor"));
        Assert.Contains("T(\"overview.chart.ceiling\")", overview, StringComparison.Ordinal);
    }

    [Fact]
    public void TimeLabelsFallOnEvenMinutes()
    {
        var ticks = SignalChart.Ticks(T0, T0 + SignalHistory.SpanMs).ToList();
        Assert.InRange(ticks.Count, 4, 5);
        Assert.All(ticks, t => Assert.Equal(0, t.At % 120_000));
    }

    [Theory]
    [InlineData(Levels.Detailed, Levels.Summary, LevelReasons.Above, 0.30, 2)]
    [InlineData(Levels.Detailed, Levels.None, LevelReasons.Above, 0.80, 2)]
    [InlineData(Levels.Summary, Levels.None, LevelReasons.Above, 0.80, 2)]
    [InlineData(Levels.None, Levels.Summary, LevelReasons.Below, 0.30, 3)]
    [InlineData(Levels.Summary, Levels.Detailed, LevelReasons.Below, 0.30, 3)]
    public void TheReasonFollowsTheControllerRule(string from, string to, string code, double threshold, int polls)
    {
        Assert.Equal(new LevelReason(code, threshold, polls), LevelReasons.For(from, to, false, 0.30, 0.80, 2, 3));
        Assert.Equal(new LevelReason(LevelReasons.Schedule), LevelReasons.For(from, to, true, 0.30, 0.80, 2, 3));
    }

    private static ZoneLevelChange Z(long at, string kind, string? zone, string from, string to, string reason, string ceiling = Levels.Detailed, string? closeReason = null) =>
        new("run1", at, at, kind, zone, from, to, reason, ceiling, null, null, null, closeReason);

    private static List<OverviewPage.JournalRow> Journal(IReadOnlyList<ZoneLevelChange> changes, string mode = LevelSettings.ModeBackpressure, int max = 8, IReadOnlyList<JobRun>? runs = null) =>
        OverviewPage.BuildJournal(changes, runs ?? [], LevelSettings.Default, mode, max);

    [Fact]
    public void TheJournalHoldsZoneRecordsAndJobStartsNewestFirst()
    {
        var changes = new[]
        {
            Z(T0 + 150, "ZONE", "017", Levels.Context, Levels.Detailed, "ANOMALY"),
            Z(T0 + 100, "CEILING", null, Levels.Context, Levels.Summary, "CEILING_DOWN", Levels.Summary),
            Z(T0 + 10, "START", null, Levels.Context, Levels.Context, "START")
        };
        var runs = new List<JobRun> { new("a", T0), new("b", T0 + 200) };
        var rows = Journal(changes, runs: runs);
        Assert.Equal([T0 + 200, T0 + 150, T0 + 100, T0 + 10, T0], rows.Select(r => r.At));
        Assert.Equal(OverviewPage.JobRestarted, rows[0].Reason.Code);
        Assert.Null(rows[0].From);
        Assert.Null(rows[0].To);
        Assert.Equal("017", rows[1].ZoneId);
        Assert.Null(rows[2].ZoneId);
        Assert.Equal(OverviewPage.JobStarted, rows[4].Reason.Code);
        Assert.Equal(2, Journal(changes, max: 2, runs: runs).Count);
    }

    [Fact]
    public void ARestartRowNamesItsCause()
    {
        var runs = new List<JobRun>
        {
            new("a", T0),
            new("b", T0 + 10, RestartCauses.Mode),
            new("c", T0 + 20, RestartCauses.Settings),
            new("d", T0 + 30)
        };
        var rows = Journal([], runs: runs);
        Assert.Equal(
            [OverviewPage.JobRestarted, OverviewPage.JobRestartedSettings, OverviewPage.JobRestartedMode, OverviewPage.JobStarted],
            rows.Select(r => r.Reason.Code));
    }

    [Theory]
    [InlineData("ANOMALY", Levels.Context, Levels.Detailed)]
    [InlineData("CLEAN_WINDOWS", Levels.Detailed, Levels.Context)]
    [InlineData("MANUAL_CLOSE", Levels.Detailed, Levels.Context)]
    [InlineData("CEILING_DOWN", Levels.Detailed, Levels.Context)]
    [InlineData("CEILING_UP", Levels.Context, Levels.Detailed)]
    public void AZoneRecordShowsItsChangeAndItsCodeAsTheReason(string reason, string from, string to)
    {
        var row = Assert.Single(Journal([Z(T0, "ZONE", "031", from, to, reason, closeReason: reason == "MANUAL_CLOSE" ? "BURST" : null)]));
        Assert.Equal("031", row.ZoneId);
        Assert.Equal(from, row.From);
        Assert.Equal(to, row.To);
        Assert.Equal(reason, row.Reason.Code);
        Assert.Equal(reason == "MANUAL_CLOSE" ? "BURST" : null, row.CloseReason);
    }

    [Theory]
    [InlineData("DEFERRED_CEILING")]
    [InlineData("DEFERRED_LIMIT")]
    [InlineData("SLOT_FREED")]
    public void ARecordWithoutAChangeShowsTheLevelOnce(string reason)
    {
        var row = Assert.Single(Journal([Z(T0, "ZONE", "031", Levels.Context, Levels.Context, reason)]));
        Assert.Null(row.From);
        Assert.Equal(Levels.Context, row.To);
        Assert.Equal(reason, row.Reason.Code);
    }

    [Fact]
    public void AFreedSlotComesBeforeTheRaiseInTheNewestFirstJournal()
    {
        // the log hands the records newest first: the raise, then the freed slot, then the deferral
        var rows = Journal(
        [
            Z(T0 + 2, "ZONE", "031", Levels.Context, Levels.Detailed, "ANOMALY"),
            Z(T0 + 2, "ZONE", "031", Levels.Context, Levels.Context, "SLOT_FREED"),
            Z(T0 + 1, "ZONE", "031", Levels.Context, Levels.Context, "DEFERRED_LIMIT")
        ]);
        Assert.Equal(["ANOMALY", "SLOT_FREED", "DEFERRED_LIMIT"], rows.Select(r => r.Reason.Code));
    }

    [Fact]
    public void TheCeilingRowShowsStreamLevelsAndTheThresholdOfTheRule()
    {
        var down = Assert.Single(Journal([Z(T0, "CEILING", null, Levels.Context, Levels.Summary, "CEILING_DOWN", Levels.Summary)]));
        Assert.Equal(Levels.Context, down.From);
        Assert.Equal(Levels.Summary, down.To);
        Assert.Equal(new LevelReason(LevelReasons.Above, 0.30, 2), down.Reason);
        var none = Assert.Single(Journal([Z(T0, "CEILING", null, Levels.Summary, Levels.None, "CEILING_DOWN", Levels.None)]));
        Assert.Equal(new LevelReason(LevelReasons.Above, 0.80, 2), none.Reason);
        var back = Assert.Single(Journal([Z(T0, "CEILING", null, Levels.Summary, Levels.Context, "CEILING_UP")]));
        Assert.Equal(Levels.Context, back.To);
        Assert.Equal(new LevelReason(LevelReasons.Below, 0.30, 3), back.Reason);
        Assert.NotEqual(Levels.Detailed, down.From);
        var scheduled = Assert.Single(Journal([Z(T0, "CEILING", null, Levels.Context, Levels.Summary, "CEILING_DOWN", Levels.Summary)], LevelSettings.ModeScheduled));
        Assert.Equal(new LevelReason(LevelReasons.Schedule), scheduled.Reason);
    }

    [Fact]
    public void TheStreamLevelIsTheCeilingLimitedToContext()
    {
        var zones = new ZoneLevelLog();
        var log = new LevelLog();
        // before the first record: the level in force, DETAILED read as CONTEXT
        log.Record(Levels.Detailed, T0);
        Assert.Equal(Levels.Context, OverviewPage.StreamLevel(zones, log));
        log.Record(Levels.Summary, T0 + 1);
        Assert.Equal(Levels.Summary, OverviewPage.StreamLevel(zones, log));
        zones.Apply(Z(T0 + 2, "CEILING", null, Levels.Summary, Levels.None, "CEILING_DOWN", Levels.None));
        Assert.Equal(Levels.None, OverviewPage.StreamLevel(zones, log));
        zones.Apply(Z(T0 + 3, "CEILING", null, Levels.None, Levels.Context, "CEILING_UP", Levels.Detailed));
        Assert.Equal(Levels.Context, OverviewPage.StreamLevel(zones, log));
    }

    [Fact]
    public void TheOverviewTextsNameTheNewKeysInBothLanguages()
    {
        var web = Path.Combine(TestHelpers.RepoRoot(), "src", "web");
        foreach (var lang in new[] { "en", "uk" })
        {
            var strings = System.Text.Json.JsonSerializer.Deserialize<Dictionary<string, string>>(File.ReadAllText(Path.Combine(web, "I18n", $"{lang}.json")))!;
            foreach (var key in new[] { "overview.ceiling.scheduled", "overview.zones.down", "overview.subject.stream", "overview.subject.zone", "overview.stat.devices", "overview.stat.incidents" }
                .Concat(new[] { "START", "ANOMALY", "CLEAN_WINDOWS", "MANUAL_CLOSE", "CEILING_DOWN", "CEILING_UP", "DEFERRED_CEILING", "DEFERRED_LIMIT", "SLOT_FREED" }.Select(c => "overview.reason." + c)))
            {
                Assert.True(strings.ContainsKey(key), $"{lang}: {key}");
            }
            Assert.DoesNotContain(strings.Keys, k => k is "overview.status.meters" or "overview.status.alerts");
        }
        var uk = System.Text.Json.JsonSerializer.Deserialize<Dictionary<string, string>>(File.ReadAllText(Path.Combine(web, "I18n", "uk.json")))!;
        Assert.Equal("за розкладом", uk["overview.ceiling.scheduled"]);
        Assert.Equal("Потік", uk["overview.subject.stream"]);
    }

    [Fact]
    public async Task TheRangeFillPutsTheMinutesBeforeTheFirstPoll()
    {
        var hub = new EventHub();
        var history = new SignalHistory(hub);
        var now = T0 + SignalHistory.SpanMs;
        history.Add(new SignalPoint(now - Step, 0.4, 0.1, 0.5, Levels.Summary));
        var prom = new FakePrometheus { LevelSeries = [(T0, 2), (T0 + Step, 2), (T0 + 2 * Step, 1), (now - Step, 1)] };
        await history.FillAsync(prom, TestHelpers.Options().Value, now, CancellationToken.None);
        var pts = history.Points;
        Assert.Equal([T0, T0 + Step, T0 + 2 * Step, now - Step], pts.Select(p => p.At));
        Assert.Equal(Levels.Detailed, pts[0].Level);
        Assert.Equal(0.4, pts[^1].Backpressure);
        Assert.Equal([(T0 + 2 * Step, Levels.Detailed, Levels.Summary)], history.FilledChanges());
        // one fill per life: four range queries (level, backpressure, CPU, heap), not repeated
        await history.FillAsync(prom, TestHelpers.Options().Value, now, CancellationToken.None);
        Assert.Equal(4, prom.RangeQueries.Count);
    }

    [Fact]
    public void OldPointsLeaveTheTenMinuteWindow()
    {
        var history = new SignalHistory(new EventHub());
        history.Add(P(T0, 0.1));
        history.Add(P(T0 + SignalHistory.SpanMs + Step, 0.2));
        Assert.Single(history.Points);
    }

    private sealed record Rig(StatusPoller Poller, FakePrometheus Prom, FakeFlink Flink, LevelLog Log, Timeline Timeline, SignalHistory Signal, DemoOptions Options);

    private static Rig Build()
    {
        var hub = new EventHub();
        var prom = new FakePrometheus();
        var flink = new FakeFlink();
        var log = new LevelLog();
        var timeline = new Timeline(hub);
        var signal = new SignalHistory(hub);
        var opts = TestHelpers.Options();
        var poller = new StatusPoller(flink, prom, new FakeOpenSearch(), new FakeToxiproxy(), new SystemState(hub), log, timeline, hub, opts,
            TestHelpers.Log<StatusPoller>(), signal, new LevelSettingsStore(opts));
        return new Rig(poller, prom, flink, log, timeline, signal, opts.Value);
    }

    [Fact]
    public async Task EachPollAddsASignalPointAndAReasonedChange()
    {
        var r = Build();
        await r.Poller.PollOnceAsync(r.Options, CancellationToken.None);
        r.Prom.Level = 1;
        r.Prom.Backpressure = 0.45;
        await r.Poller.PollOnceAsync(r.Options, CancellationToken.None);
        Assert.Equal(2, r.Signal.Points.Count);
        Assert.Equal(0.45, r.Signal.Points[^1].Backpressure);
        Assert.Equal(Levels.Summary, r.Signal.Points[^1].Level);
        var change = Assert.Single(r.Timeline.Events, e => e.Kind == TimelineKinds.LevelChanged);
        Assert.Equal(new LevelReason(LevelReasons.Above, 0.30, 2), change.Reason);
    }

    [Fact]
    public async Task ANewJobIdIsARestart()
    {
        var r = Build();
        r.Flink.Overview = new([new Infrastructure.FlinkJob("job-1", "URD", "RUNNING", T0)], 1);
        r.Prom.Level = 1;
        await r.Poller.PollOnceAsync(r.Options, CancellationToken.None);
        r.Flink.Overview = new([new Infrastructure.FlinkJob("job-2", "URD", "RUNNING", T0 + 60_000)], 1);
        r.Prom.Level = 2;
        await r.Poller.PollOnceAsync(r.Options, CancellationToken.None);
        Assert.Equal([new JobRun("job-1", T0), new JobRun("job-2", T0 + 60_000)], r.Poller.Runs);
        Assert.Equal("job-2", r.Poller.CurrentRun?.JobId);
        var change = Assert.Single(r.Timeline.Events, e => e.Kind == TimelineKinds.LevelChanged);
        Assert.Equal(LevelReasons.Restart, change.Reason?.Code);
        r.Poller.ResetGenerationCount();
        Assert.Empty(r.Poller.Runs);
    }

    [Fact]
    public async Task AResetDropsTheJobRunsFromBeforeIt()
    {
        var r = Build();
        r.Flink.Overview = new([new Infrastructure.FlinkJob("job-1", "URD", "RUNNING", T0)], 1);
        await r.Poller.PollOnceAsync(r.Options, CancellationToken.None);
        r.Flink.Overview = new([new Infrastructure.FlinkJob("job-2", "URD", "RUNNING", T0 + 60_000)], 1);
        await r.Poller.PollOnceAsync(r.Options, CancellationToken.None);
        var hub = new EventHub();
        var opts = TestHelpers.Options();
        var service = new Scenario.ScenarioService(new FakeProcessRunner(), new FakeToxiproxy(), new Scenario.ScenarioConfig(opts), new LevelSettingsStore(opts),
            new Timeline(hub), new LevelLog(), new SystemState(hub), hub, new AlertFeedGate(), opts, TestHelpers.Log<Scenario.ScenarioService>(), poller: r.Poller);
        await service.RunAsync(Scenario.ScenarioActions.Reset, CancellationToken.None);
        Assert.Empty(r.Poller.Runs);
        // the job of after the reset is noted again on the next poll
        r.Flink.Overview = new([new Infrastructure.FlinkJob("job-3", "URD", "RUNNING", T0 + 120_000)], 1);
        await r.Poller.PollOnceAsync(r.Options, CancellationToken.None);
        Assert.Equal([new JobRun("job-3", T0 + 120_000)], r.Poller.Runs);
    }
}
