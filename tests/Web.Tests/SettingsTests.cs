using System.Net.Http.Json;
using System.Text.Json;
using Demo.Web.Components.Pages;
using Demo.Web.Components.Settings;
using Demo.Web.Live;
using Demo.Web.Scenario;
using Demo.Web.Settings;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Demo.Web.Tests;

/// <summary>
/// Settings: writing config/level-settings.json, applying it by a new job submission, the level form's
/// checks, the Stand card's actions and the /control page with its scenario commands.
/// </summary>
public sealed class SettingsTests
{
    private static string RepoFile(params string[] parts) => Path.Combine([TestHelpers.RepoRoot(), .. parts]);

    private sealed record Rig(ScenarioService Service, FakeProcessRunner Processes, FakeToxiproxy Toxi, LevelSettingsStore Store, LevelLog Levels, SystemState State, DemoOptions Options);

    private static Rig Build(bool withSubmitScript = true)
    {
        var hub = new EventHub();
        var processes = new FakeProcessRunner();
        var toxi = new FakeToxiproxy();
        var opts = TestHelpers.Options();
        var store = new LevelSettingsStore(opts);
        var levels = new LevelLog();
        var state = new SystemState(hub);
        var service = new ScenarioService(processes, toxi, new ScenarioConfig(opts), store,
            new Timeline(hub), levels, state, hub, new AlertFeedGate(), opts, TestHelpers.Log<ScenarioService>());
        if (withSubmitScript)
        {
            var script = opts.Value.ResolvePath(opts.Value.SubmitScript);
            Directory.CreateDirectory(Path.GetDirectoryName(script)!);
            File.WriteAllText(script, "# fake");
        }
        return new Rig(service, processes, toxi, store, levels, state, opts.Value);
    }

    private static LevelSettings Scheduled => LevelSettings.Default with
    {
        Mode = LevelSettings.ModeScheduled,
        Schedule = [new LevelStep(0, Live.Levels.Detailed), new LevelStep(3, Live.Levels.Summary), new LevelStep(6, Live.Levels.None)]
    };

    [Theory]
    [InlineData(0.30, "CONTEXT · DETAILED")]
    [InlineData(0.25, "CONTEXT · DETAILED")]
    [InlineData(0.24, "CONTEXT")]
    [InlineData(0.10, "CONTEXT")]
    [InlineData(0.09, null)]
    [InlineData(0.05, null)]
    public void TheZoneBelowTheSummaryThresholdNamesTheStreamLevelAndTheAnomalyLevel(double width, string? expected) =>
        Assert.Equal(expected, Demo.Web.Components.Shared.LevelScale.ZoneText(Live.Levels.Detailed, width));

    [Fact]
    public void TheDefaultsSerializeToTheCommittedFile()
    {
        var committed = File.ReadAllText(RepoFile("config", "level-settings.json")).ReplaceLineEndings("\n");
        Assert.Equal(committed, LevelSettingsFile.Serialize(LevelSettings.Default));
    }

    [Fact]
    public async Task WrittenSettingsReadBackTheSame()
    {
        var r = Build();
        var s = Scheduled with { Backpressure = new ThresholdPair(0.3, 0.9), PollSeconds = 10 };
        await r.Store.WriteAsync(s, CancellationToken.None);
        var read = r.Store.Read();
        Assert.True(read.Valid);
        Assert.Equal(s.JobKeys(), read.Settings.JobKeys());
        Assert.False(File.Exists(r.Store.Path + ".tmp"));
    }

    [Fact]
    public async Task ApplyWritesTheFileAndSubmitsTheJobWithoutASourceOverride()
    {
        var r = Build();
        r.Levels.Record(Live.Levels.Summary, 1);
        r.State.SetControlSource("scheduled");
        var s = LevelSettings.Default with { Backpressure = new ThresholdPair(0.3, 0.9) };

        var result = await r.Service.ApplyLevelSettingsAsync(s, CancellationToken.None);

        Assert.Equal(ActionStates.Done, result.State);
        Assert.Equal("0.9", r.Store.Current.JobKeys()["control.backpressure.toNone"]);
        var call = Assert.Single(r.Processes.Calls);
        Assert.EndsWith("Submit-Job.ps1", call.Args);
        Assert.DoesNotContain("-ControlSource", call.Args);
        Assert.Equal(Live.Levels.Unknown, r.Levels.Current);
        Assert.Null(r.State.ControlSource);
        Assert.NotNull(r.Service.LastApplyMs);
    }

    [Fact]
    public async Task TheNextRunCarriesTheCauseOfTheApplyAndAResetClearsIt()
    {
        var opts = TestHelpers.Options();
        var hub = new EventHub();
        var flink = new FakeFlink();
        var poller = new StatusPoller(flink, new FakePrometheus(), new FakeOpenSearch(), new FakeToxiproxy(), new SystemState(hub), new LevelLog(),
            new Timeline(hub), hub, opts, TestHelpers.Log<StatusPoller>());
        var store = new LevelSettingsStore(opts);
        var script = opts.Value.ResolvePath(opts.Value.SubmitScript);
        Directory.CreateDirectory(Path.GetDirectoryName(script)!);
        File.WriteAllText(script, "# fake");
        var service = new ScenarioService(new FakeProcessRunner(), new FakeToxiproxy(), new ScenarioConfig(opts), store,
            new Timeline(hub), new LevelLog(), new SystemState(hub), hub, new AlertFeedGate(), opts, TestHelpers.Log<ScenarioService>(), poller: poller);
        await store.WriteAsync(LevelSettings.Default, CancellationToken.None);

        flink.Overview = new([new Infrastructure.FlinkJob("job-1", "URD", "RUNNING", 1000)], 1);
        await poller.PollOnceAsync(opts.Value, CancellationToken.None);
        await service.ApplyLevelSettingsAsync(Scheduled, CancellationToken.None);
        flink.Overview = new([new Infrastructure.FlinkJob("job-2", "URD", "RUNNING", 2000)], 1);
        await poller.PollOnceAsync(opts.Value, CancellationToken.None);
        await service.ApplyLevelSettingsAsync(Scheduled with { PollSeconds = 7 }, CancellationToken.None);
        flink.Overview = new([new Infrastructure.FlinkJob("job-3", "URD", "RUNNING", 3000)], 1);
        await poller.PollOnceAsync(opts.Value, CancellationToken.None);
        flink.Overview = new([new Infrastructure.FlinkJob("job-4", "URD", "RUNNING", 4000)], 1);
        await poller.PollOnceAsync(opts.Value, CancellationToken.None);

        Assert.Equal([null, RestartCauses.Mode, RestartCauses.Settings, null], poller.Runs.Select(r => r.Cause));

        poller.NoteRestartCause(RestartCauses.Mode);
        poller.ResetGenerationCount();
        flink.Overview = new([new Infrastructure.FlinkJob("job-5", "URD", "RUNNING", 5000)], 1);
        await poller.PollOnceAsync(opts.Value, CancellationToken.None);
        Assert.Null(Assert.Single(poller.Runs).Cause);
    }

    [Fact]
    public async Task ARunSeenWhileTheScriptRunsCarriesTheCauseAndAFailedSubmissionForgetsIt()
    {
        var opts = TestHelpers.Options();
        var hub = new EventHub();
        var flink = new FakeFlink();
        var poller = new StatusPoller(flink, new FakePrometheus(), new FakeOpenSearch(), new FakeToxiproxy(), new SystemState(hub), new LevelLog(),
            new Timeline(hub), hub, opts, TestHelpers.Log<StatusPoller>());
        var store = new LevelSettingsStore(opts);
        var script = opts.Value.ResolvePath(opts.Value.SubmitScript);
        Directory.CreateDirectory(Path.GetDirectoryName(script)!);
        File.WriteAllText(script, "# fake");
        var runner = new FakeProcessRunner();
        var service = new ScenarioService(runner, new FakeToxiproxy(), new ScenarioConfig(opts), store,
            new Timeline(hub), new LevelLog(), new SystemState(hub), hub, new AlertFeedGate(), opts, TestHelpers.Log<ScenarioService>(), poller: poller);
        await store.WriteAsync(LevelSettings.Default, CancellationToken.None);

        flink.Overview = new([new Infrastructure.FlinkJob("job-1", "URD", "RUNNING", 1000)], 1);
        await poller.PollOnceAsync(opts.Value, CancellationToken.None);
        // the script waits for the new job; the poller sees it before the script returns
        runner.OnRun = () =>
        {
            flink.Overview = new([new Infrastructure.FlinkJob("job-2", "URD", "RUNNING", 2000)], 1);
            poller.PollOnceAsync(opts.Value, CancellationToken.None).GetAwaiter().GetResult();
        };
        await service.ApplyLevelSettingsAsync(Scheduled, CancellationToken.None);
        runner.OnRun = null;
        runner.ExitCode = 1;
        await service.ApplyLevelSettingsAsync(Scheduled with { PollSeconds = 7 }, CancellationToken.None);
        flink.Overview = new([new Infrastructure.FlinkJob("job-3", "URD", "RUNNING", 3000)], 1);
        await poller.PollOnceAsync(opts.Value, CancellationToken.None);

        Assert.Equal([null, RestartCauses.Mode, null], poller.Runs.Select(r => r.Cause));
    }

    [Fact]
    public async Task AFailedSubmissionRestoresTheOldFile()
    {
        var r = Build();
        await r.Store.WriteAsync(LevelSettings.Default, CancellationToken.None);
        var before = File.ReadAllText(r.Store.Path);
        r.Processes.ExitCode = 1;
        r.Levels.Record(Live.Levels.Detailed, 1);

        var result = await r.Service.ApplyLevelSettingsAsync(Scheduled, CancellationToken.None);

        Assert.Equal("job_submit_failed", result.Code);
        Assert.Equal(before, File.ReadAllText(r.Store.Path));
        Assert.Equal(Live.Levels.Detailed, r.Levels.Current);
    }

    [Fact]
    public async Task InvalidSettingsAreRefusedUnwritten()
    {
        var r = Build();
        var result = await r.Service.ApplyLevelSettingsAsync(LevelSettings.Default with { Backpressure = new ThresholdPair(0.8, 0.3) }, CancellationToken.None);
        Assert.Equal("invalid_settings", result.Code);
        Assert.False(File.Exists(r.Store.Path));
        Assert.Empty(r.Processes.Calls);
    }

    [Fact]
    public async Task ApplyWithoutTheScriptIsAnErrorAndLeavesTheFile()
    {
        var r = Build(withSubmitScript: false);
        var result = await r.Service.RunAsync(ScenarioActions.ApplyLevelSettings, CancellationToken.None);
        Assert.Equal("job_submit_failed", result.Code);
        Assert.Empty(r.Processes.Calls);
        Assert.False(File.Exists(r.Store.Path));
    }

    [Theory]
    [InlineData(SlowdownValues.Normal, 700, true)]
    [InlineData(SlowdownValues.Severe, 3000, true)]
    [InlineData(SlowdownValues.None, 0, false)]
    public async Task SlowdownTakesOneOfThreeValues(string value, int latency, bool on)
    {
        var r = Build();
        r.Options.Placeholders.SlowdownLatencyMs = 700;
        r.Options.Placeholders.SevereSlowdownLatencyMs = 3000;
        var result = await r.Service.RunAsync(ScenarioActions.Slowdown, value, CancellationToken.None);
        Assert.Equal(ActionStates.Done, result.State);
        Assert.Equal(latency, r.Toxi.Latency);
        Assert.Equal(on, r.State.SlowdownOn);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("fast")]
    public async Task SlowdownWithoutAKnownValueIsRefused(string? value)
    {
        var r = Build();
        var result = await r.Service.RunAsync(ScenarioActions.Slowdown, value, CancellationToken.None);
        Assert.Equal("unknown_slowdown", result.Code);
        Assert.Equal(0, r.Toxi.Latency);
        Assert.False(r.State.SlowdownOn);
    }

    [Theory]
    [InlineData("severe-slowdown")]
    [InlineData("remove-slowdown")]
    [InlineData("level-scheduled")]
    [InlineData("level-backpressure")]
    [InlineData("import-registry")]
    public async Task TheOldActionsAreGone(string action)
    {
        var r = Build();
        Assert.Equal("unknown_action", (await r.Service.RunAsync(action, CancellationToken.None)).Code);
        Assert.Equal(["start-generator", "slowdown", "reset", "apply-level-settings"], ScenarioActions.All);
    }

    [Fact]
    public void TheFormReadsDecimalCommasAndPoints()
    {
        var d = LevelCard.ToDraft(LevelSettings.Default, "uk");
        Assert.Equal("0,30", d.BpSummary);
        d.BpNone = "0.9";
        var s = LevelCard.Build(d, LevelSettings.Default, out var errors);
        Assert.Empty(errors);
        Assert.Equal(new ThresholdPair(0.3, 0.9), s!.Backpressure);
    }

    [Theory]
    [InlineData("0,80", "0,30", "order")]
    [InlineData("0,30", "1,2", "range")]
    [InlineData("abc", "0,80", "range")]
    public void TheFormRefusesBadThresholdsOfTheChosenMode(string toSummary, string toNone, string code)
    {
        var d = LevelCard.ToDraft(LevelSettings.Default, "uk");
        d.BpSummary = toSummary;
        d.BpNone = toNone;
        Assert.Null(LevelCard.Build(d, LevelSettings.Default, out var errors));
        Assert.Equal(code, errors["backpressure"]);
    }

    [Fact]
    public void AHiddenModeNeverBlocksApply()
    {
        var d = LevelCard.ToDraft(LevelSettings.Default, "en");
        d.CpuSummary = "0.9";
        d.Steps.Clear();
        var s = LevelCard.Build(d, LevelSettings.Default, out var errors);
        Assert.Empty(errors);
        Assert.Equal(LevelSettings.Default.Cpu, s!.Cpu);
        Assert.Equal(LevelSettings.Default.Schedule, s.Schedule);
    }

    [Theory]
    [InlineData(new[] { "0", "3", "6" }, null)]
    [InlineData(new string[0], "schedule.empty")]
    [InlineData(new[] { "1" }, "schedule.firstNotZero")]
    [InlineData(new[] { "0", "3", "3" }, "schedule.notIncreasing")]
    [InlineData(new[] { "0", "x" }, "schedule.number")]
    [InlineData(new[] { "0", "1", "2", "3", "4", "5" }, "schedule.tooLong")]
    public void TheScheduleIsChecked(string[] minutes, string? code)
    {
        var d = LevelCard.ToDraft(LevelSettings.Default, "en");
        d.Mode = LevelSettings.ModeScheduled;
        d.Steps = [.. minutes.Select(m => new LevelCard.Step { AtMin = m, Level = Live.Levels.Summary })];
        var s = LevelCard.Build(d, LevelSettings.Default, out var errors);
        if (code is null)
        {
            Assert.Empty(errors);
            Assert.Equal("0s:SUMMARY,180s:SUMMARY,360s:SUMMARY", s!.ScheduleKey());
        }
        else
        {
            Assert.Equal(code, errors["schedule"]);
        }
    }

    [Theory]
    [InlineData("0", "pollSeconds")]
    [InlineData("61", "pollSeconds")]
    public void TheSharedNumbersAreChecked(string poll, string group)
    {
        var d = LevelCard.ToDraft(LevelSettings.Default, "en");
        d.Poll = poll;
        LevelCard.Build(d, LevelSettings.Default, out var errors);
        Assert.True(errors.ContainsKey(group));
    }

    [Theory]
    [InlineData("0", "zones.maxDetailed", "limit")]
    [InlineData("61", "zones.maxDetailed", "limit")]
    [InlineData("abc", "zones.maxDetailed", "limit")]
    public void TheZoneLimitIsChecked(string value, string group, string kind)
    {
        var d = LevelCard.ToDraft(LevelSettings.Default, "en");
        d.ZoneMax = value;
        Assert.Null(LevelCard.Build(d, LevelSettings.Default, out var errors));
        Assert.Equal(kind, errors[group]);
    }

    [Theory]
    [InlineData(nameof(LevelCard.Draft.ZoneDrop), "0", "zones.dropPct", "percent")]
    [InlineData(nameof(LevelCard.Draft.ZoneDeviation), "101", "zones.sensorDeviationPct", "percent")]
    [InlineData(nameof(LevelCard.Draft.ZoneFlow), "0", "zones.flowRisePct", "percent")]
    [InlineData(nameof(LevelCard.Draft.ZoneSensors), "11", "zones.minSensorsDropped", "sensors")]
    [InlineData(nameof(LevelCard.Draft.ZoneClean), "0", "zones.cleanWindows", "windows")]
    [InlineData(nameof(LevelCard.Draft.ZoneConsecutive), "11", "zones.consecutiveWindows", "windows")]
    public void EveryZoneFieldHasItsOwnError(string property, string value, string group, string kind)
    {
        var d = LevelCard.ToDraft(LevelSettings.Default, "en");
        typeof(LevelCard.Draft).GetProperty(property)!.SetValue(d, value);
        Assert.Null(LevelCard.Build(d, LevelSettings.Default, out var errors));
        Assert.Equal(kind, errors[group]);
    }

    [Theory]
    [InlineData(LevelSettings.ModeBackpressure)]
    [InlineData(LevelSettings.ModeCpu)]
    [InlineData(LevelSettings.ModeScheduled)]
    public void TheZoneBlockIsBuiltInEveryMode(string mode)
    {
        var d = LevelCard.ToDraft(LevelSettings.Default, "uk");
        d.Mode = mode;
        d.ZoneMax = "1";
        d.ZoneClean = "7";
        var s = LevelCard.Build(d, LevelSettings.Default, out var errors);
        Assert.Empty(errors);
        Assert.Equal(1, s!.Zones.MaxDetailed);
        Assert.Equal(7, s.Zones.CleanWindows);
        Assert.Equal(ZoneSettings.Default.DropPct, s.Zones.DropPct);
        d.ZoneDrop = "0";
        Assert.Null(LevelCard.Build(d, LevelSettings.Default, out errors));
        Assert.True(errors.ContainsKey("zones.dropPct"));
    }

    [Fact]
    public void TheFormShowsTheZoneBlockWithItsLabelsAndNoHelperText()
    {
        var card = File.ReadAllText(RepoFile("src", "web", "Components", "Settings", "LevelCard.razor"));
        Assert.Contains("settings.level.zone.title", card, StringComparison.Ordinal);
        foreach (var field in new[] { "maxDetailed", "dropPct", "sensorDeviationPct", "cleanWindows", "flowRisePct", "minSensorsDropped", "consecutiveWindows" })
        {
            Assert.Contains($"ZoneField(\"{field}\"", card, StringComparison.Ordinal);
        }
        var uk = JsonSerializer.Deserialize<Dictionary<string, string>>(File.ReadAllText(RepoFile("src", "web", "I18n", "uk.json")))!;
        Assert.Equal("Підвищення для зони", uk["settings.level.zone.title"]);
        Assert.Equal("Зон на детальному одночасно, не більше", uk["settings.level.zone.maxDetailed"]);
        Assert.DoesNotContain(uk.Keys, k => k.StartsWith("settings.level.zone.", StringComparison.Ordinal) && (k.EndsWith(".help", StringComparison.Ordinal) || k.EndsWith(".hint", StringComparison.Ordinal)));
    }

    [Fact]
    public void DefaultsFillTheShowValues()
    {
        var d = LevelCard.ToDraft(LevelSettings.Default, "uk");
        Assert.Equal((LevelSettings.ModeBackpressure, "0,30", "0,80", "5", "2", "3"), (d.Mode, d.BpSummary, d.BpNone, d.Poll, d.Escalate, d.Cooldown));
    }

    [Fact]
    public void ControlIsItsOwnPageWithNoMenuItemAndNoRedirect()
    {
        var web = RepoFile("src", "web", "Components");
        var control = File.ReadAllText(Path.Combine(web, "Pages", "ControlPage.razor"));
        Assert.StartsWith("@page \"/control\"", control, StringComparison.Ordinal);
        Assert.Contains("<StandCard", control, StringComparison.Ordinal);
        // the one component that answers /control, and it is not a redirect
        var routed = Directory.GetFiles(web, "*.razor", SearchOption.AllDirectories)
            .Where(f => File.ReadAllText(f).Contains("@page \"/control\"", StringComparison.Ordinal)).Select(f => Path.GetFileName(f)!).ToArray();
        Assert.Equal(["ControlPage.razor"], routed);
        Assert.DoesNotContain("/settings#stand", File.ReadAllText(Path.Combine(web, "Pages", "Redirects.razor")), StringComparison.Ordinal);
        Assert.DoesNotContain("/control", File.ReadAllText(Path.Combine(web, "Layout", "MainLayout.razor")), StringComparison.Ordinal);
        var settings = File.ReadAllText(Path.Combine(web, "Pages", "SettingsPage.razor"));
        Assert.StartsWith("@page \"/settings\"", settings, StringComparison.Ordinal);
        Assert.DoesNotContain("StandCard", settings, StringComparison.Ordinal);
        Assert.DoesNotContain("control.", settings, StringComparison.Ordinal);
    }

    [Fact]
    public void TheControlPageIsRoutedAndTheStandCardHasTheScenarioButtons()
    {
        var route = Assert.Single(typeof(ControlPage).GetCustomAttributes(typeof(Microsoft.AspNetCore.Components.RouteAttribute), false)
            .Cast<Microsoft.AspNetCore.Components.RouteAttribute>());
        Assert.Equal("/control", route.Template);
        var card = File.ReadAllText(RepoFile("src", "web", "Components", "Settings", "StandCard.razor"));
        foreach (var e in new[] { "ScenarioEvents.Burst", "ScenarioEvents.SensorFault", "ScenarioEvents.TwoIncidents", "ScenarioEvents.Stop" })
        {
            Assert.Contains(e, card, StringComparison.Ordinal);
        }
        Assert.Equal(["burst", "sensor-fault", "two-incidents", "stop"], ScenarioEvents.All);
    }

    [Theory]
    [InlineData(0, "0:00")]
    [InlineData(9, "0:09")]
    [InlineData(130, "2:10")]
    [InlineData(3605, "60:05")]
    public void TheScenarioClockIsMinutesAndSeconds(long seconds, string text) => Assert.Equal(text, StandCard.Elapsed(seconds));

    private static string State(string commandId, string e, string state, string[] zones, long startedAt, int durationSec, long at = 1) =>
        JsonSerializer.Serialize(new Demo.Contracts.ScenarioState(commandId, e, state, zones, startedAt, durationSec, at), new JsonSerializerOptions(JsonSerializerDefaults.Web));

    private static ScenarioStateConsumer Consumer() =>
        new(new EventHub(), new AlertFeedGate(), TestHelpers.Options(), TestHelpers.Log<ScenarioStateConsumer>());

    [Fact]
    public void AStartedStateRunsUntilFinishedOrUntilItsDurationIsUp()
    {
        var c = Consumer();
        Assert.Null(c.Current);
        Assert.False(c.IsRunning(5));
        Assert.NotNull(c.Apply(State("c1", "burst", "started", ["017"], 1000, 60)));
        Assert.True(c.IsRunning(500), "before t0 the scenario is already in force");
        Assert.True(c.IsRunning(60_999));
        Assert.False(c.IsRunning(61_000), "the duration ends it should the finished state never come");
        c.Apply(State("c1", "burst", "finished", ["017"], 1000, 60));
        Assert.False(c.IsRunning(2000));
        Assert.Equal("finished", c.Current!.State);
    }

    [Fact]
    public void ARejectedStateDoesNotChangeTheRunningScenario()
    {
        var c = Consumer();
        c.Apply(State("c1", "two-incidents", "started", ["017", "031"], 1000, 300));
        var rejected = c.Apply(State("c2", "burst", "rejected", ["017", "031"], 1000, 300));
        Assert.Equal("rejected", rejected!.State);
        Assert.Equal("c1", c.Current!.CommandId);
        Assert.True(c.IsRunning(2000));
    }

    [Theory]
    [InlineData("not json")]
    [InlineData("{}")]
    [InlineData("""{"commandId":"c","event":"burst","state":"paused","zones":[],"startedAt":1,"durationSec":1,"at":1}""")]
    public void ARecordThatIsNotAStateIsSkipped(string text)
    {
        var c = Consumer();
        Assert.Null(c.Apply(text));
        Assert.Null(c.Current);
    }

    [Fact]
    public void ClearForgetsTheState()
    {
        var c = Consumer();
        c.Apply(State("c1", "burst", "started", ["017"], 1000, 60));
        c.Clear();
        Assert.Null(c.Current);
    }

    [Fact]
    public void AnOffsetBelowTheOneReadMeansARecreatedTopicAndClearsTheState()
    {
        var c = Consumer();
        Assert.False(c.NoteOffset(0, 0, false));
        c.Apply(State("c1", "burst", "started", ["017"], 1000, 600));
        Assert.False(c.NoteOffset(0, 1, false));
        Assert.False(c.NoteOffset(0, 2, true), "the end of the partition after the last record");
        Assert.NotNull(c.Current);
        Assert.True(c.NoteOffset(0, 0, true), "a reset run as a script: the new topic is empty");
        Assert.Null(c.Current);
        Assert.False(c.NoteOffset(0, 0, false), "the first record of the new topic");
    }

    [Fact]
    public async Task ResetForgetsTheRunningScenario()
    {
        var hub = new EventHub();
        var opts = TestHelpers.Options();
        var c = new ScenarioStateConsumer(hub, new AlertFeedGate(), opts, TestHelpers.Log<ScenarioStateConsumer>());
        c.Apply(State("c1", "burst", "started", ["017"], DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), 600));
        Assert.True(c.IsRunning(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()));
        var service = new ScenarioService(new FakeProcessRunner(), new FakeToxiproxy(), new ScenarioConfig(opts), new LevelSettingsStore(opts),
            new Timeline(hub), new LevelLog(), new SystemState(hub), hub, new AlertFeedGate(), opts, TestHelpers.Log<ScenarioService>(), null, c);
        await service.RunAsync(ScenarioActions.Reset, CancellationToken.None);
        Assert.Null(c.Current);
        Assert.False(c.IsRunning(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()));
    }

    private sealed record ControlRig(WebApplication App, FakeKafkaProducer Kafka, ScenarioStateConsumer States, HttpClient Client) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            Client.Dispose();
            await App.DisposeAsync();
        }
    }

    private static async Task<ControlRig> StartControlAsync()
    {
        var rig = Build();
        var kafka = new FakeKafkaProducer();
        var states = Consumer();
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Services.AddSingleton(TestHelpers.Options());
        builder.Services.AddSingleton(rig.Service);
        builder.Services.AddSingleton(new ScenarioConfig(TestHelpers.Options()));
        builder.Services.AddSingleton(states);
        builder.Services.AddSingleton<Demo.Web.Incidents.IKafkaJsonProducer>(kafka);
        builder.Services.AddSingleton<Demo.Web.Incidents.IncidentCommands>();
        var app = builder.Build();
        // TestServer has no remote address; the filter wants a loopback caller
        app.Use((ctx, next) =>
        {
            ctx.Connection.RemoteIpAddress = System.Net.IPAddress.Loopback;
            return next(ctx);
        });
        ScenarioEndpoints.Map(app);
        await app.StartAsync();
        return new ControlRig(app, kafka, states, app.GetTestClient());
    }

    private static async Task<(System.Net.HttpStatusCode Status, string? Code)> Post(ControlRig rig, string action)
    {
        using var response = await rig.Client.PostAsync(new Uri($"/api/scenario/{action}", UriKind.Relative), null);
        var body = await response.Content.ReadFromJsonAsync<JsonElement>();
        return (response.StatusCode, body.TryGetProperty("code", out var c) && c.ValueKind == JsonValueKind.String ? c.GetString() : null);
    }

    [Theory]
    [InlineData("burst")]
    [InlineData("sensor-fault")]
    [InlineData("two-incidents")]
    [InlineData("stop")]
    public async Task AScenarioActionPutsOneCommandOnTheScenarioTopic(string action)
    {
        await using var rig = await StartControlAsync();
        var (status, code) = await Post(rig, action);
        Assert.Equal(System.Net.HttpStatusCode.OK, status);
        Assert.Null(code);
        var (topic, key, json) = Assert.Single(rig.Kafka.Sent);
        Assert.Equal("control.scenario", topic);
        Assert.Null(key);
        var command = JsonSerializer.Deserialize<JsonElement>(json);
        Assert.Equal(action, command.GetProperty("event").GetString());
        Assert.False(string.IsNullOrEmpty(command.GetProperty("commandId").GetString()));
        Assert.True(command.GetProperty("at").GetInt64() > 0);
    }

    [Fact]
    public async Task AScenarioIsRefusedWith409WhileOneRunsAndNothingIsSent()
    {
        await using var rig = await StartControlAsync();
        var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        rig.States.Apply(State("c1", "two-incidents", "started", ["017", "031"], now + 30_000, 300));
        foreach (var action in new[] { "burst", "sensor-fault", "two-incidents" })
        {
            var (status, code) = await Post(rig, action);
            Assert.Equal(System.Net.HttpStatusCode.Conflict, status);
            Assert.Equal("scenario_running", code);
        }
        Assert.Empty(rig.Kafka.Sent);
        // a stop goes through while the scenario runs, and after it ends a new scenario is accepted
        Assert.Equal(System.Net.HttpStatusCode.OK, (await Post(rig, "stop")).Status);
        rig.States.Apply(State("c2", "stop", "finished", ["017", "031"], now, 5));
        Assert.Equal(System.Net.HttpStatusCode.OK, (await Post(rig, "burst")).Status);
        Assert.Equal(2, rig.Kafka.Sent.Count);
    }

    [Fact]
    public async Task ADownBrokerGives503BrokerUnreachable()
    {
        await using var rig = await StartControlAsync();
        rig.Kafka.Fail = true;
        var (status, code) = await Post(rig, "burst");
        Assert.Equal(System.Net.HttpStatusCode.ServiceUnavailable, status);
        Assert.Equal("broker_unreachable", code);
    }

    [Fact]
    public async Task TheOldActionsAndUnknownOnesAnswerAsBefore()
    {
        await using var rig = await StartControlAsync();
        Assert.Equal((System.Net.HttpStatusCode.NotFound, "unknown_action"), await Post(rig, "explode"));
        Assert.Empty(rig.Kafka.Sent);
    }

    [Fact]
    public async Task TheStateEndpointCarriesTheCurrentScenario()
    {
        await using var rig = await StartControlAsync();
        var before = await rig.Client.GetFromJsonAsync<JsonElement>("/api/scenario");
        Assert.Equal(JsonValueKind.Null, before.GetProperty("current").ValueKind);
        rig.States.Apply(State("c1", "burst", "started", ["017"], 5000, 120));
        var after = await rig.Client.GetFromJsonAsync<JsonElement>("/api/scenario");
        var current = after.GetProperty("current");
        Assert.Equal("burst", current.GetProperty("event").GetString());
        Assert.Equal("017", current.GetProperty("zones")[0].GetString());
        Assert.Equal(120, current.GetProperty("durationSec").GetInt32());
        Assert.True(after.TryGetProperty("actions", out _));
    }

    [Fact]
    public void TheThreeCardsComeInThePlannedOrder()
    {
        var page = File.ReadAllText(RepoFile("src", "web", "Components", "Pages", "SettingsPage.razor"));
        var at = new[] { "settings.level.title", "settings.seal.title", "settings.aging.title" }
            .Select(k => page.IndexOf(k, StringComparison.Ordinal)).ToList();
        Assert.All(at, i => Assert.True(i > 0));
        Assert.Equal(at.Order(), at);
        var uk = JsonSerializer.Deserialize<Dictionary<string, string>>(File.ReadAllText(RepoFile("src", "web", "I18n", "uk.json")))!;
        Assert.Equal(["Рівень деталізації", "Закриття індексу", "Поетапне зниження деталізації"],
            new[] { "settings.level.title", "settings.seal.title", "settings.aging.title" }.Select(k => uk[k]));
        Assert.Equal("Запустити потік показів", uk["control.start"]);
        Assert.Equal(3, System.Text.RegularExpressions.Regex.Matches(page, "<section class=\"card ").Count);
    }
}
