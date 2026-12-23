using Demo.Web.Live;
using Demo.Web.Scenario;
using Demo.Web.Settings;
using Xunit;

namespace Demo.Web.Tests;

public sealed class StatusPollerTests
{
    private sealed record Rig(StatusPoller Poller, FakePrometheus Prom, FakeFlink Flink, FakeOpenSearch Os, FakeToxiproxy Toxi, SystemState State, LevelLog Log, Timeline Timeline, DemoOptions Options);

    private static Rig Build()
    {
        var hub = new EventHub();
        var prom = new FakePrometheus();
        var flink = new FakeFlink();
        var os = new FakeOpenSearch();
        var toxi = new FakeToxiproxy();
        var state = new SystemState(hub);
        var log = new LevelLog();
        var timeline = new Timeline(hub);
        var opts = TestHelpers.Options();
        var poller = new StatusPoller(flink, prom, os, toxi, state, log, timeline, hub, opts, TestHelpers.Log<StatusPoller>());
        return new Rig(poller, prom, flink, os, toxi, state, log, timeline, opts.Value);
    }

    [Fact]
    public async Task LevelChangeWritesTimelineAndJobIdUnchanged()
    {
        var r = Build();
        await r.Poller.PollOnceAsync(r.Options, CancellationToken.None);
        Assert.Equal(Levels.Detailed, r.Log.Current);
        Assert.Empty(r.Timeline.Events);
        r.Prom.Level = 1;
        await r.Poller.PollOnceAsync(r.Options, CancellationToken.None);
        var kinds = r.Timeline.Events.Select(e => e.Kind).ToList();
        Assert.Equal([TimelineKinds.LevelChanged, TimelineKinds.JobIdUnchanged], kinds);
        Assert.Equal(Levels.Detailed, r.Timeline.Events[0].From);
        Assert.Equal(Levels.Summary, r.Timeline.Events[0].To);
    }

    [Fact]
    public async Task BackpressureCrossingTheThresholdWritesEvents()
    {
        var r = Build();
        await r.Poller.PollOnceAsync(r.Options, CancellationToken.None);
        Assert.Equal("low", r.State.Backpressure);
        r.Prom.Backpressure = 0.6;
        await r.Poller.PollOnceAsync(r.Options, CancellationToken.None);
        Assert.Equal("high", r.State.Backpressure);
        r.Prom.Backpressure = 0.1;
        await r.Poller.PollOnceAsync(r.Options, CancellationToken.None);
        Assert.Equal([TimelineKinds.BackpressureRose, TimelineKinds.BackpressureFell], r.Timeline.Events.Select(e => e.Kind));
    }

    [Fact]
    public async Task NewGenerationIsNoticed()
    {
        var r = Build();
        r.Os.Add("provenance-detailed-ep-z017-0001", "x", new { });
        await r.Poller.PollOnceAsync(r.Options, CancellationToken.None);
        r.Os.Add("provenance-detailed-ep-z031-0001", "y", new { });
        await r.Poller.PollOnceAsync(r.Options, CancellationToken.None);
        Assert.Contains(r.Timeline.Events, e => e.Kind == TimelineKinds.GenerationOpened);
    }

    [Fact]
    public async Task UnreachableComponentsTurnDown()
    {
        var r = Build();
        r.Flink.Overview = null;
        r.Prom.Up = false;
        r.Os.Unreachable = true;
        r.Toxi.Latency = null;
        await r.Poller.PollOnceAsync(r.Options, CancellationToken.None);
        var s = r.State.Snapshot;
        Assert.Equal(ComponentStates.Down, s[SystemComponents.Flink]);
        Assert.Equal(ComponentStates.Down, s[SystemComponents.Prometheus]);
        Assert.Equal(ComponentStates.Down, s[SystemComponents.OpenSearch]);
        Assert.Equal(ComponentStates.Down, s[SystemComponents.Toxiproxy]);
        Assert.Equal(ComponentStates.Up, s[SystemComponents.WebApp]);
        Assert.Equal(Levels.Unknown, r.Log.Current);
    }

    [Fact]
    public async Task ToxicLatencyIsReflectedAsSlowdown()
    {
        var r = Build();
        r.Toxi.Latency = 400;
        await r.Poller.PollOnceAsync(r.Options, CancellationToken.None);
        Assert.True(r.State.SlowdownOn);
        Assert.Equal(400, r.State.SlowdownLatencyMs);
    }
}

public sealed class ScenarioServiceTests
{
    private sealed record Rig(ScenarioService Service, FakeProcessRunner Processes, FakeToxiproxy Toxi, Timeline Timeline, SystemState State, FakeOpenSearch Os, DemoOptions Options, AlertFeedGate Feed);

    private static Rig Build(Action<DemoOptions>? configure = null)
    {
        var hub = new EventHub();
        var processes = new FakeProcessRunner();
        var toxi = new FakeToxiproxy();
        var os = new FakeOpenSearch();
        var opts = TestHelpers.Options(configure);
        var timeline = new Timeline(hub);
        var log = new LevelLog();
        var state = new SystemState(hub);
        var feed = new AlertFeedGate();
        var service = new ScenarioService(processes, toxi, new ScenarioConfig(opts), new LevelSettingsStore(opts), timeline, log, state, hub, feed, opts, TestHelpers.Log<ScenarioService>());
        return new Rig(service, processes, toxi, timeline, state, os, opts.Value, feed);
    }

    [Fact]
    public async Task SlowdownSetsTheToxicWithTheScenarioDelay()
    {
        var r = Build(o => o.Placeholders.SlowdownLatencyMs = 333);
        var result = await r.Service.RunAsync(ScenarioActions.Slowdown, SlowdownValues.Normal, CancellationToken.None);
        Assert.Equal(ActionStates.Done, result.State);
        Assert.Equal(333, r.Toxi.Latency);
        Assert.True(r.State.SlowdownOn);
        Assert.Equal([TimelineKinds.SlowdownOn], r.Timeline.Events.Select(e => e.Kind));
    }

    [Fact]
    public async Task SevereThenRemove()
    {
        var r = Build(o => o.Placeholders.SevereSlowdownLatencyMs = 2222);
        await r.Service.RunAsync(ScenarioActions.Slowdown, SlowdownValues.Severe, CancellationToken.None);
        Assert.Equal(2222, r.Toxi.Latency);
        await r.Service.RunAsync(ScenarioActions.Slowdown, SlowdownValues.None, CancellationToken.None);
        Assert.Equal(0, r.Toxi.Latency);
        Assert.False(r.State.SlowdownOn);
        Assert.Equal(ActionStates.Done, r.Service.States[ScenarioActions.Slowdown].State);
        Assert.Equal([TimelineKinds.SevereSlowdownOn, TimelineKinds.SlowdownOff], r.Timeline.Events.Select(e => e.Kind));
    }

    [Fact]
    public async Task StartGeneratorRunsDockerCompose()
    {
        var r = Build();
        var result = await r.Service.RunAsync(ScenarioActions.StartGenerator, CancellationToken.None);
        Assert.Equal(ActionStates.Done, result.State);
        var call = Assert.Single(r.Processes.Calls);
        Assert.Equal("docker", call.File);
        Assert.Contains("--profile generator up -d", call.Args);
        Assert.Equal(ComponentStates.Up, r.State.Snapshot[SystemComponents.Generator]);
        Assert.Equal([TimelineKinds.GeneratorStarted], r.Timeline.Events.Select(e => e.Kind));
    }

    [Fact]
    public async Task ARunningStreamIsNotStartedAgainUntilItEnds()
    {
        var r = Build();
        await r.Service.RunAsync(ScenarioActions.StartGenerator, CancellationToken.None);
        var second = await r.Service.RunAsync(ScenarioActions.StartGenerator, CancellationToken.None);
        Assert.Equal((ActionStates.Error, "action_failed"), (second.State, second.Code));
        Assert.Single(r.Processes.Calls);
        Assert.Equal(ComponentStates.Up, r.State.Snapshot[SystemComponents.Generator]);

        // the probe noticed that the generator died
        r.State.SetComponent(SystemComponents.Generator, ComponentStates.Unknown);
        Assert.Equal(ActionStates.Done, (await r.Service.RunAsync(ScenarioActions.StartGenerator, CancellationToken.None)).State);
        Assert.Equal(2, r.Processes.Calls.Count);

        // a reset runs while the stream does, and the stream can be started after it
        await r.Service.RunAsync(ScenarioActions.Reset, CancellationToken.None);
        Assert.Equal(ComponentStates.Unknown, r.State.Snapshot[SystemComponents.Generator]);
        Assert.Equal(ActionStates.Done, (await r.Service.RunAsync(ScenarioActions.StartGenerator, CancellationToken.None)).State);
    }

    [Fact]
    public async Task NoStartBeforeTheFirstLookAtTheReadings()
    {
        var hub = new EventHub();
        var opts = TestHelpers.Options();
        var state = new SystemState(hub);
        var processes = new FakeProcessRunner();
        var probe = new GeneratorProbe(state, hub, new AlertFeedGate(), opts, TestHelpers.Log<GeneratorProbe>());
        var service = new ScenarioService(processes, new FakeToxiproxy(), new ScenarioConfig(opts), new LevelSettingsStore(opts),
            new Timeline(hub), new LevelLog(), state, hub, new AlertFeedGate(), opts, TestHelpers.Log<ScenarioService>(), probe: probe);
        Assert.Equal("action_failed", (await service.RunAsync(ScenarioActions.StartGenerator, CancellationToken.None)).Code);
        Assert.Empty(processes.Calls);
        probe.NoteLook();
        Assert.Equal(ActionStates.Done, (await service.RunAsync(ScenarioActions.StartGenerator, CancellationToken.None)).State);
    }

    [Fact]
    public async Task ANewGeneratorDropsTheScenarioOfTheOneBefore()
    {
        var hub = new EventHub();
        var opts = TestHelpers.Options();
        var states = new ScenarioStateConsumer(hub, new AlertFeedGate(), opts, TestHelpers.Log<ScenarioStateConsumer>());
        states.NoteOffset(0, 5, endOfPartition: false);
        states.Apply("""{"commandId":"c1","event":"burst","state":"started","zones":["017"],"startedAt":1000,"durationSec":360,"at":1}""");
        Assert.True(states.IsRunning(2000));
        var service = new ScenarioService(new FakeProcessRunner(), new FakeToxiproxy(), new ScenarioConfig(opts), new LevelSettingsStore(opts),
            new Timeline(hub), new LevelLog(), new SystemState(hub), hub, new AlertFeedGate(), opts, TestHelpers.Log<ScenarioService>(), scenarioStates: states);
        await service.RunAsync(ScenarioActions.StartGenerator, CancellationToken.None);
        Assert.False(states.IsRunning(2000));
        // the offsets are kept: a topic recreated by the reset script is still noticed
        Assert.True(states.NoteOffset(0, 0, endOfPartition: false));
    }

    [Fact]
    public async Task GeneratorFailureIsReportedAsACode()
    {
        var r = Build();
        r.Processes.ExitCode = 1;
        var result = await r.Service.RunAsync(ScenarioActions.StartGenerator, CancellationToken.None);
        Assert.Equal(ActionStates.Error, result.State);
        Assert.Equal("generator_start_failed", result.Code);
    }

    [Fact]
    public async Task ResetWithoutScriptClearsMemory()
    {
        var r = Build();
        r.Timeline.Add(TimelineKinds.SlowdownOn, Levels.Detailed, 1);

        var result = await r.Service.RunAsync(ScenarioActions.Reset, CancellationToken.None);

        Assert.Equal(ActionStates.Error, result.State);
        Assert.Equal("reset_script_missing", result.Code);
        Assert.Equal([TimelineKinds.Reset], r.Timeline.Events.Select(e => e.Kind));
        Assert.Empty(r.Os.Indices);
        Assert.Empty(r.Processes.Calls);
    }

    [Fact]
    public async Task ResetRunsTheScriptWhenPresent()
    {
        var r = Build();
        var script = r.Options.ResolvePath(r.Options.ResetScript);
        Directory.CreateDirectory(Path.GetDirectoryName(script)!);
        File.WriteAllText(script, "# fake");
        var suspendedDuringScript = false;
        r.Processes.OnRun = () => suspendedDuringScript = r.Feed.IsSuspended && r.Feed.Token.IsCancellationRequested;
        var result = await r.Service.RunAsync(ScenarioActions.Reset, CancellationToken.None);
        Assert.Equal(ActionStates.Done, result.State);
        Assert.Contains(r.Processes.Calls, c => c.Args.Contains("Reset-Demo.ps1", StringComparison.Ordinal) && !c.Args.Contains("-SkipRegistryImport", StringComparison.Ordinal));
        // without -Direct the script would hand the reset back to this web app
        Assert.Contains(r.Processes.Calls, c => c.Args.Contains("-Direct", StringComparison.Ordinal));
        Assert.True(suspendedDuringScript);
        Assert.False(r.Feed.IsSuspended);
        Assert.False(r.Feed.Token.IsCancellationRequested);
    }

    [Fact]
    public async Task FeedSuspendWaitsForTheConsumerToCloseAndResumeReopens()
    {
        var feed = new AlertFeedGate();
        feed.Enter();
        var suspend = feed.SuspendAsync(TimeSpan.FromSeconds(5), CancellationToken.None);
        Assert.True(feed.Token.IsCancellationRequested);
        Assert.False(suspend.IsCompleted);
        var open = feed.WaitOpenAsync(CancellationToken.None);
        feed.Exit();
        await suspend;
        Assert.False(open.IsCompleted);
        feed.Resume();
        await open.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.False(feed.Token.IsCancellationRequested);
    }

    [Fact]
    public async Task FeedSuspendWaitsForEveryConsumerNotJustTheFirstToLeave()
    {
        var feed = new AlertFeedGate();
        feed.Enter();
        feed.Enter();
        feed.Enter();
        var suspend = feed.SuspendAsync(TimeSpan.FromSeconds(5), CancellationToken.None);
        feed.Exit();
        feed.Exit();
        await Task.Delay(50);
        Assert.False(suspend.IsCompleted, "one consumer is still open");
        feed.Exit();
        await suspend.WaitAsync(TimeSpan.FromSeconds(1));
        // a consumer that enters again after the feed went idle is waited for again
        feed.Enter();
        var again = feed.SuspendAsync(TimeSpan.FromSeconds(5), CancellationToken.None);
        Assert.False(again.IsCompleted);
        feed.Exit();
        await again.WaitAsync(TimeSpan.FromSeconds(1));
    }

    [Fact]
    public async Task ResetClearsTheZoneLevelLogWhileTheFeedIsClosed()
    {
        var hub = new EventHub();
        var zones = new ZoneLevelLog();
        zones.TryApply(File.ReadAllLines(Path.Combine(TestHelpers.RepoRoot(), "tests", "Web.Tests", "Data", "zone-level.jsonl"))[0]);
        Assert.NotNull(zones.Ceiling);
        var feed = new AlertFeedGate();
        var opts = TestHelpers.Options();
        var service = new ScenarioService(new FakeProcessRunner(), new FakeToxiproxy(), new ScenarioConfig(opts), new LevelSettingsStore(opts),
            new Timeline(hub), new LevelLog(), new SystemState(hub), hub, feed, opts, TestHelpers.Log<ScenarioService>(), zones);
        await service.RunAsync(ScenarioActions.Reset, CancellationToken.None);
        Assert.Null(zones.Ceiling);
        Assert.Empty(zones.Zones);
    }

    [Fact]
    public async Task ResetRenewsTheKafkaProducer()
    {
        var hub = new EventHub();
        var kafka = new FakeKafkaProducer();
        var opts = TestHelpers.Options();
        var service = new ScenarioService(new FakeProcessRunner(), new FakeToxiproxy(), new ScenarioConfig(opts), new LevelSettingsStore(opts),
            new Timeline(hub), new LevelLog(), new SystemState(hub), hub, new AlertFeedGate(), opts, TestHelpers.Log<ScenarioService>(), producer: kafka);
        await service.RunAsync(ScenarioActions.Reset, CancellationToken.None);
        Assert.Equal(1, kafka.Renewed);
    }

    [Fact]
    public void ProducerIsRenewedOnANewClusterId()
    {
        Assert.True(Demo.Web.Incidents.KafkaJsonProducer.MeansNewCluster("CLUSTERID"));
        Assert.False(Demo.Web.Incidents.KafkaJsonProducer.MeansNewCluster("FAIL"));
    }

    [Fact]
    public void RenewWithoutAProducerBuildsNothing()
    {
        using var producer = new Demo.Web.Incidents.KafkaJsonProducer(TestHelpers.Options(), TestHelpers.Log<Demo.Web.Incidents.KafkaJsonProducer>());
        producer.Renew();
        producer.Renew();
    }

    [Fact]
    public async Task UnknownActionIsRejected()
    {
        var r = Build();
        var result = await r.Service.RunAsync("explode", CancellationToken.None);
        Assert.Equal("unknown_action", result.Code);
    }
}

public sealed class EventHubTests
{
    [Fact]
    public void PublishesNamedEventsToSubscribers()
    {
        var hub = new EventHub();
        var received = new List<LiveEvent>();
        var sub = hub.Subscribe(received.Add);
        hub.Publish("level", new { level = "SUMMARY" });
        var e = Assert.Single(received);
        Assert.Equal("level", e.Name);
        sub.Dispose();
        hub.Publish("level", new { level = "NONE" });
        Assert.Single(received);
        Assert.Equal(0, hub.SubscriberCount);
    }
}
