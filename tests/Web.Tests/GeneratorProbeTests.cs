using Confluent.Kafka;
using Demo.Web.Live;
using Demo.Web.Scenario;
using Xunit;

namespace Demo.Web.Tests;

public sealed class GeneratorProbeTests
{
    private static (GeneratorProbe Probe, SystemState State) Build()
    {
        var hub = new EventHub();
        var state = new SystemState(hub);
        return (new GeneratorProbe(state, hub, new AlertFeedGate(), TestHelpers.Options(), TestHelpers.Log<GeneratorProbe>()), state);
    }

    [Fact]
    public void AGrowingReadingsTopicMeansTheStreamRuns()
    {
        var (probe, state) = Build();
        Assert.True(probe.Apply(100, 160));
        Assert.Equal(ComponentStates.Up, state.Snapshot[SystemComponents.Generator]);
    }

    [Fact]
    public void ATopicThatDoesNotGrowLeavesTheStateUnknown()
    {
        var (probe, state) = Build();
        Assert.False(probe.Apply(100, 100));
        Assert.False(probe.Apply(null, 100));
        Assert.Equal(ComponentStates.Unknown, state.Snapshot[SystemComponents.Generator]);
    }

    [Fact]
    public void AKnownStateIsNotOverwritten()
    {
        var (probe, state) = Build();
        state.SetComponent(SystemComponents.Generator, ComponentStates.Down);
        Assert.False(probe.Apply(100, 160));
        Assert.Equal(ComponentStates.Down, state.Snapshot[SystemComponents.Generator]);
    }

    [Fact]
    public void ARunningStreamIsUnknownAfterTwoLooksInARowWithoutGrowth()
    {
        var (probe, state) = Build();
        state.SetComponent(SystemComponents.Generator, ComponentStates.Up);
        Assert.False(probe.Apply(100, 100));
        Assert.False(probe.Apply(100, 160));
        Assert.False(probe.Apply(160, 160));
        Assert.Equal(ComponentStates.Up, state.Snapshot[SystemComponents.Generator]);
        Assert.True(probe.Apply(160, 160));
        Assert.Equal(ComponentStates.Unknown, state.Snapshot[SystemComponents.Generator]);
        Assert.True(probe.Apply(160, 220));
        Assert.Equal(ComponentStates.Up, state.Snapshot[SystemComponents.Generator]);
    }

    [Fact]
    public void NoAnswerFromTheBrokerDoesNotStopARunningStream()
    {
        var (probe, state) = Build();
        state.SetComponent(SystemComponents.Generator, ComponentStates.Up);
        Assert.False(probe.Apply(null, null));
        Assert.False(probe.Apply(100, null));
        Assert.False(probe.Apply(null, 100));
        Assert.Equal(ComponentStates.Up, state.Snapshot[SystemComponents.Generator]);
    }

    [Fact]
    public void ALookWithAPartitionMissingIsNeitherGrowthNorAStall()
    {
        long[] ends = [40, 60];
        Assert.Equal(100, GeneratorProbe.SumEnds([0, 1], p => ends[p]));
        Assert.Null(GeneratorProbe.SumEnds([], p => ends[p]));
        var partial = GeneratorProbe.SumEnds([0, 1], p => p == 0 ? ends[p] : throw new KafkaException(ErrorCode.Local_TimedOut));
        Assert.Null(partial);

        var (probe, state) = Build();
        state.SetComponent(SystemComponents.Generator, ComponentStates.Up);
        for (var i = 0; i < 3; i++)
        {
            Assert.False(probe.Apply(100, partial));
        }
        Assert.Equal(ComponentStates.Up, state.Snapshot[SystemComponents.Generator]);
        // the skipped looks were not counted: two real ones are still needed
        Assert.False(probe.Apply(100, 100));
        Assert.True(probe.Apply(100, 100));
    }

    [Fact]
    public void AnUnknownStreamBlocksTheStartOnlyUntilTheFirstLookIsDone()
    {
        var hub = new EventHub();
        var state = new SystemState(hub);
        var probe = new GeneratorProbe(state, hub, new AlertFeedGate(), TestHelpers.Options(), TestHelpers.Log<GeneratorProbe>());
        var events = new List<LiveEvent>();
        using var sub = hub.Subscribe(events.Add);
        Assert.True(GeneratorProbe.BlocksStart(probe.FirstLookDone, state));

        probe.NoteLook();
        probe.NoteLook();
        Assert.False(GeneratorProbe.BlocksStart(probe.FirstLookDone, state));
        Assert.Equal("generator", Assert.Single(events).Name);

        state.SetComponent(SystemComponents.Generator, ComponentStates.Up);
        Assert.True(GeneratorProbe.BlocksStart(probe.FirstLookDone, state));
        // a reset removes the generator: no second wait
        state.Reset();
        Assert.False(GeneratorProbe.BlocksStart(probe.FirstLookDone, state));
        state.SetComponent(SystemComponents.Generator, ComponentStates.Down);
        Assert.False(GeneratorProbe.BlocksStart(false, state));
    }

    [Fact]
    public async Task TheFirstLookEndsWhenTheBrokerDoesNotAnswer()
    {
        var hub = new EventHub();
        var state = new SystemState(hub);
        // a name that never resolves (RFC 2606), so no broker answers
        var opts = TestHelpers.Options(o => o.KafkaBootstrap = "broker.invalid:9092");
        using var probe = new GeneratorProbe(state, hub, new AlertFeedGate(), opts, TestHelpers.Log<GeneratorProbe>());
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var sub = hub.Subscribe(_ => done.TrySetResult());
        await probe.StartAsync(CancellationToken.None);
        await done.Task.WaitAsync(TimeSpan.FromSeconds(30));
        await probe.StopAsync(CancellationToken.None);
        Assert.True(probe.FirstLookDone);
        Assert.Equal(ComponentStates.Unknown, state.Snapshot[SystemComponents.Generator]);
    }

    [Fact]
    public void TheStartButtonIsDisabledWhileTheStreamRuns()
    {
        var card = File.ReadAllText(Path.Combine(TestHelpers.RepoRoot(), "src", "web", "Components", "Settings", "StandCard.razor"));
        Assert.Contains("Disabled=\"@(AnyRunning || StartBlocked)\" Loading=\"@Running(ScenarioActions.StartGenerator)\"", card, StringComparison.Ordinal);
        // the reset stays available whatever the stream does
        Assert.Contains("Disabled=\"@AnyRunning\" Loading=\"@Running(ScenarioActions.Reset)\"", card, StringComparison.Ordinal);
    }
}
