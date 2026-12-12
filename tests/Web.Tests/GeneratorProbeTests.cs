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
}
