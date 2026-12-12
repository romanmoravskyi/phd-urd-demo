using System.Text.Json;
using Demo.Contracts;
using PhD.ProvAging.LoadDriver.Water;
using Xunit;

namespace Demo.Generator.Tests;

public class WaterProgramTests
{
    private static readonly WaterOptions Plain = WaterOptions.Parse(["--workload", "water", "--scenario", "x.json"]);

    [Fact]
    public void RegistryMessagesCarryTheTypeAndTheVersion()
    {
        var rows = RegistryBuilder.Build(WaterOptions.DefaultSeed);
        var messages = WaterProgram.RegistryMessages(rows, RegistryBuilder.Types).ToList();
        Assert.Equal(480, messages.Count);
        Assert.All(messages, m => Assert.Equal(41, m.Version));
        var net = messages.Single(m => m.DeviceId == "P-017-5");
        var spec = Assert.Single(net.Measurements);
        Assert.Equal(("pressure", "Pa", "bar", 0.00001), (spec.Kind, spec.RawUnit, spec.Unit, spec.Factor));
        Assert.Equal("017-2", net.SectionId);
    }

    [Fact]
    public void SettingsComeFromTheGeneratorBlock()
    {
        var s = WaterProgram.ReadSettings(
            """{"generator":{"stepSeconds":2,"phaseSeconds":1,"seed":7,"startHour":10,"nominalBar":4.0},"slowdown":{}}""", Plain);
        Assert.Equal((2, 1, 7, 10.0, 4.0), (s.StepSeconds, s.PhaseSeconds, s.Seed, s.StartHour, s.NominalBar));
        Assert.Equal(0.25, s.DiurnalAmplitudeBar);
    }

    [Fact]
    public void SeedArgumentWinsOverTheScenario()
    {
        var options = WaterOptions.Parse(["--workload", "water", "--scenario", "x.json", "--seed", "9"]);
        Assert.Equal(9, WaterProgram.ReadSettings("""{"generator":{"seed":7}}""", options).Seed);
    }

    [Fact]
    public void PhaseMustBeBelowTheStep()
    {
        Assert.Throws<ArgumentException>(() => WaterProgram.ReadSettings("""{"generator":{"stepSeconds":2,"phaseSeconds":2}}""", Plain));
        Assert.ThrowsAny<JsonException>(() => WaterProgram.ReadSettings("{", Plain));
    }

    [Theory]
    [InlineData(0L, 5_000L, 0L)]
    [InlineData(1_000L, 3_000L, 0L)]
    [InlineData(1_000L, 7_000L, 2L)]
    [InlineData(3_000L, 3_000L, 0L)]
    public void SkippedStepsCountsTheMissedSteps(long last, long step, long expected) =>
        Assert.Equal(expected, WaterProgram.SkippedSteps(last, step, 2));
    private static readonly string ScenarioPath = Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "scenarios", "water-incident.json");

    private const long Minute = 60_000;
    private const long Now = 100 * Minute + 17_000;

    private static ScenarioController Controller() =>
        new(ScenarioFile.Parse(File.ReadAllText(ScenarioPath)), WaterOptions.DefaultSeed);

    private static ScenarioCommand Command(string id, string ev) => new(id, ev, Now);

    [Theory]
    [InlineData(100 * Minute + 17_000, 101 * Minute + 2_000)]
    [InlineData(100 * Minute, 101 * Minute + 2_000)]
    [InlineData(101 * Minute - 1, 101 * Minute + 2_000)]
    public void StartIsTheNextMinutePlusTwoSeconds(long now, long expected) =>
        Assert.Equal(expected, ScenarioController.StartTime(now));

    [Fact]
    public void StartAnswersStartedWithZonesAndDuration()
    {
        var c = Controller();
        var state = Assert.Single(c.Handle(Command("c1", "burst"), Now));
        Assert.Equal(("c1", "burst", "started", 101 * Minute + 2_000, 360), (state.CommandId, state.Event, state.State, state.StartedAt, state.DurationSec));
        Assert.Equal(["017"], state.Zones);
        Assert.Equal(Now, state.At);
        var two = Controller().Handle(Command("c2", "two-incidents"), Now).Single();
        Assert.Equal(480, two.DurationSec);
        Assert.Equal(["017", "031"], two.Zones);
    }

    [Fact]
    public void SecondCommandWhileRunningIsRejected()
    {
        var c = Controller();
        c.Handle(Command("c1", "burst"), Now);
        var before = Assert.Single(c.Handle(Command("c2", "sensor-fault"), Now + 1_000));
        Assert.Equal(("c2", "rejected", 101 * Minute + 2_000), (before.CommandId, before.State, before.StartedAt));
        var during = Assert.Single(c.Handle(Command("c3", "burst"), 101 * Minute + 90_000));
        Assert.Equal("rejected", during.State);
    }

    [Fact]
    public void UnknownEventIsRejectedAndStartsNothing()
    {
        var c = Controller();
        Assert.Equal("rejected", Assert.Single(c.Handle(Command("c1", "meteor"), Now)).State);
        Assert.Equal("started", Assert.Single(c.Handle(Command("c2", "burst"), Now)).State);
    }

    [Fact]
    public void ScenarioFinishesAtT0PlusDurationAndTheNextOneStarts()
    {
        var c = Controller();
        c.Handle(Command("c1", "burst"), Now);
        var t0 = 101 * Minute + 2_000;
        Assert.Empty(c.Tick(t0 + 359_999));
        var done = Assert.Single(c.Tick(t0 + 360_000));
        Assert.Equal(("c1", "finished", t0, 360), (done.CommandId, done.State, done.StartedAt, done.DurationSec));
        Assert.Empty(c.Tick(t0 + 361_000));
        Assert.Equal("started", Assert.Single(c.Handle(Command("c2", "burst"), t0 + 362_000)).State);
    }

    [Fact]
    public void CommandAfterTheEndGetsFinishedFirstWhenNoTickRan()
    {
        var c = Controller();
        c.Handle(Command("c1", "burst"), Now);
        var states = c.Handle(Command("c2", "sensor-fault"), 101 * Minute + 2_000 + 361_000);
        Assert.Equal(["finished", "started"], states.Select(s => s.State).ToArray());
        Assert.Equal(["c1", "c2"], states.Select(s => s.CommandId).ToArray());
    }

    [Fact]
    public void StopFinishesAtOnceAndRemovesTheEffects()
    {
        var c = Controller();
        c.Handle(Command("c1", "burst"), Now);
        var t0 = 101 * Minute + 2_000;
        var device = RegistryBuilder.Build(WaterOptions.DefaultSeed).Single(r => r.DeviceId == "P-017-3");
        Assert.True(c.ScaleAt(t0 + 120_000)(device) < 0.8);
        var stop = Assert.Single(c.Handle(Command("s1", "stop"), t0 + 120_000));
        Assert.Equal(("s1", "stop", "finished", t0, 120), (stop.CommandId, stop.Event, stop.State, stop.StartedAt, stop.DurationSec));
        Assert.Equal(1.0, c.ScaleAt(t0 + 122_000)(device));
        Assert.Empty(c.Tick(t0 + 400_000));
        Assert.Equal("started", Assert.Single(c.Handle(Command("c2", "burst"), t0 + 123_000)).State);
    }

    [Fact]
    public void StopWithNothingRunningIsFinishedWithNoZones()
    {
        var stop = Assert.Single(Controller().Handle(Command("s1", "stop"), Now));
        Assert.Equal(("finished", 0), (stop.State, stop.DurationSec));
        Assert.Empty(stop.Zones);
    }

    [Fact]
    public void EffectsStartAtT0NotAtTheCommand()
    {
        var c = Controller();
        c.Handle(Command("c1", "burst"), Now);
        var t0 = 101 * Minute + 2_000;
        var device = RegistryBuilder.Build(WaterOptions.DefaultSeed).Single(r => r.DeviceId == "P-017-3");
        Assert.Equal(1.0, c.ScaleAt(Now + 5_000)(device));
        Assert.Equal(1.0, c.ScaleAt(t0 - 1)(device));
        Assert.Equal(0.67, c.ScaleAt(t0)(device), 6);
        Assert.Equal(1.0, c.ScaleAt(t0 + 360_000)(device), 6);
    }
}
