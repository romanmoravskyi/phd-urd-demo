using Demo.Contracts;
using PhD.ProvAging.LoadDriver.Water;
using Xunit;

namespace Demo.Generator.Tests;

public class WaterWorkloadTests
{
    private const long Origin = 1_796_256_001_000L; // an odd second
    private static readonly IReadOnlyList<DeviceRow> Rows = RegistryBuilder.Build(WaterOptions.DefaultSeed);
    private static readonly GeneratorSettings Settings = new();
    private static readonly WaterWorkload Quiet = new(Rows, RegistryBuilder.Types, Settings, Origin, noise: false);
    private static readonly WaterWorkload Noisy = new(Rows, RegistryBuilder.Types, Settings, Origin);

    private static DeviceRow Device(string id) => Rows.Single(r => r.DeviceId == id);

    private static DeviceTypeRow Type(string typeId) => RegistryBuilder.Types.Single(t => t.TypeId == typeId);

    /// <summary>The mean of the true values of a device in each simulated hour (one minute) for two days.</summary>
    private static double[] MinuteMeans(WaterWorkload workload, DeviceRow device)
    {
        var means = new double[48];
        for (var minute = 0; minute < means.Length; minute++)
        {
            var sum = 0.0;
            var count = 0;
            for (var t = workload.NextStepMs(Origin + minute * 60_000L); t < Origin + (minute + 1) * 60_000L; t += 2000)
            {
                var pack = workload.BuildPack(device, t);
                sum += pack.records[0].v!.Value * Type(device.TypeId).Factor + device.CalibrationOffset;
                count++;
            }
            means[minute] = sum / count;
        }
        return means;
    }

    private static (double Deviation, double Adjacent) Variation(double[] means)
    {
        var deviation = 0.0;
        var adjacent = 0.0;
        for (var i = 1; i < means.Length; i++)
        {
            adjacent = Math.Max(adjacent, Math.Abs(means[i] - means[i - 1]) / means[i - 1]);
            if (i >= 5)
            {
                var previous = means[(i - 5)..i].Average();
                deviation = Math.Max(deviation, Math.Abs(means[i] - previous) / previous);
            }
        }
        return (deviation, adjacent);
    }

    [Fact]
    public void QuietDayStaysWithinTheLimitsForPressure()
    {
        foreach (var id in new[] { "P-017-0", "P-017-3", "P-031-4", "P-001-6" })
        {
            var (deviation, adjacent) = Variation(MinuteMeans(Quiet, Device(id)));
            Assert.True(deviation < 0.08, $"{id}: deviation {deviation:P1}");
            Assert.True(adjacent < 0.05, $"{id}: adjacent {adjacent:P1}");
        }
    }

    [Fact]
    public void QuietDayStaysWithinTheLimitsForFlow()
    {
        foreach (var id in new[] { "F-017", "F-031" })
        {
            var (deviation, adjacent) = Variation(MinuteMeans(Quiet, Device(id)));
            Assert.True(deviation < 0.20, $"{id}: deviation {deviation:P1}");
            Assert.True(adjacent < 0.05, $"{id}: adjacent {adjacent:P1}");
        }
    }

    [Fact]
    public void DemandHasMorningAndEveningPeaksAndANightMinimum()
    {
        var hours = Enumerable.Range(0, 2400).Select(i => i / 100.0).ToArray();
        var demand = hours.Select(DiurnalCurve.Demand).ToArray();
        Assert.All(demand, s => Assert.InRange(s, -1.0, 1.0));
        Assert.InRange(hours[Array.IndexOf(demand, demand.Min())], 2.0, 4.0);
        var peaks = Enumerable.Range(1, demand.Length - 2)
            .Where(i => demand[i] > demand[i - 1] && demand[i] >= demand[i + 1])
            .Select(i => hours[i])
            .ToArray();
        Assert.Equal(2, peaks.Length);
        Assert.InRange(peaks[0], 6.0, 8.0);
        Assert.InRange(peaks[1], 18.0, 20.0);
        Assert.Equal(DiurnalCurve.Demand(5.5), DiurnalCurve.Demand(29.5), 9);
    }

    [Fact]
    public void RawValueCorrectedGivesTheTrueValue()
    {
        foreach (var id in new[] { "P-017-5", "P-001-4", "P-017-0", "F-017" })
        {
            var device = Device(id);
            var type = Type(device.TypeId);
            foreach (var t in new[] { Origin + 3000L, Origin + 45_000L, Origin + 600_000L })
            {
                var truth = Noisy.TrueValue(device, t);
                var raw = Noisy.BuildPack(device, t).records[0].v!.Value;
                Assert.Equal(truth, raw * type.Factor + device.CalibrationOffset, 9);
            }
        }
    }

    [Fact]
    public void RawUnitsFollowTheDeviceType()
    {
        var pascal = Quiet.BuildPack(Device("P-017-1"), Origin + 1000).records[0].v!.Value;
        var bar = Quiet.BuildPack(Device("P-017-0"), Origin + 1000).records[0].v!.Value;
        var litres = Quiet.BuildPack(Device("F-017"), Origin + 1000).records[0].v!.Value;
        Assert.InRange(pascal, 300_000, 500_000);
        Assert.InRange(bar, 3.0, 5.0);
        Assert.InRange(litres * 3.6, 80, 160);
    }

    [Fact]
    public void ThirtyPacksPerDevicePerMinuteOnOddSeconds()
    {
        var steps = new List<long>();
        for (var t = Quiet.NextStepMs(Origin); t < Origin + 60_000; t = Quiet.NextStepMs(t + 1))
        {
            steps.Add(t);
        }
        Assert.Equal(30, steps.Count);
        Assert.All(steps, t =>
        {
            Assert.Equal(0, t % 1000);
            Assert.Equal(1, (t / 1000) % 2);
        });
        var packs = steps.SelectMany(Quiet.BuildStep).ToList();
        Assert.Equal(480 * 30, packs.Count);
        Assert.All(packs.GroupBy(p => p.meterId), g => Assert.Equal(30, g.Count()));
    }

    [Fact]
    public void NextStepIsTheFirstOddSecondAtOrAfterNow()
    {
        Assert.Equal(1_000, Quiet.NextStepMs(0));
        Assert.Equal(1_000, Quiet.NextStepMs(1_000));
        Assert.Equal(3_000, Quiet.NextStepMs(1_001));
        Assert.Equal(3_000, Quiet.NextStepMs(2_000));
        Assert.Equal(1_796_256_001_000L, Quiet.NextStepMs(1_796_256_000_001L));
    }

    [Fact]
    public void PackHasOneRecordWithTheContractFields()
    {
        var device = Device("P-017-3");
        var t = Origin + 7000;
        var pack = Noisy.BuildPack(device, t);
        Assert.Equal("P-017-3", pack.meterId);
        Assert.Equal(t, pack.packTimestamp);
        var record = Assert.Single(pack.records);
        Assert.Equal("P-017-3/", record.bn);
        Assert.Equal(t / 1000, record.bt);
        Assert.Equal(10, record.bver);
        Assert.Equal("pressure", record.n);
        Assert.Equal("Pa", record.u);
        Assert.NotNull(record.v);
        Assert.Equal(0.0, record.t);
        Assert.Null(record.s);
        Assert.Null(record.bu);
        var flow = Assert.Single(Noisy.BuildPack(Device("F-017"), t).records);
        Assert.Equal("flow", flow.n);
        Assert.Equal("l/s", flow.u);
    }

    [Fact]
    public void SameSeedGivesTheSamePacksAndNoiseStaysSmall()
    {
        var device = Device("P-017-2");
        var t = Origin + 21_000;
        var again = new WaterWorkload(Rows, RegistryBuilder.Types, Settings, Origin);
        Assert.Equal(Noisy.BuildPack(device, t).records[0].v, again.BuildPack(device, t).records[0].v);
        var noise = Enumerable.Range(0, 500)
            .Select(i => Noisy.TrueValue(device, Origin + 1000 + i * 2000L) - Quiet.TrueValue(device, Origin + 1000 + i * 2000L))
            .ToArray();
        Assert.InRange(noise.Average(), -0.005, 0.005);
        Assert.InRange(Math.Sqrt(noise.Select(x => x * x).Average()), 0.015, 0.025);
    }

    [Fact]
    public void ScaleMovesTheValueForAnIncident()
    {
        var device = Device("P-017-3");
        var t = Origin + 5000;
        Assert.Equal(Quiet.TrueValue(device, t) * 0.7, Quiet.TrueValue(device, t, 0.7), 9);
    }
}
