using System.Globalization;
using Demo.Contracts;
using PhD.ProvAging.LoadDriver.Water;
using Xunit;

namespace Demo.Generator.Tests;

/// <summary>
/// The burst of the scenario file against the zone anomaly rule of the job (the <c>water.rule.*</c> keys of
/// <c>demo.properties</c>), at every start in the 24-minute day. The rule compares a window with the mean of the
/// previous five, so on the rising side of the daily pressure curve the baseline lags below the current pressure
/// and above the current flow, and a burst that is too shallow passes unseen. A window it does not confirm enters
/// the baseline and hides the windows after it. The windows are rebuilt here from the true values without noise:
/// 60 s windows of 2 s steps, as the job's processing-time window holds them.
/// </summary>
public class BurstDetectionTests
{
    private const long Origin = 1_796_256_001_000L; // an odd second, the step phase
    private const long WindowMs = 60_000;
    private const long StepMs = 2_000;
    private const int BaselineWindows = 5;
    private const string Zone = "017";

    private static readonly string Root = Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..");
    private static readonly ScenarioFile File = ScenarioFile.Parse(System.IO.File.ReadAllText(Path.Combine(Root, "scenarios", "water-incident.json")));
    private static readonly IReadOnlyDictionary<string, double> Rule = ReadRule(Path.Combine(Root, "src", "job", "src", "main", "resources", "demo.properties"));
    private static readonly IReadOnlyList<DeviceRow> Rows = RegistryBuilder.Build(WaterOptions.DefaultSeed);
    private static readonly WaterWorkload Workload = new(Rows, RegistryBuilder.Types, new GeneratorSettings(), Origin, noise: false);
    private static readonly ScenarioEngine Burst = new(File.Get("burst"), WaterOptions.DefaultSeed);
    private static readonly IReadOnlyList<DeviceRow> ZoneDevices = Rows.Where(r => r.ZoneId == Zone).ToList();

    [Fact]
    public void ThePressureBranchAndTheFlowBranchBothHoldOnTheFirstWholeBurstWindowAtEveryHour()
    {
        var missed = new List<string>();
        foreach (var tenth in Enumerable.Range(0, 240))
        {
            var first = FirstBurstWindowStart(tenth);
            var baseline = Enumerable.Range(1, BaselineWindows).Reverse().Select(k => Window(first - k * WindowMs, burstFrom: long.MaxValue)).ToList();
            var verdict = Evaluate(Window(first, burstFrom: first), baseline);
            if (!verdict.Pressure || !verdict.Flow)
            {
                missed.Add($"{Workload.SimulatedHour(first):0.0} h: drop {verdict.DropPct:0.0} %, flow {verdict.FlowRisePct:0.0} %");
            }
        }
        Assert.True(missed.Count == 0, "missed at " + string.Join("; ", missed));
    }

    [Fact]
    public void ABurstThatStartsLateInAWindowIsConfirmedByTheNextWindowAtEveryHour()
    {
        // t0 is a whole minute plus 2 s, but the job's window is a processing-time window, so the delay of the
        // pipeline (and of a slowed sink) can put the first burst step anywhere in it. A window the burst only
        // touches confirms nothing and enters the baseline; the next window must still confirm it.
        var missed = new List<string>();
        foreach (var tenth in Enumerable.Range(0, 240))
        {
            var first = FirstBurstWindowStart(tenth);
            var before = Enumerable.Range(1, BaselineWindows).Reverse().Select(k => Window(first - k * WindowMs, long.MaxValue)).ToList();
            for (var lateMs = StepMs; lateMs < WindowMs; lateMs += 3 * StepMs)
            {
                var burstFrom = first + lateMs;
                var ring = before;
                var confirmed = false;
                for (var k = 0; k < 2 && !confirmed; k++)
                {
                    var window = Window(first + k * WindowMs, burstFrom);
                    var verdict = Evaluate(window, ring);
                    confirmed = verdict.Pressure || verdict.Flow;
                    ring = [.. ring.Skip(1), window];
                }
                if (!confirmed)
                {
                    missed.Add($"{Workload.SimulatedHour(first):0.0} h, {lateMs / 1000} s late");
                }
            }
        }
        Assert.True(missed.Count == 0, "missed at " + string.Join("; ", missed));
    }

    [Fact]
    public void TheBurstSectionStaysWithinTheSensorDeviationLimitSoTheBurstGivesOnlyAPressureDrop()
    {
        foreach (var tenth in Enumerable.Range(0, 240))
        {
            var first = FirstBurstWindowStart(tenth);
            var window = Window(first, burstFrom: first);
            var median = Median(window.Sensors.Values);
            foreach (var (id, value) in window.Sensors)
            {
                Assert.True(Math.Abs(value - median) / median * 100 < Rule["sensorDeviationPct"], $"{id} at {Workload.SimulatedHour(first):0.0} h");
            }
        }
    }

    /// <summary>The start of the first burst window: five baseline windows after the stream start, then a tenth of a simulated hour per step.</summary>
    private static long FirstBurstWindowStart(int tenth) => Origin + BaselineWindows * WindowMs + tenth * (DiurnalCurve.SimulatedHourMs / 10);

    private sealed record ZoneWindow(double ZoneMean, double Flow, IReadOnlyDictionary<string, double> Sensors);

    private sealed record Verdict(bool Pressure, bool Flow, double DropPct, double FlowRisePct);

    /// <summary>The mean of each zone device over the steps of the window; steps from <paramref name="burstFrom"/> carry the burst.</summary>
    private static ZoneWindow Window(long start, long burstFrom)
    {
        var sensors = new SortedDictionary<string, double>(StringComparer.Ordinal);
        var flow = 0.0;
        foreach (var device in ZoneDevices)
        {
            var sum = 0.0;
            var count = 0;
            for (var t = Workload.NextStepMs(start); t < start + WindowMs; t += StepMs)
            {
                var scale = t >= burstFrom ? Burst.Scale(device, TimeSpan.FromMilliseconds(t - burstFrom)) : 1.0;
                sum += Workload.TrueValue(device, t, scale);
                count++;
            }
            if (KindOf(device) == "flow")
            {
                flow = sum / count;
            }
            else
            {
                sensors[device.DeviceId] = sum / count;
            }
        }
        return new ZoneWindow(sensors.Values.Average(), flow, sensors);
    }

    /// <summary>The two branches of PRESSURE_DROP as the job's AnomalyRule and ZoneMetrics compute them.</summary>
    private static Verdict Evaluate(ZoneWindow window, IReadOnlyList<ZoneWindow> baseline)
    {
        var baselineMean = baseline.Average(w => w.ZoneMean);
        var baselineFlow = baseline.Average(w => w.Flow);
        var dropPct = (baselineMean - window.ZoneMean) / baselineMean * 100;
        var flowRisePct = (window.Flow - baselineFlow) / baselineFlow * 100;
        var sensorsDropped = window.Sensors.Count(s =>
        {
            var own = baseline.Average(w => w.Sensors[s.Key]);
            return (own - s.Value) / own * 100 >= Rule["sensorDropPct"];
        });
        var pressure = dropPct >= Rule["dropPct"] && sensorsDropped >= Rule["minSensorsDropped"];
        return new Verdict(pressure, flowRisePct >= Rule["flowRisePct"], dropPct, flowRisePct);
    }

    /// <summary>The median as the job's ZoneMetrics takes it: the mean of the two middle values for an even count.</summary>
    private static double Median(IEnumerable<double> source)
    {
        var values = source.Order().ToList();
        var mid = values.Count / 2;
        return values.Count % 2 == 1 ? values[mid] : (values[mid - 1] + values[mid]) / 2;
    }

    private static string KindOf(DeviceRow device) => RegistryBuilder.Types.Single(t => t.TypeId == device.TypeId).Kind;

    private static Dictionary<string, double> ReadRule(string path)
    {
        const string prefix = "water.rule.";
        var rule = new Dictionary<string, double>(StringComparer.Ordinal);
        foreach (var line in System.IO.File.ReadLines(path))
        {
            var text = line.Trim();
            if (!text.StartsWith(prefix, StringComparison.Ordinal) || text.IndexOf('=') is var eq && eq < 0)
            {
                continue;
            }
            rule[text[prefix.Length..eq]] = double.Parse(text[(eq + 1)..], CultureInfo.InvariantCulture);
        }
        return rule;
    }
}
