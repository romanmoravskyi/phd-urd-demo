using Demo.Contracts;
using PhD.ProvAging.LoadDriver.AvroModels;

namespace PhD.ProvAging.LoadDriver.Water;

/// <summary>The <c>generator</c> block of the scenario file (contract 9.3).</summary>
public sealed record GeneratorSettings(
    int StepSeconds = 2,
    int PhaseSeconds = 1,
    int Seed = WaterOptions.DefaultSeed,
    double StartHour = 10,
    double NominalBar = 4.0,
    double DiurnalAmplitudeBar = 0.25,
    double NoiseBar = 0.02,
    double NominalFlow = 120,
    double FlowAmplitude = 0.12);

/// <summary>
/// Readings of the water network devices: one SenML pack per device and step, one record per pack (contract 3.6;
/// the source quality field q belongs to stage 2). Pressure = NominalBar - DiurnalAmplitudeBar * s + a fixed device
/// shift of +-0.05 bar + noise; flow = NominalFlow * (1 + FlowAmplitude * s) + 1 % noise. The raw value is
/// (true value - calibration offset) / factor, so raw * factor + offset gives the true value back.
/// </summary>
public sealed class WaterWorkload
{
    public const double DeviceShiftBar = 0.05;
    public const double FlowNoiseFraction = 0.01;

    private readonly IReadOnlyDictionary<string, DeviceTypeRow> _types;
    private readonly bool _noise;

    public WaterWorkload(
        IReadOnlyList<DeviceRow> devices,
        IReadOnlyList<DeviceTypeRow> types,
        GeneratorSettings settings,
        long originMs,
        bool noise = true)
    {
        Devices = devices;
        Settings = settings;
        OriginMs = originMs;
        _noise = noise;
        _types = types.ToDictionary(t => t.TypeId);
    }

    public IReadOnlyList<DeviceRow> Devices { get; }

    public GeneratorSettings Settings { get; }

    /// <summary>The stream start: simulated hour <see cref="GeneratorSettings.StartHour"/> is here.</summary>
    public long OriginMs { get; }

    /// <summary>The first step time at or after <paramref name="nowMs"/>: PhaseSeconds + k * StepSeconds of the epoch.</summary>
    public long NextStepMs(long nowMs)
    {
        var stepMs = Settings.StepSeconds * 1000L;
        var phaseMs = Settings.PhaseSeconds * 1000L;
        var k = (long)Math.Ceiling((nowMs - phaseMs) / (double)stepMs);
        return phaseMs + k * stepMs;
    }

    /// <summary>Simulated hour of the day, 0 to 24, at a real time.</summary>
    public double SimulatedHour(long timeMs)
    {
        var hour = Settings.StartHour + (timeMs - OriginMs) / (double)DiurnalCurve.SimulatedHourMs;
        return ((hour % 24) + 24) % 24;
    }

    /// <summary>
    /// The true value of a device in its converted unit (bar or m3/h) at a time. <paramref name="scale"/> is the
    /// effect of an incident on the value (1 = none), applied before the noise.
    /// </summary>
    public double TrueValue(DeviceRow device, long timeMs, double scale = 1.0)
    {
        var type = TypeOf(device);
        var s = DiurnalCurve.Demand(SimulatedHour(timeMs));
        if (type.Kind == "flow")
        {
            var flow = Settings.NominalFlow * (1 + Settings.FlowAmplitude * s) * scale;
            return _noise ? flow * (1 + FlowNoiseFraction * Noise(device, timeMs, 1)) : flow;
        }
        var pressure = (Settings.NominalBar - Settings.DiurnalAmplitudeBar * s + DeviceShift(device)) * scale;
        return _noise ? pressure + Settings.NoiseBar * Noise(device, timeMs, 1) : pressure;
    }

    /// <summary>The raw value on the wire for a true value: (true - offset) / factor.</summary>
    public double RawValue(DeviceRow device, double trueValue) =>
        (trueValue - device.CalibrationOffset) / TypeOf(device).Factor;

    /// <summary>One pack of a device at a step time (a whole second, on the phase).</summary>
    public SenMLPack BuildPack(DeviceRow device, long stepMs, double scale = 1.0)
    {
        var type = TypeOf(device);
        return new SenMLPack
        {
            meterId = device.DeviceId,
            packTimestamp = stepMs,
            records =
            [
                new SenMLRecord
                {
                    bn = device.DeviceId + "/",
                    bt = stepMs / 1000,
                    bver = 10,
                    n = type.Kind,
                    u = type.RawUnit,
                    v = RawValue(device, TrueValue(device, stepMs, scale)),
                    t = 0.0
                }
            ]
        };
    }

    /// <summary>A pack of every device at a step time.</summary>
    public IEnumerable<SenMLPack> BuildStep(long stepMs)
    {
        foreach (var device in Devices)
        {
            yield return BuildPack(device, stepMs);
        }
    }

    private DeviceTypeRow TypeOf(DeviceRow device) =>
        _types.TryGetValue(device.TypeId, out var type)
            ? type
            : throw new ArgumentException($"Unknown device type '{device.TypeId}' of {device.DeviceId}.");

    /// <summary>A fixed pressure shift of the device in [-0.05, 0.05] bar; flow meters have none.</summary>
    private double DeviceShift(DeviceRow device) =>
        (Uniform(device, 0, 0) * 2 - 1) * DeviceShiftBar;

    /// <summary>A standard normal value, the same for the same seed, device and time.</summary>
    private double Noise(DeviceRow device, long timeMs, int stream)
    {
        var u1 = Math.Max(Uniform(device, timeMs, 2 * stream), 1e-12);
        var u2 = Uniform(device, timeMs, 2 * stream + 1);
        return Math.Sqrt(-2 * Math.Log(u1)) * Math.Cos(2 * Math.PI * u2);
    }

    private double Uniform(DeviceRow device, long timeMs, int salt)
    {
        var h = 14695981039346656037UL;
        foreach (var c in device.DeviceId)
        {
            h = (h ^ c) * 1099511628211UL;
        }
        h = SplitMix(h ^ (ulong)Settings.Seed);
        h = SplitMix(h ^ (ulong)timeMs);
        h = SplitMix(h ^ (ulong)salt);
        return (h >> 11) * (1.0 / (1UL << 53));
    }

    private static ulong SplitMix(ulong x)
    {
        x += 0x9E3779B97F4A7C15UL;
        x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9UL;
        x = (x ^ (x >> 27)) * 0x94D049BB133111EBUL;
        return x ^ (x >> 31);
    }
}
