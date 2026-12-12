using Demo.Contracts;

namespace PhD.ProvAging.LoadDriver.Water;

/// <summary>
/// The effects of a scenario at a time from its start: a pure function of the events, the device and the elapsed
/// time, with no clock and no Kafka. The result is the factor for <see cref="WaterWorkload.TrueValue"/>.
/// A burst lowers the pressure of the physical section by its drop, the rest of the zone's pressure sensors by a
/// fixed per-device share between the min and max drop, and raises the zone's flow, until its <c>burst-fixed</c>.
/// A sensor fault shifts one device until its <c>sensor-replaced</c>. The physical section comes from the device
/// number (1-2, 3-4, 5-6), not from the registry row, so a wrongly mapped device falls with its real section.
/// </summary>
public sealed class ScenarioEngine
{
    private readonly IReadOnlyList<ScenarioEvent> _events;
    private readonly int _seed;

    public ScenarioEngine(ScenarioDefinition scenario, int seed)
    {
        _events = scenario.Events;
        _seed = seed;
    }

    /// <summary>The factor of the device's true value at <paramref name="elapsed"/> from t0 (1 = no effect).</summary>
    public double Scale(DeviceRow device, TimeSpan elapsed)
    {
        var bursts = new Dictionary<string, ScenarioEvent>();
        var faults = new Dictionary<string, ScenarioEvent>();
        foreach (var e in _events)
        {
            if (e.At > elapsed)
            {
                break;
            }
            switch (e.Type)
            {
                case ScenarioFile.Burst:
                    bursts[e.Zone!] = e;
                    break;
                case ScenarioFile.BurstFixed:
                    bursts.Remove(e.Zone!);
                    break;
                case ScenarioFile.SensorFault:
                    faults[e.Device!] = e;
                    break;
                case ScenarioFile.SensorReplaced:
                    faults.Remove(e.Device!);
                    break;
            }
        }
        var scale = 1.0;
        if (bursts.TryGetValue(device.ZoneId, out var burst))
        {
            scale *= BurstScale(burst, device);
        }
        if (faults.TryGetValue(device.DeviceId, out var fault))
        {
            scale *= 1 + fault.ShiftPercent / 100;
        }
        return scale;
    }

    /// <summary>The zone numbers whose effects are active at a time (for the scenario state, not for values).</summary>
    public IReadOnlyList<string> ActiveZones(TimeSpan elapsed)
    {
        var zones = new SortedSet<string>(StringComparer.Ordinal);
        foreach (var e in _events)
        {
            if (e.At > elapsed)
            {
                break;
            }
            var zone = e.Zone ?? ZoneOf(e.Device!);
            if (e.Type is ScenarioFile.Burst or ScenarioFile.SensorFault)
            {
                zones.Add(zone);
            }
            else
            {
                zones.Remove(zone);
            }
        }
        return [.. zones];
    }

    /// <summary>The physical section number 1 to 3 of a device from its number, or 0 for the zone inlet and flow.</summary>
    public static int PhysicalSection(string deviceId)
    {
        var parts = deviceId.Split('-');
        return parts.Length == 3 && parts[0] == "P" && int.TryParse(parts[2], out var n) && n is >= 1 and <= 6
            ? (n + 1) / 2
            : 0;
    }

    private double BurstScale(ScenarioEvent burst, DeviceRow device)
    {
        var parts = device.DeviceId.Split('-');
        if (parts[0] == "F")
        {
            return 1 + burst.FlowRisePercent / 100;
        }
        var burstSection = int.Parse(burst.Section!.Split('-')[1], System.Globalization.CultureInfo.InvariantCulture);
        var drop = PhysicalSection(device.DeviceId) == burstSection
            ? burst.SectionDropPercent
            : burst.ZoneDropMinPercent + (burst.ZoneDropMaxPercent - burst.ZoneDropMinPercent) * Share(device.DeviceId);
        return 1 - drop / 100;
    }

    /// <summary>A fixed share in [0, 1) per device and seed.</summary>
    private double Share(string deviceId)
    {
        var h = 14695981039346656037UL;
        foreach (var c in deviceId)
        {
            h = (h ^ c) * 1099511628211UL;
        }
        h ^= (ulong)_seed * 0x9E3779B97F4A7C15UL;
        h ^= h >> 30;
        h *= 0xBF58476D1CE4E5B9UL;
        h ^= h >> 27;
        h *= 0x94D049BB133111EBUL;
        h ^= h >> 31;
        return (h >> 11) * (1.0 / (1UL << 53));
    }

    private static string ZoneOf(string deviceId) => deviceId.Split('-')[1];
}
