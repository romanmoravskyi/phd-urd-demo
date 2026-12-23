using System.Text.Json;

namespace Demo.Web.Incidents;

/// <summary>The pressure sensor a SENSOR_DEVIATION incident is about and its signed deviation from the median of the zone, in percent.</summary>
public sealed record DeviatingSensor(string DeviceId, double Pct)
{
    /// <summary>
    /// The sensor furthest from the median in a window result (zone-windows.aggregated), by the measure of the job's rule
    /// (ZoneMetrics): the pressure sensors with an average, the middle value or the mean of the two middle ones. Null when
    /// no single sensor stands out: fewer than three sensors, a tie, no deviation at all.
    /// </summary>
    public static DeviatingSensor? Of(JsonElement window)
    {
        if (window.ValueKind != JsonValueKind.Object || !window.TryGetProperty("devices", out var devices) || devices.ValueKind != JsonValueKind.Array)
        {
            return null;
        }
        var sensors = new List<(string Id, double Avg)>();
        foreach (var d in devices.EnumerateArray())
        {
            if (IncidentStore.Str(d, "kind") == "pressure" && IncidentStore.Str(d, "deviceId") is { } id
                && d.TryGetProperty("avg", out var avg) && avg.ValueKind == JsonValueKind.Number)
            {
                sensors.Add((id, avg.GetDouble()));
            }
        }
        if (sensors.Count < 3)
        {
            return null;
        }
        var values = sensors.Select(s => s.Avg).Order().ToList();
        var mid = values.Count / 2;
        var median = values.Count % 2 == 1 ? values[mid] : (values[mid - 1] + values[mid]) / 2;
        if (median == 0)
        {
            return null;
        }
        var ranked = sensors.Select(s => new DeviatingSensor(s.Id, (s.Avg - median) / median * 100)).OrderByDescending(s => Math.Abs(s.Pct)).ToList();
        return Math.Abs(ranked[0].Pct) > Math.Abs(ranked[1].Pct) ? ranked[0] : null;
    }
}
