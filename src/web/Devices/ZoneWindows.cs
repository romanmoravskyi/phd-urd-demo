using System.Text.Json;
using Demo.Web.Incidents;
using Demo.Web.Infrastructure;
using Microsoft.Extensions.Options;

namespace Demo.Web.Devices;

/// <summary>The latest reading of one device: the window average and the window end (the time shown as «last reading»).</summary>
public sealed record DeviceReading(double? Value, long At);

/// <summary>
/// Reads the window results of zones from zone-windows.aggregated (documents 7.5): the last reading of a device and the
/// run of windows of a zone around an incident.
/// </summary>
public sealed class ZoneWindows(IOpenSearchClient os, IOptions<DemoOptions> options)
{
    public const int WindowLimit = 500;

    private readonly DemoOptions _o = options.Value;

    /// <summary>The results of the zone's windows that start from <paramref name="from"/> to <paramref name="to"/>, oldest first.</summary>
    public async Task<IReadOnlyList<JsonElement>> WindowsAsync(string zoneId, long from, long to, CancellationToken ct)
    {
        var filters = new object[]
        {
            new { term = new Dictionary<string, object> { ["zoneId"] = zoneId } },
            new { range = new Dictionary<string, object> { ["windowStart"] = new { gte = from, lte = to } } }
        };
        var found = await os.SearchAsync(_o.ZoneWindowsIndex, new { size = WindowLimit, query = new { @bool = new { filter = filters } }, sort = new object[] { new { windowStart = "asc" } } }, ct);
        return found?.Hits.Select(h => h.Source).ToList() ?? [];
    }

    /// <summary>The last reading of every device of the given zones, from the newest window of each zone; a device without a window is left out.</summary>
    public async Task<IReadOnlyDictionary<string, DeviceReading>> LastReadingsAsync(IEnumerable<string> zoneIds, CancellationToken ct)
    {
        var result = new Dictionary<string, DeviceReading>(StringComparer.Ordinal);
        foreach (var zone in zoneIds.Distinct(StringComparer.Ordinal))
        {
            var body = new { size = 1, query = new { term = new Dictionary<string, object> { ["zoneId"] = zone } }, sort = new object[] { new { windowEnd = "desc" } } };
            var found = await os.SearchAsync(_o.ZoneWindowsIndex, body, ct);
            if (found is not { Hits.Count: > 0 })
            {
                continue;
            }
            var window = found.Hits[0].Source;
            var at = IncidentStore.Long(window, "windowEnd");
            if (at is null || !window.TryGetProperty("devices", out var devices) || devices.ValueKind != JsonValueKind.Array)
            {
                continue;
            }
            foreach (var d in devices.EnumerateArray())
            {
                if (IncidentStore.Str(d, "deviceId") is { } id)
                {
                    result[id] = new DeviceReading(d.TryGetProperty("avg", out var avg) && avg.ValueKind == JsonValueKind.Number ? avg.GetDouble() : null, at.Value);
                }
            }
        }
        return result;
    }
}
