using System.Text.Json;
using Demo.Web.Incidents;
using Demo.Web.Infrastructure;
using Microsoft.Extensions.Options;

namespace Demo.Web.Devices;

/// <summary>One row of the device list (contract 8): the latest registry version of a device and its last reading.</summary>
public sealed record DeviceItem(
    string DeviceId,
    string? TypeId,
    IReadOnlyList<string> Kinds,
    string? DistrictId,
    string? ZoneId,
    string? SectionId,
    int? Version,
    double? LastValue,
    long? LastAt);

public sealed record DevicePage(long Total, IReadOnlyList<DeviceItem> Items);

public sealed record DevicePlaces(IReadOnlyList<string> Districts, IReadOnlyList<string> Zones);

/// <summary>
/// Reads the device registry (index device-registry, one document per device and version, contract 3.1 and 6.1) and
/// keeps the latest version of every device. The registry is a few hundred devices, so filters and pages are applied here.
/// </summary>
public sealed class DeviceRegistry(IOpenSearchClient os, ZoneWindows windows, IOptions<DemoOptions> options)
{
    public const int DefaultPageSize = 50;
    public const int MaxPageSize = 1000;
    private const int ReadLimit = 10000;

    private readonly DemoOptions _o = options.Value;

    /// <summary>The devices that match the filters, ordered by id; <paramref name="page"/> counts from 0.</summary>
    public async Task<DevicePage> QueryAsync(string? q, string? district, string? zone, string? type, int page, int size, CancellationToken ct)
    {
        var latest = await LatestAsync(ct);
        var rows = latest.Where(d => Matches(d, q, district, zone, type)).Select(d => d.Item).OrderBy(d => d.DeviceId, StringComparer.Ordinal).ToList();
        var pageSize = Math.Clamp(size, 1, MaxPageSize);
        var slice = rows.Skip(Math.Max(0, page) * pageSize).Take(pageSize).ToList();
        var readings = await windows.LastReadingsAsync(slice.Where(d => d.ZoneId is not null).Select(d => d.ZoneId!), ct);
        var items = slice.Select(d => readings.TryGetValue(d.DeviceId, out var r) ? d with { LastValue = r.Value, LastAt = r.At } : d).ToList();
        return new DevicePage(rows.Count, items);
    }

    /// <summary>The districts and zones the registry names, for the filters.</summary>
    public async Task<DevicePlaces> PlacesAsync(CancellationToken ct)
    {
        var latest = await LatestAsync(ct);
        return new DevicePlaces(Distinct(latest.Select(d => d.Item.DistrictId)), Distinct(latest.Select(d => d.Item.ZoneId)));
    }

    /// <summary>How many devices the registry holds (latest versions).</summary>
    public async Task<int> CountAsync(CancellationToken ct) => (await LatestAsync(ct)).Count;

    private async Task<IReadOnlyList<(DeviceItem Item, string? Serial)>> LatestAsync(CancellationToken ct)
    {
        var found = await os.SearchAsync(_o.DeviceRegistryIndex, new { size = ReadLimit, query = new { match_all = new { } } }, ct);
        var best = new Dictionary<string, (int Version, DeviceItem Item, string? Serial)>(StringComparer.Ordinal);
        foreach (var h in found?.Hits ?? [])
        {
            var d = h.Source;
            if (IncidentStore.Str(d, "deviceId") is not { } id)
            {
                continue;
            }
            var version = (int)(IncidentStore.Long(d, "version") ?? 0);
            if (best.TryGetValue(id, out var have) && have.Version >= version)
            {
                continue;
            }
            best[id] = (version, new DeviceItem(id, IncidentStore.Str(d, "typeId"), Kinds(d), IncidentStore.Str(d, "districtId"),
                IncidentStore.Str(d, "zoneId"), IncidentStore.Str(d, "sectionId"), version, null, null), IncidentStore.Str(d, "serialNumber"));
        }
        return best.Values.Select(v => (v.Item, v.Serial)).ToList();
    }

    private static bool Matches((DeviceItem Item, string? Serial) row, string? q, string? district, string? zone, string? type)
    {
        var d = row.Item;
        if (!string.IsNullOrWhiteSpace(district) && d.DistrictId != district)
        {
            return false;
        }
        if (!string.IsNullOrWhiteSpace(zone) && d.ZoneId != zone)
        {
            return false;
        }
        if (!string.IsNullOrWhiteSpace(type) && d.TypeId != type)
        {
            return false;
        }
        if (string.IsNullOrWhiteSpace(q))
        {
            return true;
        }
        var needle = q.Trim();
        return d.DeviceId.Contains(needle, StringComparison.OrdinalIgnoreCase)
            || row.Serial?.Contains(needle, StringComparison.OrdinalIgnoreCase) == true;
    }

    private static List<string> Kinds(JsonElement d) =>
        d.TryGetProperty("measurements", out var m) && m.ValueKind == JsonValueKind.Array
            ? m.EnumerateArray().Select(x => IncidentStore.Str(x, "kind")).Where(k => k is not null).Select(k => k!).Distinct(StringComparer.Ordinal).ToList()
            : [];

    private static List<string> Distinct(IEnumerable<string?> values) =>
        values.Where(v => !string.IsNullOrEmpty(v)).Select(v => v!).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToList();
}
