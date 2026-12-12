using System.Globalization;
using System.Text.Json;
using Demo.Web.Infrastructure;
using Microsoft.Extensions.Options;

namespace Demo.Web.Incidents;

/// <summary>The states of an incident document (contract 7.7), as the sealing step writes them.</summary>
public static class IncidentStatuses
{
    public const string Open = "OPEN";
    public const string Closed = "CLOSED";
}

/// <summary>The reasons a dispatcher gives when closing an incident by hand (contract 5.3).</summary>
public static class IncidentCloseReasons
{
    public const string Burst = "BURST";
    public const string SensorFault = "SENSOR_FAULT";
    public const string Comms = "COMMS";
    public static readonly string[] All = [Burst, SensorFault, Comms];
}

/// <summary>
/// Reads the incident documents of water-incidents (contract 7.7), written by the sealing step of the job.
/// The web app never writes there: a closing goes out as a message and the screen changes when the document does.
/// </summary>
public sealed class IncidentStore(IOpenSearchClient os, IOptions<DemoOptions> options)
{
    public const int DefaultLimit = 200;
    public const int MaxLimit = 1000;

    private readonly DemoOptions _o = options.Value;

    /// <summary>The incident documents, open ones first, then newest first; filtered by zone, status and district (documents 7.7 fields).</summary>
    public async Task<IReadOnlyList<JsonElement>> ListAsync(string? zone, string? status, string? district, int? limit, CancellationToken ct)
    {
        var filters = new List<object>();
        AddTerm(filters, "zoneId", zone);
        AddTerm(filters, "status", status?.ToUpperInvariant());
        AddTerm(filters, "districtId", district);
        object query = filters.Count == 0 ? new { match_all = new { } } : new { @bool = new { filter = filters } };
        var size = Math.Clamp(limit ?? DefaultLimit, 1, MaxLimit);
        var result = await os.SearchAsync(_o.IncidentsIndex, new { size, query, sort = new object[] { new { status = "desc" }, new { openedAt = "desc" } } }, ct);
        if (result is null)
        {
            return [];
        }
        return result.Hits.Select(h => h.Source)
            .OrderBy(d => Str(d, "status") == IncidentStatuses.Open ? 0 : 1)
            .ThenByDescending(d => Long(d, "openedAt") ?? 0)
            .ToList();
    }

    /// <summary>One incident by its id; null when there is none (or no index yet).</summary>
    public async Task<JsonElement?> GetAsync(string incidentId, CancellationToken ct)
    {
        var result = await os.SearchAsync(_o.IncidentsIndex, new { size = 1, query = new { term = new { incidentId } } }, ct);
        return result is { Hits.Count: > 0 } ? result.Hits[0].Source : null;
    }

    public static string? Str(JsonElement e, string name) =>
        e.ValueKind == JsonValueKind.Object && e.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;

    public static long? Long(JsonElement e, string name)
    {
        if (e.ValueKind != JsonValueKind.Object || !e.TryGetProperty(name, out var v))
        {
            return null;
        }
        return v.ValueKind switch
        {
            JsonValueKind.Number => v.TryGetInt64(out var l) ? l : (long)v.GetDouble(),
            JsonValueKind.String => long.TryParse(v.GetString(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var l) ? l : null,
            _ => null
        };
    }

    private static void AddTerm(List<object> filters, string field, string? value)
    {
        if (!string.IsNullOrWhiteSpace(value))
        {
            filters.Add(new { term = new Dictionary<string, string> { [field] = value.Trim() } });
        }
    }
}
