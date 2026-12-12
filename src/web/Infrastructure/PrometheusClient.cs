using System.Globalization;
using System.Text.Json;

namespace Demo.Web.Infrastructure;

public interface IPrometheusClient
{
    /// <summary>Instant query that returns one scalar sample; null when the series is absent or Prometheus is unreachable.</summary>
    Task<double?> QueryScalarAsync(string query, CancellationToken ct);
    /// <summary>
    /// Range query of one series: the samples between two times (epoch milliseconds) at a step in
    /// seconds, oldest first; empty when the series is absent; null when Prometheus is unreachable.
    /// </summary>
    Task<IReadOnlyList<(long At, double Value)>?> QueryRangeAsync(string query, long fromMs, long toMs, int stepSeconds, CancellationToken ct);
    Task<bool> PingAsync(CancellationToken ct);
}

public sealed class PrometheusClient(HttpClient http) : IPrometheusClient
{
    public async Task<double?> QueryScalarAsync(string query, CancellationToken ct)
    {
        try
        {
            using var res = await http.GetAsync($"/api/v1/query?query={Uri.EscapeDataString(query)}", ct);
            if (!res.IsSuccessStatusCode)
            {
                return null;
            }
            using var doc = JsonDocument.Parse(await res.Content.ReadAsStringAsync(ct));
            var data = doc.RootElement.GetProperty("data");
            var result = data.GetProperty("result");
            if (result.GetArrayLength() == 0)
            {
                return null;
            }
            var value = result[0].GetProperty("value")[1].GetString();
            return double.TryParse(value, NumberStyles.Float, CultureInfo.InvariantCulture, out var d) ? d : null;
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or JsonException or KeyNotFoundException)
        {
            return null;
        }
    }

    public async Task<IReadOnlyList<(long At, double Value)>?> QueryRangeAsync(string query, long fromMs, long toMs, int stepSeconds, CancellationToken ct)
    {
        var inv = CultureInfo.InvariantCulture;
        var url = $"/api/v1/query_range?query={Uri.EscapeDataString(query)}"
            + $"&start={(fromMs / 1000.0).ToString("0.###", inv)}&end={(toMs / 1000.0).ToString("0.###", inv)}&step={stepSeconds.ToString(inv)}";
        try
        {
            using var res = await http.GetAsync(url, ct);
            if (!res.IsSuccessStatusCode)
            {
                return null;
            }
            using var doc = JsonDocument.Parse(await res.Content.ReadAsStringAsync(ct));
            return ParseRange(doc.RootElement);
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or JsonException or KeyNotFoundException or InvalidOperationException)
        {
            return null;
        }
    }

    /// <summary>The first series of a matrix response as (epoch milliseconds, value) pairs.</summary>
    internal static IReadOnlyList<(long At, double Value)> ParseRange(JsonElement root)
    {
        var list = new List<(long, double)>();
        var result = root.GetProperty("data").GetProperty("result");
        if (result.GetArrayLength() == 0)
        {
            return list;
        }
        foreach (var pair in result[0].GetProperty("values").EnumerateArray())
        {
            var at = (long)Math.Round(pair[0].GetDouble() * 1000);
            // "NaN" and infinities parse as doubles but name no level (NaN would read as NONE); they count as a gap
            if (double.TryParse(pair[1].GetString(), NumberStyles.Float, CultureInfo.InvariantCulture, out var v) && double.IsFinite(v))
            {
                list.Add((at, v));
            }
        }
        return list;
    }

    public async Task<bool> PingAsync(CancellationToken ct)
    {
        try
        {
            using var res = await http.GetAsync("/-/ready", ct);
            return res.IsSuccessStatusCode;
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException)
        {
            return false;
        }
    }
}
