using System.Net;
using System.Text;
using System.Text.Json;

namespace Demo.Web.Infrastructure;

public interface IToxiproxyClient
{
    /// <summary>Adds (or replaces) the downstream latency toxic on the sink proxy.</summary>
    Task SetLatencyAsync(string proxy, string toxic, int latencyMs, CancellationToken ct);
    Task RemoveLatencyAsync(string proxy, string toxic, CancellationToken ct);
    /// <summary>Current latency of the named toxic in ms; 0 when absent; null when Toxiproxy is unreachable.</summary>
    Task<int?> GetLatencyAsync(string proxy, string toxic, CancellationToken ct);
}

public sealed class ToxiproxyClient(HttpClient http) : IToxiproxyClient
{
    public async Task SetLatencyAsync(string proxy, string toxic, int latencyMs, CancellationToken ct)
    {
        await RemoveLatencyAsync(proxy, toxic, ct);
        // upstream stream (Flink to OpenSearch), the same toxic deploy/Set-SinkThrottle.ps1 writes
        var body = new { name = toxic, type = "latency", stream = "upstream", toxicity = 1.0, attributes = new { latency = latencyMs, jitter = 0 } };
        using var content = new StringContent(JsonSerializer.Serialize(body), Encoding.UTF8, "application/json");
        using var res = await http.PostAsync($"/proxies/{proxy}/toxics", content, ct);
        res.EnsureSuccessStatusCode();
    }

    public async Task RemoveLatencyAsync(string proxy, string toxic, CancellationToken ct)
    {
        using var res = await http.DeleteAsync($"/proxies/{proxy}/toxics/{toxic}", ct);
        if (res.StatusCode != HttpStatusCode.NotFound)
        {
            res.EnsureSuccessStatusCode();
        }
    }

    public async Task<int?> GetLatencyAsync(string proxy, string toxic, CancellationToken ct)
    {
        try
        {
            using var res = await http.GetAsync($"/proxies/{proxy}/toxics", ct);
            if (!res.IsSuccessStatusCode)
            {
                return null;
            }
            using var doc = JsonDocument.Parse(await res.Content.ReadAsStringAsync(ct));
            foreach (var t in doc.RootElement.EnumerateArray())
            {
                if (t.GetProperty("name").GetString() == toxic && t.TryGetProperty("attributes", out var a) && a.TryGetProperty("latency", out var l))
                {
                    return l.GetInt32();
                }
            }
            return 0;
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or JsonException)
        {
            return null;
        }
    }
}
