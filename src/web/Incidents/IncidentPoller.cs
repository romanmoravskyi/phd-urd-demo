using System.Text.Json;
using Demo.Web.Infrastructure;
using Demo.Web.Live;
using Microsoft.Extensions.Options;

namespace Demo.Web.Incidents;

/// <summary>
/// Looks at water-incidents every <see cref="DemoOptions.PollSeconds"/> (5 s) and publishes one "incidents" event
/// when a document is new or its updatedAt changed (or one is gone), so the pages re-read. A store that does not
/// answer leaves the last picture as it was.
/// </summary>
public sealed class IncidentPoller(IncidentStore store, EventHub hub, IOptions<DemoOptions> options, ILogger<IncidentPoller> log) : BackgroundService
{
    private Dictionary<string, long> _seen = [];

    /// <summary>The incidents of the last look (open and closed); the nav badge counts the new ones against it.</summary>
    public int Count => _seen.Count;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var every = TimeSpan.FromSeconds(Math.Max(1, options.Value.PollSeconds));
        while (!stoppingToken.IsCancellationRequested)
        {
            await PollOnceAsync(stoppingToken);
            try
            {
                await Task.Delay(every, stoppingToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    /// <summary>One look; true when it published an event.</summary>
    public async Task<bool> PollOnceAsync(CancellationToken ct)
    {
        IReadOnlyList<JsonElement> docs;
        try
        {
            docs = await store.ListAsync(null, null, null, IncidentStore.MaxLimit, ct);
        }
        catch (Exception ex) when (ex is HttpRequestException or JsonException || (ex is TaskCanceledException && !ct.IsCancellationRequested))
        {
            log.LogDebug("incidents not read: {Message}", ex.Message);
            return false;
        }
        var now = new Dictionary<string, long>(StringComparer.Ordinal);
        foreach (var d in docs)
        {
            if (IncidentStore.Str(d, "incidentId") is { } id)
            {
                now[id] = IncidentStore.Long(d, "updatedAt") ?? 0;
            }
        }
        var changed = now.Count != _seen.Count || now.Any(kv => !_seen.TryGetValue(kv.Key, out var was) || was != kv.Value);
        _seen = now;
        if (changed)
        {
            hub.Publish("incidents", new { count = now.Count });
        }
        return changed;
    }
}
