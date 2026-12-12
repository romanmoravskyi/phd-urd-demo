using System.Text.Json;
using Demo.Web.Live;
using Microsoft.Extensions.Options;

namespace Demo.Web.SystemView;

/// <summary>The levels of the stream and of the zones under watch, from the zone level log (contract 8).</summary>
public static class LevelsEndpoints
{
    public const int DefaultMaxDetailed = 5;
    public const int DefaultJournalLimit = 50;

    public static void Map(WebApplication app)
    {
        var g = app.MapGroup("/api/levels");

        // {ceiling, streamLevel, maxDetailed, zones}: the zones under watch; every other zone is at the stream level
        g.MapGet("/zones", (ZoneLevelLog log, IOptions<DemoOptions> options) => Results.Ok(new
        {
            ceiling = log.Ceiling,
            streamLevel = log.StreamLevel,
            maxDetailed = MaxDetailed(options.Value),
            zones = log.Zones
        }));

        // the records of the topic, newest first
        g.MapGet("/journal", (int? limit, ZoneLevelLog log) =>
            Results.Ok(log.Journal(Math.Clamp(limit ?? DefaultJournalLimit, 1, ZoneLevelLog.Capacity))));
    }

    /// <summary>zones.maxDetailed of the level settings file (contract 9.2); 5 when the file or the field is not there.</summary>
    public static int MaxDetailed(DemoOptions options)
    {
        try
        {
            var path = options.ResolvePath(options.LevelSettingsFile);
            if (File.Exists(path))
            {
                using var doc = JsonDocument.Parse(File.ReadAllText(path));
                if (doc.RootElement.ValueKind == JsonValueKind.Object
                    && doc.RootElement.TryGetProperty("zones", out var zones) && zones.ValueKind == JsonValueKind.Object
                    && zones.TryGetProperty("maxDetailed", out var n) && n.ValueKind == JsonValueKind.Number && n.TryGetInt32(out var v) && v is >= 1 and <= 60)
                {
                    return v;
                }
            }
        }
        catch (Exception ex) when (ex is IOException or JsonException or UnauthorizedAccessException)
        {
            // the file is the operator's: a half-written one shows the default
        }
        return DefaultMaxDetailed;
    }
}
