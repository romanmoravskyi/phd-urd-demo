using System.Text.Json;

namespace Demo.Web.Live;

/// <summary>
/// A record of the topic output.zone-level (contract 3.3); the C# side of the Java record. Kind is START, CEILING or ZONE;
/// the codes are the level codes (DETAILED, CONTEXT, SUMMARY, NONE) and the reasons of contract 5.4.
/// </summary>
public sealed record ZoneLevelChange(
    string RunId,
    long ChangeSeq,
    long At,
    string Kind,
    string? ZoneId,
    string From,
    string To,
    string Reason,
    string Ceiling,
    int? EpisodeSeq,
    string? EpisodeKey,
    string? IncidentId,
    string? CloseReason);

/// <summary>A zone under watch: its level now, its open episode, why it waits (CEILING or LIMIT) and since when.</summary>
public sealed record ZoneEntry(string ZoneId, string Level, int? EpisodeSeq, string? EpisodeKey, string? IncidentId, long Since, string? Deferred);

/// <summary>
/// The levels of the zones and their journal, built in memory from the records of output.zone-level. A START
/// starts the picture over (the old history does not come back). A zone has an entry from its first record until a
/// release (CLEAN_WINDOWS or MANUAL_CLOSE); a zone without an entry, released or never seen, is at the stream level,
/// which is lower(ceiling, CONTEXT), by the ceiling in force now, not by the level of its last record.
/// </summary>
public sealed class ZoneLevelLog
{
    public const int Capacity = 1000;

    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    private static readonly string[] Order = [Levels.None, Levels.Summary, Levels.Context, Levels.Detailed];

    private readonly object _lock = new();
    private readonly Dictionary<string, ZoneEntry> _zones = new(StringComparer.Ordinal);
    private readonly List<ZoneLevelChange> _journal = [];
    private string? _ceiling;
    private readonly Dictionary<int, long> _next = [];

    /// <summary>The ceiling after the last record; null before the first one.</summary>
    public string? Ceiling
    {
        get { lock (_lock) { return _ceiling; } }
    }

    /// <summary>The level of the stream: the ceiling, but never above CONTEXT (DETAILED is a level of a zone only); null before the first record.</summary>
    public string? StreamLevel
    {
        get { lock (_lock) { return StreamOf(_ceiling); } }
    }

    /// <summary>The zones under watch, by zone number.</summary>
    public IReadOnlyList<ZoneEntry> Zones
    {
        get { lock (_lock) { return [.. _zones.Values.OrderBy(z => z.ZoneId, StringComparer.Ordinal)]; } }
    }

    /// <summary>The level of a zone: its entry, else the stream level.</summary>
    public string? LevelOf(string zoneId)
    {
        lock (_lock)
        {
            return _zones.TryGetValue(zoneId, out var z) ? z.Level : StreamOf(_ceiling);
        }
    }

    /// <summary>The newest records first, at most <paramref name="limit"/>.</summary>
    public IReadOnlyList<ZoneLevelChange> Journal(int limit)
    {
        lock (_lock)
        {
            return [.. Enumerable.Reverse(_journal).Take(Math.Max(0, limit))];
        }
    }

    public void Clear()
    {
        lock (_lock)
        {
            _zones.Clear();
            _journal.Clear();
            _ceiling = null;
            _next.Clear();
        }
    }

    /// <summary>
    /// Notes the offset of a record (or of the end of a partition) and says whether the topic was recreated: the offset
    /// is below the next one expected from what was read before. A reset run as a script recreates the topic under the
    /// running consumer; the levels and the journal are cleared then.
    /// </summary>
    public bool NoteOffset(int partition, long offset, bool endOfPartition)
    {
        if (offset < 0)
        {
            return false;
        }
        lock (_lock)
        {
            var recreated = _next.TryGetValue(partition, out var next) && offset < next;
            if (recreated)
            {
                _zones.Clear();
                _journal.Clear();
                _ceiling = null;
                _next.Clear();
            }
            _next[partition] = endOfPartition ? offset : offset + 1;
            return recreated;
        }
    }

    /// <summary>Reads one message of the topic; null for text that is not a record of contract 3.3.</summary>
    public static ZoneLevelChange? Parse(string json)
    {
        try
        {
            var c = JsonSerializer.Deserialize<ZoneLevelChange>(json, Json);
            return c is { Kind: "START" or "CEILING" or "ZONE", From: not null, To: not null, Reason: not null, Ceiling: not null } ? c : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    /// <summary>Reads one message and applies it; the change, or null when it was not a record.</summary>
    public ZoneLevelChange? TryApply(string json)
    {
        var c = Parse(json);
        if (c is not null)
        {
            Apply(c);
        }
        return c;
    }

    public void Apply(ZoneLevelChange c)
    {
        lock (_lock)
        {
            if (c.Kind == "START")
            {
                _zones.Clear();
                _journal.Clear();
            }
            _ceiling = c.Ceiling;
            if (c.Kind == "ZONE" && !string.IsNullOrEmpty(c.ZoneId))
            {
                ApplyZone(c, c.ZoneId);
            }
            _journal.Add(c);
            if (_journal.Count > Capacity)
            {
                _journal.RemoveRange(0, _journal.Count - Capacity);
            }
        }
    }

    private void ApplyZone(ZoneLevelChange c, string zoneId)
    {
        if (c.Reason is "CLEAN_WINDOWS" or "MANUAL_CLOSE")
        {
            _zones.Remove(zoneId);
            return;
        }
        _zones.TryGetValue(zoneId, out var was);
        var deferred = c.Reason switch
        {
            "DEFERRED_CEILING" => "CEILING",
            "DEFERRED_LIMIT" => "LIMIT",
            // a zone that got its slot back still waits until the raise record comes
            _ => c.To == Levels.Detailed ? null : was?.Deferred
        };
        var episodeSeq = c.EpisodeSeq is > 0 && c.To == Levels.Detailed ? c.EpisodeSeq : null;
        var episodeKey = episodeSeq is null ? null : c.EpisodeKey;
        var changed = was is null || was.Level != c.To || was.Deferred != deferred || was.EpisodeSeq != episodeSeq;
        _zones[zoneId] = new ZoneEntry(zoneId, c.To, episodeSeq, episodeKey, c.IncidentId ?? was?.IncidentId, changed ? c.At : was!.Since, deferred);
    }

    private static string? StreamOf(string? ceiling)
    {
        var rank = ceiling is null ? -1 : Array.IndexOf(Order, ceiling);
        return rank < 0 ? ceiling : Order[Math.Min(rank, Array.IndexOf(Order, Levels.Context))];
    }
}
