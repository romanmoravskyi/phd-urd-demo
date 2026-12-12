namespace Demo.Web.Live;

public static class Levels
{
    public const string Detailed = "DETAILED";
    public const string Context = "CONTEXT";
    public const string Summary = "SUMMARY";
    public const string None = "NONE";
    public const string Unknown = "UNKNOWN";

    /// <summary>The provenanceLevelScore gauge: DETAILED=2, SUMMARY=1, NONE=0.</summary>
    public static string FromScore(double? score) => score switch
    {
        null => Unknown,
        >= 1.5 => Detailed,
        >= 0.5 => Summary,
        _ => None
    };
}

/// <summary>
/// The level log: level changes observed by the web app, in memory only,
/// never written to OpenSearch. The level is fixed per window, so an investigation asks for the
/// level at the window start. Times before the first observed change (before a web app restart)
/// are answered from an earlier history read from Prometheus with a range query on the level
/// metric; that history never changes Current or the observed entries.
/// </summary>
public sealed class LevelLog
{
    private readonly object _lock = new();
    private readonly List<(long At, string Level)> _entries = [];
    private readonly List<(long At, string Level)> _history = [];
    private long _historyFrom = long.MaxValue;

    public string Current
    {
        get { lock (_lock) { return _entries.Count == 0 ? Levels.Unknown : _entries[^1].Level; } }
    }

    public IReadOnlyList<(long At, string Level)> Entries
    {
        get { lock (_lock) { return [.. _entries]; } }
    }

    /// <summary>Records a level; returns the previous level when it changed, null otherwise.</summary>
    public string? Record(string level, long at)
    {
        lock (_lock)
        {
            if (_entries.Count > 0 && _entries[^1].Level == level)
            {
                return null;
            }
            var previous = _entries.Count == 0 ? null : _entries[^1].Level;
            _entries.Add((at, level));
            return previous ?? Levels.Unknown;
        }
    }

    /// <summary>
    /// Level in force at a time: from the observed entries, else from the Prometheus history, else
    /// UNKNOWN.
    /// </summary>
    public string LevelAt(long at)
    {
        lock (_lock)
        {
            if (_entries.Count > 0 && _entries[0].At <= at)
            {
                return Find(_entries, at);
            }
            return Find(_history, at);
        }
    }

    /// <summary>
    /// The span the Prometheus history still has to cover so that a time can be answered: from the
    /// time to the start of what is already known (the history, else the first observed entry,
    /// else now). Null when the log already covers the time.
    /// </summary>
    public (long From, long To)? HistoryGap(long at, long now)
    {
        lock (_lock)
        {
            var known = Math.Min(Math.Min(_historyFrom, now), _entries.Count > 0 ? _entries[0].At : now);
            return at < known ? (at, known) : null;
        }
    }

    /// <summary>
    /// Adds level samples read from Prometheus for the span [from, to). A gap of more than three
    /// steps between samples (no series: the job was down) reads UNKNOWN, not the last level.
    /// Samples at or after the start of what is already known are ignored.
    /// </summary>
    public void AddHistory(IEnumerable<(long At, string Level)> samples, long from, long to, long stepMs)
    {
        lock (_lock)
        {
            var limit = Math.Min(to, _historyFrom);
            var points = new List<(long At, string Level)>();
            long? last = null;
            foreach (var (at, level) in samples.Where(p => p.At >= from && p.At < limit).OrderBy(p => p.At))
            {
                if (last is not null && at - last.Value > 3 * stepMs)
                {
                    points.Add((last.Value + stepMs, Levels.Unknown));
                }
                points.Add((at, level));
                last = at;
            }
            if (last is not null && limit - last.Value > 3 * stepMs)
            {
                points.Add((last.Value + stepMs, Levels.Unknown));
            }
            var merged = new List<(long At, string Level)>(points.Count + _history.Count);
            foreach (var p in points.Concat(_history))
            {
                if (merged.Count == 0 || merged[^1].Level != p.Level)
                {
                    merged.Add(p);
                }
            }
            _history.Clear();
            _history.AddRange(merged);
            _historyFrom = Math.Min(_historyFrom, from);
        }
    }

    /// <summary>
    /// True when NONE holds at any moment of the window [start, end): the level in force at the start,
    /// or a change to NONE inside it. A change stamped at the end or 1 ms before it belongs to the
    /// next window and is ignored. UNKNOWN stretches count as not NONE.
    /// </summary>
    public bool NoneDuring(long start, long end)
    {
        lock (_lock)
        {
            if (LevelAt(start) == Levels.None)
            {
                return true;
            }
            var firstObserved = _entries.Count > 0 ? _entries[0].At : long.MaxValue;
            return _entries.Any(e => e.Level == Levels.None && e.At > start && e.At < end - 1)
                || _history.Any(h => h.Level == Levels.None && h.At > start && h.At < end - 1 && h.At < firstObserved);
        }
    }

    private static string Find(List<(long At, string Level)> list, long at)
    {
        var result = Levels.Unknown;
        foreach (var (t, level) in list)
        {
            if (t <= at)
            {
                result = level;
            }
            else
            {
                break;
            }
        }
        return result;
    }

    public void Clear()
    {
        lock (_lock)
        {
            _entries.Clear();
            _history.Clear();
            _historyFrom = long.MaxValue;
        }
    }
}
