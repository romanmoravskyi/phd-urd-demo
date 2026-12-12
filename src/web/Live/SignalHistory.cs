using Demo.Web.Infrastructure;

namespace Demo.Web.Live;

/// <summary>
/// One observation of the controller's inputs and the level, read from Prometheus: the backpressure
/// ratio, the TaskManager's CPU load and heap share (each 0–1, null when the series is absent) and the level.
/// </summary>
public sealed record SignalPoint(long At, double? Backpressure, double? Cpu, double? Heap, string Level);

/// <summary>
/// The last 10 minutes of the control signal for the Overview chart. The status poller adds a point
/// every poll; the first page opening fills the minutes before the web app's first poll with one range
/// query per series, so the chart is full right away, also after a web app restart. It is the web app's
/// observation through monitoring and may lag the controller by one poll.
/// </summary>
public sealed class SignalHistory(EventHub hub)
{
    public const long SpanMs = 10 * 60 * 1000;
    public const int StepSeconds = 5;
    private const int MaxPoints = 240;

    private readonly object _lock = new();
    private readonly List<SignalPoint> _points = [];
    private readonly SemaphoreSlim _fill = new(1, 1);
    private long _filledFrom = long.MaxValue;
    private long _firstLive = long.MaxValue;

    /// <summary>The points of the last 10 minutes, oldest first.</summary>
    public IReadOnlyList<SignalPoint> Points
    {
        get { lock (_lock) { return [.. _points]; } }
    }

    /// <summary>The time of the first point the poller added; earlier points came from the range fill.</summary>
    public long FirstLiveAt
    {
        get { lock (_lock) { return _firstLive; } }
    }

    public void Add(SignalPoint p)
    {
        lock (_lock)
        {
            _firstLive = Math.Min(_firstLive, p.At);
            _points.Add(p);
            Trim(p.At);
        }
        hub.Publish("signal", p);
    }

    /// <summary>
    /// Fills the span the poller has not seen yet (from now − 10 min to its first point) from Prometheus.
    /// Runs once per web app life unless the fill failed; a failed query leaves the chart to the live points.
    /// </summary>
    public async Task FillAsync(IPrometheusClient prometheus, DemoOptions o, long now, CancellationToken ct)
    {
        var from = now - SpanMs;
        long to;
        lock (_lock)
        {
            to = Math.Min(_firstLive, now);
            if (_filledFrom <= from || to - from < StepSeconds * 1000)
            {
                return;
            }
        }
        await _fill.WaitAsync(ct);
        try
        {
            lock (_lock)
            {
                if (_filledFrom <= from)
                {
                    return;
                }
            }
            var queries = new[] { o.LevelMetricQuery, o.BackpressureMetricQuery, o.CpuMetricQuery, o.HeapMetricQuery };
            var results = await Task.WhenAll(queries.Select(q => prometheus.QueryRangeAsync(q, from, to, StepSeconds, ct)));
            if (results[0] is null)
            {
                return;
            }
            var merged = Merge(results[0]!, results[1], results[2], results[3], to);
            lock (_lock)
            {
                var live = _points.Where(p => p.At >= _firstLive).ToList();
                _points.Clear();
                _points.AddRange(merged.Where(p => p.At < Math.Min(_firstLive, to)));
                _points.AddRange(live);
                _filledFrom = from;
                Trim(Math.Max(now, _points.Count > 0 ? _points[^1].At : now));
            }
        }
        finally
        {
            _fill.Release();
        }
    }

    /// <summary>Joins the range series on their timestamps (one step, one start, so they align); the level series sets the points.</summary>
    internal static List<SignalPoint> Merge(
        IReadOnlyList<(long At, double Value)> level,
        IReadOnlyList<(long At, double Value)>? backpressure,
        IReadOnlyList<(long At, double Value)>? cpu,
        IReadOnlyList<(long At, double Value)>? heap,
        long before)
    {
        static Dictionary<long, double> Index(IReadOnlyList<(long At, double Value)>? s) =>
            s?.GroupBy(p => p.At).ToDictionary(g => g.Key, g => g.Last().Value) ?? [];
        var bp = Index(backpressure);
        var c = Index(cpu);
        var h = Index(heap);
        var times = level.Select(p => p.At).Concat(bp.Keys).Where(t => t < before).Distinct().Order();
        var lv = Index(level);
        return [.. times.Select(t => new SignalPoint(
            t,
            bp.TryGetValue(t, out var b) ? b : null,
            c.TryGetValue(t, out var cv) ? cv : null,
            h.TryGetValue(t, out var hv) ? hv : null,
            lv.TryGetValue(t, out var l) ? Levels.FromScore(l) : Levels.Unknown))];
    }

    /// <summary>
    /// Level changes inside the filled span (before the poller's first point), oldest first, for the
    /// journal after a web app restart. Gaps (unknown level) are skipped, not counted as changes.
    /// </summary>
    public IReadOnlyList<(long At, string From, string To)> FilledChanges()
    {
        lock (_lock)
        {
            var list = new List<(long, string, string)>();
            string? last = null;
            foreach (var p in _points.Where(p => p.At < _firstLive))
            {
                if (p.Level == Levels.Unknown)
                {
                    continue;
                }
                if (last is not null && last != p.Level)
                {
                    list.Add((p.At, last, p.Level));
                }
                last = p.Level;
            }
            return list;
        }
    }

    private void Trim(long latest)
    {
        _points.RemoveAll(p => p.At < latest - SpanMs);
        if (_points.Count > MaxPoints)
        {
            _points.RemoveRange(0, _points.Count - MaxPoints);
        }
    }
}
