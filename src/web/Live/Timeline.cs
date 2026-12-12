namespace Demo.Web.Live;

/// <summary>
/// One event the web app observed: a sequence number, an event kind (a code the page translates),
/// the level after the event, optional from/to and the reason for level changes, and the time.
/// The Overview's level journal shows only the level changes; the other kinds stay in the API.
/// </summary>
public sealed record TimelineEvent(int Seq, string Kind, string Level, string? From, string? To, long At, LevelReason? Reason = null);

/// <summary>
/// Why the level changed, as the controller's rule reads with the settings in force when it changed:
/// a code (see <see cref="LevelReasons"/>), the threshold compared with and the number of polls in a row.
/// </summary>
public sealed record LevelReason(string Code, double? Threshold = null, int? Polls = null);

public static class LevelReasons
{
    /// <summary>signal at or above the threshold for the escalation polls (to SUMMARY or to NONE)</summary>
    public const string Above = "above";
    /// <summary>signal below the SUMMARY threshold for the cooldown polls (one level back toward DETAILED)</summary>
    public const string Below = "below";
    public const string Schedule = "schedule";
    public const string Restart = "restart";

    private static int Rank(string level) => level switch
    {
        Levels.Detailed => 2,
        Levels.Summary => 1,
        Levels.None => 0,
        _ => -1
    };

    /// <summary>
    /// The controller's rule behind a change: going down uses the threshold of the level reached and the
    /// escalation polls; going up needs the signal below the SUMMARY threshold for the cooldown polls
    /// (BackpressureControlSourceReader). Under a schedule the schedule decides.
    /// </summary>
    public static LevelReason For(string from, string to, bool scheduled, double toSummary, double toNone, int escalatePolls, int cooldownPolls)
    {
        if (scheduled)
        {
            return new LevelReason(Schedule);
        }
        if (Rank(to) < Rank(from))
        {
            return new LevelReason(Above, to == Levels.None ? toNone : toSummary, escalatePolls);
        }
        return new LevelReason(Below, toSummary, cooldownPolls);
    }
}

public static class TimelineKinds
{
    public const string GeneratorStarted = "generator_started";
    public const string GeneratorStopped = "generator_stopped";
    public const string SlowdownOn = "slowdown_on";
    public const string SevereSlowdownOn = "severe_slowdown_on";
    public const string SlowdownOff = "slowdown_off";
    public const string BackpressureRose = "backpressure_rose";
    public const string BackpressureFell = "backpressure_fell";
    public const string LevelChanged = "level_changed";
    public const string GenerationOpened = "generation_opened";
    public const string JobIdUnchanged = "job_id_unchanged";
    public const string Reset = "reset";
}

/// <summary>Ordered in-memory event list, cleared by reset. The caption on screen says it is the web app's log, not part of the method.</summary>
public sealed class Timeline(EventHub hub)
{
    private readonly object _lock = new();
    private readonly List<TimelineEvent> _events = [];
    private int _seq;

    public IReadOnlyList<TimelineEvent> Events
    {
        get { lock (_lock) { return [.. _events]; } }
    }

    public TimelineEvent Add(string kind, string level, long at, string? from = null, string? to = null, LevelReason? reason = null)
    {
        TimelineEvent e;
        lock (_lock)
        {
            e = new TimelineEvent(++_seq, kind, level, from, to, at, reason);
            _events.Add(e);
        }
        hub.Publish("timeline", e);
        return e;
    }

    public void Clear()
    {
        lock (_lock)
        {
            _events.Clear();
            _seq = 0;
        }
        hub.Publish("timeline", new { cleared = true });
    }
}
