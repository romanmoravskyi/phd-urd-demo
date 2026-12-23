using Demo.Web.Infrastructure;
using Demo.Web.Settings;
using Microsoft.Extensions.Options;

namespace Demo.Web.Live;

/// <summary>A run of the Flink job as the web app saw it: the job id, its start (epoch milliseconds) and the cause of the restart that began it (a <see cref="RestartCauses"/> code, null when none is known).</summary>
public sealed record JobRun(string JobId, long StartedAt, string? Cause = null);

/// <summary>Why the web app submitted the job again.</summary>
public static class RestartCauses
{
    /// <summary>"Apply" changed the control mode.</summary>
    public const string Mode = "MODE";

    /// <summary>"Apply" kept the mode and changed other level settings.</summary>
    public const string Settings = "SETTINGS";
}

/// <summary>
/// Every few seconds: component reachability, the Flink job id and start, the level from the
/// provenanceLevelScore gauge, the controller's inputs (backpressure, CPU, heap) for the Overview chart,
/// the Toxiproxy toxic, and the count of provenance index generations. Changes become timeline
/// events and live events. All of it is the web app's own observation, not part of the method.
/// The signal history and the level settings are optional so a test can build the poller without them.
/// </summary>
public sealed class StatusPoller(
    IFlinkClient flink,
    IPrometheusClient prometheus,
    IOpenSearchClient os,
    IToxiproxyClient toxiproxy,
    SystemState state,
    LevelLog levelLog,
    Timeline timeline,
    EventHub hub,
    IOptions<DemoOptions> options,
    ILogger<StatusPoller> log,
    SignalHistory? signal = null,
    LevelSettingsStore? settings = null) : BackgroundService
{
    private readonly object _runsLock = new();
    private readonly List<JobRun> _runs = [];
    private int _generationCount = -1;
    private string? _lastJobId;
    // the job that was running when the level was last recorded: a change under another job is the restart
    private string? _levelJobId;
    // the job whose run parameters the level settings store holds
    private string? _paramsJobId;
    // the cause of the submission the web app made, taken by the next new run
    private volatile string? _pendingCause;

    /// <summary>Job runs seen since the web app started (or since the last reset), oldest first.</summary>
    public IReadOnlyList<JobRun> Runs
    {
        get { lock (_runsLock) { return [.. _runs]; } }
    }

    /// <summary>The running job, null while none runs.</summary>
    public JobRun? CurrentRun { get; private set; }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var o = options.Value;
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await PollOnceAsync(o, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                // any other failure costs this round only; an HttpClient timeout is an OperationCanceledException too
                log.LogWarning("status poll: {Message}", ex.Message);
            }
            await Task.Delay(TimeSpan.FromSeconds(Math.Max(1, o.PollSeconds)), stoppingToken);
        }
    }

    internal async Task PollOnceAsync(DemoOptions o, CancellationToken ct)
    {
        var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        state.SetComponent(SystemComponents.WebApp, ComponentStates.Up);

        // Flink and the job (controller and coordinator live inside it)
        var overview = await flink.OverviewAsync(ct);
        if (overview is null)
        {
            state.SetComponent(SystemComponents.Flink, ComponentStates.Down);
            state.SetComponent(SystemComponents.Controller, ComponentStates.Unknown);
            state.SetComponent(SystemComponents.Coordinator, ComponentStates.Unknown);
        }
        else
        {
            state.SetComponent(SystemComponents.Flink, ComponentStates.Up);
            var running = overview.Jobs.FirstOrDefault(j => j.State == "RUNNING");
            var jobState = running is null ? ComponentStates.Down : ComponentStates.Up;
            state.SetComponent(SystemComponents.Controller, jobState);
            state.SetComponent(SystemComponents.Coordinator, jobState);
            state.SetJob(running?.JobId, overview.TaskManagers);
            await NoteParametersAsync(running?.JobId, ct);
            if (running is not null)
            {
                _lastJobId ??= running.JobId;
                NoteRun(running);
            }
            else
            {
                CurrentRun = null;
            }
        }

        // level and the controller's inputs from Prometheus
        var promUp = await prometheus.PingAsync(ct);
        state.SetComponent(SystemComponents.Prometheus, promUp ? ComponentStates.Up : ComponentStates.Down);
        if (promUp)
        {
            var levelSettings = settings?.Current ?? LevelSettings.Default;
            var score = await prometheus.QueryScalarAsync(o.LevelMetricQuery, ct);
            var level = Levels.FromScore(score);
            if (level != Levels.Unknown)
            {
                var previous = levelLog.Record(level, now);
                if (previous is not null)
                {
                    hub.Publish("level", new { level });
                    if (previous != Levels.Unknown)
                    {
                        timeline.Add(TimelineKinds.LevelChanged, level, now, previous, level, ReasonFor(previous, level, levelSettings));
                        if (state.JobId is not null && state.JobId == _lastJobId)
                        {
                            timeline.Add(TimelineKinds.JobIdUnchanged, level, now);
                        }
                    }
                }
                _levelJobId = state.JobId;
            }
            var bp = await prometheus.QueryScalarAsync(o.BackpressureMetricQuery, ct);
            var bpState = bp is null ? "unknown" : (bp >= levelSettings.Backpressure.ToSummary ? "high" : "low");
            if (state.SetBackpressure(bpState))
            {
                timeline.Add(bpState == "high" ? TimelineKinds.BackpressureRose : TimelineKinds.BackpressureFell, levelLog.Current, now);
            }
            if (signal is not null)
            {
                var cpu = await prometheus.QueryScalarAsync(o.CpuMetricQuery, ct);
                var heap = await prometheus.QueryScalarAsync(o.HeapMetricQuery, ct);
                signal.Add(new SignalPoint(now, Ratio(bp), Ratio(cpu), Ratio(heap), level));
            }
        }

        // Toxiproxy
        var latency = await toxiproxy.GetLatencyAsync(o.ToxiproxyProxy, o.ToxicName, ct);
        state.SetComponent(SystemComponents.Toxiproxy, latency is null ? ComponentStates.Down : ComponentStates.Up);
        if (latency is not null)
        {
            state.SetSlowdown(latency > 0, latency.Value);
        }

        // OpenSearch and index generations; last, because a slow index list ends the round
        var osUp = await os.PingAsync(ct);
        state.SetComponent(SystemComponents.OpenSearch, osUp ? ComponentStates.Up : ComponentStates.Down);
        if (osUp)
        {
            var detailed = await os.ListIndicesAsync(o.DetailedPattern, ct);
            var summary = await os.ListIndicesAsync(o.SummaryPattern, ct);
            var count = detailed.Count + summary.Count;
            if (_generationCount >= 0 && count > _generationCount)
            {
                timeline.Add(TimelineKinds.GenerationOpened, levelLog.Current, now);
            }
            _generationCount = count;
        }
    }

    /// <summary>The reason a level change gets: a restart when another job runs than at the previous level, else the controller's rule.</summary>
    private LevelReason ReasonFor(string from, string to, LevelSettings s)
    {
        if (_levelJobId is not null && state.JobId is not null && state.JobId != _levelJobId)
        {
            return new LevelReason(LevelReasons.Restart);
        }
        var mode = state.EffectiveControlSource(s.Mode);
        var pair = s.ThresholdsFor(mode) ?? s.Backpressure;
        return LevelReasons.For(from, to, mode == LevelSettings.ModeScheduled, pair.ToSummary, pair.ToNone, s.EscalatePolls, s.CooldownPolls);
    }

    /// <summary>
    /// Reads the run parameters of a newly seen job once (again on the next poll when Flink did not answer), so the
    /// pages show the level settings the job runs with; clears them while no job runs.
    /// </summary>
    private async Task NoteParametersAsync(string? jobId, CancellationToken ct)
    {
        if (settings is null || jobId == _paramsJobId)
        {
            return;
        }
        if (jobId is null)
        {
            settings.SetRunning(null);
            _paramsJobId = null;
            return;
        }
        var keys = await flink.JobParametersAsync(jobId, ct);
        if (keys is null)
        {
            return;
        }
        settings.SetRunning(keys);
        _paramsJobId = jobId;
        hub.Publish("component", new { component = "controlSource", state = settings.Current.Mode });
    }

    private void NoteRun(FlinkJob running)
    {
        if (CurrentRun?.JobId == running.JobId)
        {
            return;
        }
        var run = new JobRun(running.JobId, running.StartTime > 0 ? running.StartTime : DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), _pendingCause);
        _pendingCause = null;
        CurrentRun = run;
        lock (_runsLock)
        {
            if (_runs.Count == 0 || _runs[^1].JobId != run.JobId)
            {
                _runs.Add(run);
            }
        }
        hub.Publish("job", run);
    }

    private static double? Ratio(double? v) => v is { } d && double.IsFinite(d) ? Math.Clamp(d, 0, 1) : null;

    /// <summary>Remembers why the job is submitted again; the next new run carries the cause. Null forgets it (the submission failed).</summary>
    public void NoteRestartCause(string? cause) => _pendingCause = cause;

    public void ResetGenerationCount()
    {
        _pendingCause = null;
        _generationCount = -1;
        _lastJobId = null;
        _levelJobId = null;
        _paramsJobId = null;
        settings?.SetRunning(null);
        CurrentRun = null;
        lock (_runsLock)
        {
            _runs.Clear();
        }
    }
}
