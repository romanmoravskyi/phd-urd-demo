using System.Collections.Concurrent;
using System.Diagnostics;
using Demo.Web.Incidents;
using Demo.Web.Infrastructure;
using Demo.Web.Live;
using Demo.Web.Settings;
using Microsoft.Extensions.Options;

namespace Demo.Web.Scenario;

public static class ScenarioActions
{
    public const string StartGenerator = "start-generator";
    public const string Slowdown = "slowdown";
    public const string Reset = "reset";
    public const string ApplyLevelSettings = "apply-level-settings";
    public static readonly string[] All = [StartGenerator, Slowdown, Reset, ApplyLevelSettings];
}

/// <summary>The value of the slowdown action: no delay, or the normal or severe storage delay of the scenario file.</summary>
public static class SlowdownValues
{
    public const string None = "none";
    public const string Normal = "normal";
    public const string Severe = "severe";
    public static readonly string[] All = [None, Normal, Severe];
}

public static class ActionStates
{
    public const string Idle = "idle";
    public const string Running = "running";
    public const string Done = "done";
    public const string Error = "error";
}

public sealed record ActionResult(string Action, string State, string? Code);

/// <summary>
/// The actions of the Stand page (/control) and of the level settings: the generator container
/// through scripts/Start-Generator.ps1, the storage slowdown (none, normal, severe) through the
/// Toxiproxy API, reset through scripts/Reset-Demo.ps1 followed by a memory clear, and the level settings applied by a new job submission (scripts/Submit-Job.ps1 reads
/// config/level-settings.json). One action runs at a time; states go out as "scenario" events.
/// </summary>
public sealed class ScenarioService(
    IProcessRunner processes,
    IToxiproxyClient toxiproxy,
    ScenarioConfig scenario,
    LevelSettingsStore levelSettings,
    Timeline timeline,
    LevelLog levelLog,
    SystemState state,
    EventHub hub,
    AlertFeedGate feed,
    IOptions<DemoOptions> options,
    ILogger<ScenarioService> log,
    ZoneLevelLog? zoneLevels = null,
    ScenarioStateConsumer? scenarioStates = null,
    IKafkaJsonProducer? producer = null,
    StatusPoller? poller = null,
    Demo.Web.Storage.AgingRunner? aging = null,
    GeneratorProbe? probe = null)
{
    private readonly DemoOptions _o = options.Value;
    private readonly ConcurrentDictionary<string, ActionResult> _states =
        new(ScenarioActions.All.ToDictionary(a => a, a => new ActionResult(a, ActionStates.Idle, null)));
    private readonly SemaphoreSlim _gate = new(1, 1);

    public IReadOnlyDictionary<string, ActionResult> States => new Dictionary<string, ActionResult>(_states);

    /// <summary>How long the last successful level-settings submission took (script start to exit), for the log and the API.</summary>
    public long? LastApplyMs { get; private set; }

    public Task<ActionResult> RunAsync(string action, CancellationToken ct) => RunAsync(action, null, ct);

    /// <summary>Runs one action; <paramref name="value"/> is the slowdown value (none, normal, severe), ignored by the others.</summary>
    public Task<ActionResult> RunAsync(string action, string? value, CancellationToken ct)
    {
        if (!ScenarioActions.All.Contains(action))
        {
            return Task.FromResult(new ActionResult(action, ActionStates.Error, "unknown_action"));
        }
        if (action == ScenarioActions.Slowdown && (value is null || !SlowdownValues.All.Contains(value)))
        {
            return Task.FromResult(new ActionResult(action, ActionStates.Error, "unknown_slowdown"));
        }
        return GatedAsync(action, () => action switch
        {
            ScenarioActions.StartGenerator => StartGeneratorAsync(ct),
            ScenarioActions.Slowdown => SlowdownAsync(value!, ct),
            ScenarioActions.ApplyLevelSettings => ApplyAsync(null, ct),
            _ => ResetAsync(ct)
        }, ct);
    }

    /// <summary>
    /// Writes the level settings to config/level-settings.json and submits the job again so the controller
    /// reads them; the old file comes back when the submission fails. Invalid settings are refused unwritten.
    /// </summary>
    public Task<ActionResult> ApplyLevelSettingsAsync(LevelSettings settings, CancellationToken ct)
    {
        if (settings.Validate().Count > 0)
        {
            return Task.FromResult(new ActionResult(ScenarioActions.ApplyLevelSettings, ActionStates.Error, "invalid_settings"));
        }
        return GatedAsync(ScenarioActions.ApplyLevelSettings, () => ApplyAsync(settings, ct), ct);
    }

    private async Task<ActionResult> GatedAsync(string action, Func<Task<string?>> run, CancellationToken ct)
    {
        if (!await _gate.WaitAsync(0, ct))
        {
            return new ActionResult(action, ActionStates.Error, "another_action_running");
        }
        try
        {
            Set(action, ActionStates.Running, null);
            var code = await run();
            var result = Set(action, code is null ? ActionStates.Done : ActionStates.Error, code);
            if (action != ScenarioActions.Reset && code is null)
            {
                MarkOthersIdle(action);
            }
            return result;
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or InvalidOperationException or IOException or UnauthorizedAccessException)
        {
            log.LogWarning("scenario {Action}: {Message}", action, ex.Message);
            return Set(action, ActionStates.Error, "action_failed");
        }
        finally
        {
            _gate.Release();
        }
    }

    private ActionResult Set(string action, string actionState, string? code)
    {
        var r = new ActionResult(action, actionState, code);
        _states[action] = r;
        hub.Publish("scenario", r);
        return r;
    }

    private void MarkOthersIdle(string except)
    {
        // "done" is sticky only for the latest action, so the card reads as a sequence
        foreach (var a in ScenarioActions.All)
        {
            if (a != except && _states[a].State == ActionStates.Done)
            {
                Set(a, ActionStates.Idle, null);
            }
        }
    }

    /// <summary>
    /// scripts/Start-Generator.ps1 builds the container command from the scenario file's generator
    /// block; the web app runs it when it exists and falls back to docker compose with the compose
    /// file's placeholder command otherwise. The script replaces a running generator, which would lose its
    /// scenario, so a start is refused while the stream runs or may run (<see cref="GeneratorProbe.BlocksStart"/>).
    /// </summary>
    private async Task<string?> StartGeneratorAsync(CancellationToken ct)
    {
        if (GeneratorProbe.BlocksStart(probe?.FirstLookDone ?? true, state))
        {
            return "action_failed";
        }
        var script = _o.ResolvePath(_o.GeneratorScript);
        var result = File.Exists(script)
            ? await processes.RunAsync(Shell(), ["-NoProfile", "-ExecutionPolicy", "Bypass", "-File", script], _o.RepoRootAbsolute, TimeSpan.FromMinutes(5), ct)
            : await processes.RunAsync("docker",
                ["compose", "-f", _o.ResolvePath(_o.ComposeFile), "--profile", "generator", "up", "-d", "--force-recreate", _o.GeneratorService],
                _o.RepoRootAbsolute, TimeSpan.FromMinutes(5), ct);
        if (result.ExitCode != 0)
        {
            state.SetComponent(SystemComponents.Generator, ComponentStates.Down);
            log.LogWarning("docker compose up: {Output}", result.Output);
            return "generator_start_failed";
        }
        // the script output goes to the log only, never to a page
        log.LogInformation("generator start: {Output}", result.Output);
        // the new generator runs no scenario, whatever the one before it left on the state topic
        scenarioStates?.Forget();
        state.SetComponent(SystemComponents.Generator, ComponentStates.Up);
        hub.Publish("generator", new { state = "running" });
        timeline.Add(TimelineKinds.GeneratorStarted, levelLog.Current, Now());
        return null;
    }

    private async Task<string?> SlowdownAsync(string value, CancellationToken ct)
    {
        if (value == SlowdownValues.None)
        {
            await toxiproxy.RemoveLatencyAsync(_o.ToxiproxyProxy, _o.ToxicName, ct);
            state.SetSlowdown(false, 0);
            timeline.Add(TimelineKinds.SlowdownOff, levelLog.Current, Now());
            return null;
        }
        var s = scenario.Load();
        var severe = value == SlowdownValues.Severe;
        var ms = severe ? s.SevereSlowdownLatencyMs : s.SlowdownLatencyMs;
        await toxiproxy.SetLatencyAsync(_o.ToxiproxyProxy, _o.ToxicName, ms, ct);
        state.SetSlowdown(true, ms);
        timeline.Add(severe ? TimelineKinds.SevereSlowdownOn : TimelineKinds.SlowdownOn, levelLog.Current, Now());
        return null;
    }

    /// <summary>
    /// A new submission of the job: scripts/Submit-Job.ps1 cancels the running job (no savepoint) and
    /// submits it with the control keys of config/level-settings.json. With settings given, the file is
    /// written first and restored when the submission fails. After the submission the level reads UNKNOWN
    /// until the new job reports its first level, so the header chip is grey for that span.
    /// </summary>
    private async Task<string?> ApplyAsync(LevelSettings? settings, CancellationToken ct)
    {
        var script = _o.ResolvePath(_o.SubmitScript);
        if (!File.Exists(script))
        {
            return "job_submit_failed";
        }
        var path = levelSettings.Path;
        var modeBefore = levelSettings.Current.Mode;
        var existed = File.Exists(path);
        var previous = settings is not null && existed ? await File.ReadAllTextAsync(path, ct) : null;
        if (settings is not null)
        {
            await levelSettings.WriteAsync(settings, ct);
        }
        // noted before the submission: the poller can see the new job while the script still waits for it
        poller?.NoteRestartCause(levelSettings.FromFile.Mode == modeBefore ? RestartCauses.Settings : RestartCauses.Mode);
        var clock = Stopwatch.StartNew();
        var result = await processes.RunAsync(Shell(), ["-NoProfile", "-ExecutionPolicy", "Bypass", "-File", script], _o.RepoRootAbsolute, TimeSpan.FromMinutes(5), ct);
        if (result.ExitCode != 0)
        {
            poller?.NoteRestartCause(null);
            log.LogWarning("submit job: {Output}", result.Output);
            if (settings is not null)
            {
                if (previous is not null)
                {
                    await File.WriteAllTextAsync(path, previous, ct);
                }
                else if (!existed)
                {
                    File.Delete(path);
                }
            }
            return "job_submit_failed";
        }
        LastApplyMs = clock.ElapsedMilliseconds;
        // the old job is gone: no level until the new one reports its first (the poller skips UNKNOWN and
        // records the next level without a journal row; the journal shows the restart instead)
        levelLog.Record(Levels.Unknown, Now());
        hub.Publish("level", new { level = Levels.Unknown });
        log.LogInformation("level settings applied: job submitted in {Ms} ms; {Output}", LastApplyMs, result.Output);
        // the mode comes from the file again, whatever an older submission set; the poller reads the new job's own
        levelSettings.SetRunning(null);
        state.SetControlSource(null);
        return null;
    }

    private async Task<string?> ResetAsync(CancellationToken ct)
    {
        // the alert consumer must not be open while the script deletes and recreates the Kafka topics
        await feed.SuspendAsync(TimeSpan.FromSeconds(20), ct);
        try
        {
            return await ResetWithFeedClosedAsync(ct);
        }
        finally
        {
            feed.Resume();
        }
    }

    private async Task<string?> ResetWithFeedClosedAsync(CancellationToken ct)
    {
        var script = _o.ResolvePath(_o.ResetScript);
        string? code = null;
        if (File.Exists(script))
        {
            // The water network's registry comes from the generator; the script imports nothing.
            // -Direct: the script runs the reset itself instead of handing it back to this web app
            var result = await processes.RunAsync(Shell(), ["-NoProfile", "-ExecutionPolicy", "Bypass", "-File", script, "-Direct"], _o.RepoRootAbsolute, TimeSpan.FromMinutes(10), ct);
            if (result.ExitCode != 0)
            {
                log.LogWarning("reset script: {Output}", result.Output);
                code = "reset_script_failed";
            }
        }
        else
        {
            code = "reset_script_missing";
        }

        // the reset recreated the broker with a new cluster ID: a producer from before it must not send again
        producer?.Renew();
        timeline.Clear();
        levelLog.Clear();
        zoneLevels?.Clear();
        aging?.Clear();
        // the reset recreated Flink: the job runs from before it leave the journal (the new job is noted on the next poll)
        poller?.ResetGenerationCount();
        // the reset recreates the scenario topics and removes the generator: no scenario runs any more, whatever the
        // consumer last read; it reads the new topic once the feed is open again
        scenarioStates?.Clear();
        hub.Publish("scenario", new { cleared = true });
        state.Reset();
        foreach (var a in ScenarioActions.All)
        {
            if (a != ScenarioActions.Reset)
            {
                Set(a, ActionStates.Idle, null);
            }
        }
        timeline.Add(TimelineKinds.Reset, levelLog.Current, Now());
        return code;
    }

    private static long Now() => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

    private static string Shell() => OperatingSystem.IsWindows() ? "powershell" : "pwsh";
}
