using Demo.Contracts;
using Demo.Web.Incidents;
using Demo.Web.Infrastructure;

namespace Demo.Web.Scenario;

/// <summary>The scenario events of the first stage (contract 3.5): the first three start a scenario in the generator, <c>stop</c> ends the running one.</summary>
public static class ScenarioEvents
{
    public const string Burst = "burst";
    public const string SensorFault = "sensor-fault";
    public const string TwoIncidents = "two-incidents";
    public const string Stop = "stop";
    public static readonly string[] All = [Burst, SensorFault, TwoIncidents, Stop];
}

public static class ScenarioEndpoints
{
    public static void Map(WebApplication app)
    {
        var g = app.MapGroup("/api/scenario");

        g.MapGet("/", (ScenarioService service, ScenarioConfig config, ScenarioStateConsumer states) =>
        {
            var s = config.Load();
            return Results.Ok(new
            {
                actions = service.States.Values.OrderBy(a => Array.IndexOf(ScenarioActions.All, a.Action)).ToList(),
                slowdownLatencyMs = s.SlowdownLatencyMs,
                severeSlowdownLatencyMs = s.SevereSlowdownLatencyMs,
                controlSource = s.ControlSource,
                lastApplyMs = service.LastApplyMs,
                current = states.Current,
                fileFound = s.FileFound,
                fromFile = s.FromFile
            });
        });

        // start-generator, slowdown?value=none|normal|severe, reset, apply-level-settings (the file as it is);
        // burst, sensor-fault, two-incidents and stop go to the generator as a command on the scenario topic
        g.MapPost("/{action}", async (string action, string? value, ScenarioService service, ScenarioStateConsumer states, IncidentCommands commands, CancellationToken ct) =>
        {
            if (ScenarioEvents.All.Contains(action))
            {
                var sent = await SendEventAsync(action, states, commands, ct);
                return sent.Code switch
                {
                    "scenario_running" => Results.Json(sent, statusCode: 409),
                    "broker_unreachable" => Results.Json(sent, statusCode: 503),
                    _ => Results.Ok(sent)
                };
            }
            if (!ScenarioActions.All.Contains(action))
            {
                return Results.NotFound(new { code = "unknown_action" });
            }
            var result = await service.RunAsync(action, value, ct);
            return result.State == ActionStates.Error ? Results.Json(result, statusCode: 409) : Results.Ok(result);
        }).AddEndpointFilter<LoopbackOnly>();
    }

    /// <summary>
    /// Puts the scenario event on the scenario topic. Code scenario_running while the last state is a running
    /// scenario (a stop is always sent), broker_unreachable when the broker does not take the command (the endpoint
    /// answers 409 and 503). The scenario itself starts at the next minute and answers on the state topic.
    /// </summary>
    public static async Task<ActionResult> SendEventAsync(string action, ScenarioStateConsumer states, IncidentCommands commands, CancellationToken ct)
    {
        var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        if (action != ScenarioEvents.Stop && states.IsRunning(now))
        {
            return new ActionResult(action, ActionStates.Error, "scenario_running");
        }
        try
        {
            await commands.SendScenarioAsync(new ScenarioCommand(Guid.NewGuid().ToString("N"), action, now), ct);
        }
        catch (BrokerUnreachableException)
        {
            return new ActionResult(action, ActionStates.Error, "broker_unreachable");
        }
        return new ActionResult(action, ActionStates.Done, null);
    }
}
