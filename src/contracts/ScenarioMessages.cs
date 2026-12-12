namespace Demo.Contracts;

/// <summary>A scenario command in the topic control.scenario. JSON is camelCase.</summary>
public sealed record ScenarioCommand(string CommandId, string Event, long At);

/// <summary>
/// The scenario state in the topic output.scenario-state. State is started, finished or rejected.
/// JSON is camelCase.
/// </summary>
public sealed record ScenarioState(
    string CommandId,
    string Event,
    string State,
    IReadOnlyList<string> Zones,
    long StartedAt,
    int DurationSec,
    long At);
