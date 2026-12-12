namespace Demo.Contracts;

/// <summary>A device whose reading dropped in the window.</summary>
public sealed record DroppedSensor(string DeviceId, double DropPct);

/// <summary>A zone alert in the topic output.zone-alert. JSON is camelCase; times are epoch milliseconds.</summary>
public sealed record ZoneAlertMessage(
    string AlertId,
    string ZoneId,
    string DistrictId,
    string Cause,
    long WindowStart,
    long WindowEnd,
    double ZoneMean,
    double BaselineMean,
    double DropPct,
    double FlowRisePct,
    double DeviationPct,
    double Threshold,
    int SensorsUsable,
    int SensorsTotal,
    IReadOnlyList<DroppedSensor> SensorsDropped,
    int RuleVersion,
    string Level,
    long At);
