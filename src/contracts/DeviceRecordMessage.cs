namespace Demo.Contracts;

/// <summary>
/// One measurement a device type reports: the raw unit on the wire, the unit after conversion,
/// the conversion factor and the usable range in the converted unit.
/// </summary>
public sealed record MeasurementSpec(
    string Kind,
    string RawUnit,
    string Unit,
    double Factor,
    double Min,
    double Max);

/// <summary>
/// A registry row in the topic input.device-registry. The device type description is nested in
/// Measurements, so the job needs no second stream. JSON is camelCase.
/// </summary>
public sealed record DeviceRecordMessage(
    string DeviceId,
    string TypeId,
    string DistrictId,
    string ZoneId,
    string SectionId,
    string SerialNumber,
    string InstallDate,
    double CalibrationOffset,
    int Version,
    long ValidFrom,
    bool Active,
    IReadOnlyList<MeasurementSpec> Measurements);
