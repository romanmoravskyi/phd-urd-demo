using System.Globalization;

namespace Demo.Contracts;

/// <summary>One row of data/devices.csv: a device, its place in the network and its registry version.</summary>
public sealed record DeviceRow(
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
    bool Active);

/// <summary>
/// Reads and writes data/devices.csv. Header order is fixed; lines starting with '#' are comments.
/// Values hold no commas, so no quoting is needed.
/// </summary>
public static class DeviceCsv
{
    public static readonly string[] Columns =
    [
        "device_id", "type_id", "district_id", "zone_id", "section_id", "serial_number", "install_date",
        "calibration_offset", "version", "valid_from", "active"
    ];

    public static string Header => string.Join(',', Columns);

    public static IReadOnlyList<DeviceRow> Parse(string text)
    {
        var rows = new List<DeviceRow>();
        foreach (var f in CsvLines.Fields(text, Header, Columns.Length))
        {
            rows.Add(new DeviceRow(
                DeviceId: f.Values[0],
                TypeId: f.Values[1],
                DistrictId: f.Values[2],
                ZoneId: f.Values[3],
                SectionId: f.Values[4],
                SerialNumber: f.Values[5],
                InstallDate: f.Values[6],
                CalibrationOffset: CsvLines.Double(f, 7),
                Version: CsvLines.Int(f, 8),
                ValidFrom: CsvLines.Long(f, 9),
                Active: CsvLines.Bool(f, 10)));
        }
        return rows;
    }

    public static string Format(DeviceRow r) => string.Join(',',
        r.DeviceId, r.TypeId, r.DistrictId, r.ZoneId, r.SectionId, r.SerialNumber, r.InstallDate,
        r.CalibrationOffset.ToString("0.###", CultureInfo.InvariantCulture),
        r.Version.ToString(CultureInfo.InvariantCulture),
        r.ValidFrom.ToString(CultureInfo.InvariantCulture),
        r.Active ? "true" : "false");
}

internal readonly record struct CsvFields(int LineNo, string[] Values);

internal static class CsvLines
{
    public static IEnumerable<CsvFields> Fields(string text, string header, int columns)
    {
        var headerSeen = false;
        var lineNo = 0;
        foreach (var raw in text.Split('\n'))
        {
            lineNo++;
            var line = raw.TrimEnd('\r');
            if (line.Length == 0 || line.StartsWith('#'))
            {
                continue;
            }
            if (!headerSeen)
            {
                if (!string.Equals(line, header, StringComparison.Ordinal))
                {
                    throw new FormatException($"line {lineNo}: header must be '{header}'");
                }
                headerSeen = true;
                continue;
            }
            var f = line.Split(',');
            if (f.Length != columns)
            {
                throw new FormatException($"line {lineNo}: expected {columns} columns, got {f.Length}");
            }
            yield return new CsvFields(lineNo, f.Select(v => v.Trim()).ToArray());
        }
        if (!headerSeen)
        {
            throw new FormatException("no header line");
        }
    }

    public static double Double(CsvFields f, int i) =>
        double.TryParse(f.Values[i], NumberStyles.Float, CultureInfo.InvariantCulture, out var v)
            ? v
            : throw new FormatException($"line {f.LineNo}: column {i + 1} must be a number, got '{f.Values[i]}'");

    public static int Int(CsvFields f, int i) =>
        int.TryParse(f.Values[i], NumberStyles.Integer, CultureInfo.InvariantCulture, out var v)
            ? v
            : throw new FormatException($"line {f.LineNo}: column {i + 1} must be an integer, got '{f.Values[i]}'");

    public static long Long(CsvFields f, int i) =>
        long.TryParse(f.Values[i], NumberStyles.Integer, CultureInfo.InvariantCulture, out var v)
            ? v
            : throw new FormatException($"line {f.LineNo}: column {i + 1} must be an integer, got '{f.Values[i]}'");

    public static bool Bool(CsvFields f, int i) => f.Values[i].ToLowerInvariant() switch
    {
        "true" => true,
        "false" => false,
        _ => throw new FormatException($"line {f.LineNo}: column {i + 1} must be true or false, got '{f.Values[i]}'")
    };
}
