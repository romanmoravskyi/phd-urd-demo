using System.Globalization;

namespace Demo.Contracts;

/// <summary>One row of data/device-types.csv: a device type with the measurement it reports.</summary>
public sealed record DeviceTypeRow(
    string TypeId,
    string Kind,
    string RawUnit,
    string Unit,
    double Factor,
    double Min,
    double Max);

/// <summary>
/// Reads and writes data/device-types.csv. Header order is fixed; lines starting with '#' are comments.
/// Values hold no commas, so no quoting is needed.
/// </summary>
public static class DeviceTypeCsv
{
    public static readonly string[] Columns = ["type_id", "kind", "raw_unit", "unit", "factor", "min", "max"];

    public static string Header => string.Join(',', Columns);

    public static IReadOnlyList<DeviceTypeRow> Parse(string text)
    {
        var rows = new List<DeviceTypeRow>();
        foreach (var f in CsvLines.Fields(text, Header, Columns.Length))
        {
            rows.Add(new DeviceTypeRow(
                TypeId: f.Values[0],
                Kind: f.Values[1],
                RawUnit: f.Values[2],
                Unit: f.Values[3],
                Factor: CsvLines.Double(f, 4),
                Min: CsvLines.Double(f, 5),
                Max: CsvLines.Double(f, 6)));
        }
        return rows;
    }

    public static string Format(DeviceTypeRow r) => string.Join(',',
        r.TypeId, r.Kind, r.RawUnit, r.Unit,
        r.Factor.ToString("0.#######", CultureInfo.InvariantCulture),
        r.Min.ToString("0.###", CultureInfo.InvariantCulture),
        r.Max.ToString("0.###", CultureInfo.InvariantCulture));
}
