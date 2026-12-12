using System.Globalization;
using System.Text;
using Demo.Contracts;

namespace PhD.ProvAging.LoadDriver.Water;

/// <summary>
/// Builds the synthetic device registry of the water network: 60 zones, 480 devices, all at registry
/// version 41. The same seed gives the same rows, so data/devices.csv can be checked against the builder.
/// </summary>
public static class RegistryBuilder
{
    public const int Zones = 60;
    public const int ZonesPerDistrict = 10;
    public const int Version = 41;

    /// <summary>The export time of the registry: 2026-12-03T00:00:00Z in epoch milliseconds.</summary>
    public const long ValidFrom = 1_796_256_000_000L;

    public static IReadOnlyList<DeviceTypeRow> Types { get; } =
    [
        new("FM-IN", "flow", "l/s", "m3/h", 3.6, 0, 400),
        new("PT-IN", "pressure", "bar", "bar", 1, 0, 16),
        new("PT-NET", "pressure", "Pa", "bar", 0.00001, 0, 16)
    ];

    public static IReadOnlyList<DeviceRow> Build(int seed)
    {
        var rng = new Random(seed);
        var rows = new List<DeviceRow>(Zones * 8);
        for (var z = 1; z <= Zones; z++)
        {
            var zone = z.ToString("000", CultureInfo.InvariantCulture);
            var district = ((z - 1) / ZonesPerDistrict + 1).ToString("00", CultureInfo.InvariantCulture);
            rows.Add(Row(rng, $"F-{zone}", "FM-IN", district, zone, $"{zone}-1", 0));
            rows.Add(Row(rng, $"P-{zone}-0", "PT-IN", district, zone, $"{zone}-1", Offset(rng)));
            for (var k = 1; k <= 6; k++)
            {
                // Two sensors per section: 1-2, 3-4, 5-6. Zone 017 is registered wrongly on purpose:
                // P-017-5 sits on 017-2 although it is physically on 017-3 (corrected live in stage 2).
                var section = (k + 1) / 2;
                if (zone == "017" && k == 5)
                {
                    section = 2;
                }
                rows.Add(Row(rng, $"P-{zone}-{k}", "PT-NET", district, zone, $"{zone}-{section}", Offset(rng)));
            }
        }
        return rows;
    }

    public static string DevicesCsv(int seed)
    {
        var sb = new StringBuilder();
        sb.Append("# SYNTHETIC registry of the water network devices (seeded, not real measurements); one row per device, registry version 41.\n");
        sb.Append(DeviceCsv.Header).Append('\n');
        foreach (var row in Build(seed))
        {
            sb.Append(DeviceCsv.Format(row)).Append('\n');
        }
        return sb.ToString();
    }

    public static string DeviceTypesCsv()
    {
        var sb = new StringBuilder();
        sb.Append("# Device types of the water network: one row per type and measured kind.\n");
        sb.Append(DeviceTypeCsv.Header).Append('\n');
        foreach (var row in Types)
        {
            sb.Append(DeviceTypeCsv.Format(row)).Append('\n');
        }
        return sb.ToString();
    }

    /// <summary>A pressure correction: 0 or ±0.01..0.03 bar.</summary>
    private static double Offset(Random rng) => rng.Next(-3, 4) / 100.0;

    private static DeviceRow Row(Random rng, string deviceId, string typeId, string district, string zone, string section, double offset)
    {
        var serial = "SN-" + rng.Next(100_000, 1_000_000).ToString(CultureInfo.InvariantCulture);
        var installDate = new DateTime(2016, 1, 1, 0, 0, 0, DateTimeKind.Utc).AddDays(rng.Next(0, 3000))
            .ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
        return new DeviceRow(deviceId, typeId, district, zone, section, serial, installDate, offset, Version, ValidFrom, true);
    }
}
