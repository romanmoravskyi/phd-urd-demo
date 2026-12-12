using System.Text.Json;
using System.Text.Json.Nodes;
using Demo.Contracts;
using Xunit;

namespace Demo.Generator.Tests;

public class WaterContractsTests
{
    private static readonly JsonSerializerOptions Json = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    private static string[] Names(object value) =>
        JsonSerializer.SerializeToNode(value, Json)!.AsObject().Select(p => p.Key).ToArray();

    [Fact]
    public void DeviceTypeCsvRoundTrips()
    {
        var rows = new[]
        {
            new DeviceTypeRow("FM-IN", "flow", "l/s", "m3/h", 3.6, 0, 400),
            new DeviceTypeRow("PT-IN", "pressure", "bar", "bar", 1, 0, 16),
            new DeviceTypeRow("PT-NET", "pressure", "Pa", "bar", 0.00001, 0, 16)
        };
        var text = "# label\n" + DeviceTypeCsv.Header + "\r\n" + string.Join("\r\n", rows.Select(DeviceTypeCsv.Format)) + "\r\n";
        Assert.Equal(rows, DeviceTypeCsv.Parse(text));
        Assert.Equal("type_id,kind,raw_unit,unit,factor,min,max", DeviceTypeCsv.Header);
    }

    [Fact]
    public void DeviceCsvRoundTrips()
    {
        var rows = new[]
        {
            new DeviceRow("F-017", "FM-IN", "02", "017", "017-1", "SN-1", "2021-05-01", 0, 41, 1764700000000, true),
            new DeviceRow("P-017-5", "PT-NET", "02", "017", "017-2", "SN-2", "2022-03-09", -0.02, 41, 1764700000000, false)
        };
        var text = DeviceCsv.Header + "\n" + string.Join("\n", rows.Select(DeviceCsv.Format)) + "\n";
        Assert.Equal(rows, DeviceCsv.Parse(text));
        Assert.Equal(
            "device_id,type_id,district_id,zone_id,section_id,serial_number,install_date,calibration_offset,version,valid_from,active",
            DeviceCsv.Header);
    }

    [Fact]
    public void ForeignHeaderIsRejected()
    {
        Assert.Throws<FormatException>(() => DeviceTypeCsv.Parse(DeviceCsv.Header + "\n"));
        Assert.Throws<FormatException>(() => DeviceCsv.Parse(DeviceTypeCsv.Header + "\n"));
        Assert.Throws<FormatException>(() => DeviceCsv.Parse(""));
    }

    [Fact]
    public void WrongColumnCountIsRejected()
    {
        Assert.Throws<FormatException>(() => DeviceTypeCsv.Parse(DeviceTypeCsv.Header + "\nFM-IN,flow,l/s\n"));
        Assert.Throws<FormatException>(() => DeviceCsv.Parse(DeviceCsv.Header + "\nF-017,FM-IN,02,017,017-1,SN,2021-05-01,0,41,1,true,x\n"));
    }

    [Fact]
    public void BadValueIsRejected()
    {
        Assert.Throws<FormatException>(() => DeviceCsv.Parse(DeviceCsv.Header + "\nF-017,FM-IN,02,017,017-1,SN,2021-05-01,abc,41,1,true\n"));
        Assert.Throws<FormatException>(() => DeviceCsv.Parse(DeviceCsv.Header + "\nF-017,FM-IN,02,017,017-1,SN,2021-05-01,0,41,1,maybe\n"));
    }

    [Fact]
    public void DeviceRecordMessageJsonIsCamelCase()
    {
        var msg = new DeviceRecordMessage(
            "P-017-5", "PT-NET", "02", "017", "017-2", "SN-2", "2022-03-09", 0.02, 41, 1764700000000, true,
            [new MeasurementSpec("pressure", "Pa", "bar", 0.00001, 0, 16)]);
        var node = JsonSerializer.SerializeToNode(msg, Json)!.AsObject();
        Assert.Equal(
            ["deviceId", "typeId", "districtId", "zoneId", "sectionId", "serialNumber", "installDate",
                "calibrationOffset", "version", "validFrom", "active", "measurements"],
            node.Select(p => p.Key));
        Assert.Equal(
            ["kind", "rawUnit", "unit", "factor", "min", "max"],
            node["measurements"]!.AsArray()[0]!.AsObject().Select(p => p.Key));
        var back = JsonSerializer.Deserialize<DeviceRecordMessage>(node.ToJsonString(), Json)!;
        Assert.Equal(msg.DeviceId, back.DeviceId);
        Assert.Equal(msg.Measurements, back.Measurements);
    }

    [Fact]
    public void ScenarioMessagesJsonIsCamelCase()
    {
        var cmd = new ScenarioCommand("c-1", "burst", 1764700000000);
        Assert.Equal(["commandId", "event", "at"], Names(cmd));
        var state = new ScenarioState("c-1", "burst", "started", ["017"], 1764700062000, 360, 1764700001000);
        Assert.Equal(["commandId", "event", "state", "zones", "startedAt", "durationSec", "at"], Names(state));
        var back = JsonSerializer.Deserialize<ScenarioState>(JsonSerializer.Serialize(state, Json), Json)!;
        Assert.Equal("started", back.State);
        Assert.Equal(["017"], back.Zones);
    }

    [Fact]
    public void ZoneAlertMessageJsonIsCamelCase()
    {
        var alert = new ZoneAlertMessage(
            "al-z017-1764700060000-PRESSURE_DROP", "017", "02", "PRESSURE_DROP", 1764700000000, 1764700060000,
            3.1, 4.0, 22.5, 0, 0, 15, 6, 6, [new DroppedSensor("P-017-5", 22.5)], 1, "DETAILED", 1764700061000);
        var node = JsonSerializer.SerializeToNode(alert, Json)!.AsObject();
        Assert.Equal(
            ["alertId", "zoneId", "districtId", "cause", "windowStart", "windowEnd", "zoneMean", "baselineMean",
                "dropPct", "flowRisePct", "deviationPct", "threshold", "sensorsUsable", "sensorsTotal",
                "sensorsDropped", "ruleVersion", "level", "at"],
            node.Select(p => p.Key));
        Assert.Equal(
            ["deviceId", "dropPct"],
            node["sensorsDropped"]!.AsArray()[0]!.AsObject().Select(p => p.Key));
        Assert.Null(node["incidentId"]);
        Assert.Null(node["reopened"]);
    }
}
