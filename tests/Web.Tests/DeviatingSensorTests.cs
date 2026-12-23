using System.Text.Json;
using Demo.Web.Incidents;
using Xunit;

namespace Demo.Web.Tests;

public sealed class DeviatingSensorTests
{
    private static object Pressure(string id, double? avg) => new { deviceId = id, kind = "pressure", avg };

    private static object Flow(string id, double avg) => new { deviceId = id, kind = "flow", avg };

    private static DeviatingSensor? Of(params object[] devices) => DeviatingSensor.Of(JsonSerializer.SerializeToElement(new { devices }));

    [Fact]
    public void TheSensorFurthestFromTheMedianIsNamedWithItsSignedDeviation()
    {
        var low = Of(Pressure("P-031-1", 4.0), Pressure("P-031-2", 4.1), Pressure("P-031-4", 3.0), Pressure("P-031-5", 3.9), Pressure("P-031-6", 4.0));
        var high = Of(Pressure("P-031-1", 4.0), Pressure("P-031-2", 5.0), Pressure("P-031-3", 3.9));

        Assert.Equal("P-031-4", low?.DeviceId);
        Assert.Equal(-25, low!.Pct, 6);
        Assert.Equal("P-031-2", high?.DeviceId);
        Assert.Equal(25, high!.Pct, 6);
    }

    [Fact]
    public void AnEvenNumberOfSensorsTakesTheMeanOfTheTwoMiddleValues()
    {
        var sensor = Of(Pressure("P-031-1", 3.0), Pressure("P-031-2", 3.9), Pressure("P-031-3", 4.1), Pressure("P-031-4", 4.2));

        Assert.Equal("P-031-1", sensor?.DeviceId);
        Assert.Equal(-25, sensor!.Pct, 6);
    }

    [Fact]
    public void FlowMetersAreIgnored()
    {
        var sensor = Of(Flow("F-031", 120), Pressure("P-031-1", 4.0), Pressure("P-031-2", 4.0), Pressure("P-031-4", 3.0));

        Assert.Equal("P-031-4", sensor?.DeviceId);
        Assert.Equal(-25, sensor!.Pct, 6);
    }

    [Fact]
    public void ASensorWithoutAnAverageIsLeftOut()
    {
        var sensor = Of(Pressure("P-031-0", null), Pressure("P-031-1", 4.0), Pressure("P-031-2", 4.0), Pressure("P-031-4", 3.0));

        Assert.Equal("P-031-4", sensor?.DeviceId);
        Assert.Null(Of(Pressure("P-031-0", null), Pressure("P-031-1", 4.0), Pressure("P-031-4", 3.0)));
    }

    [Fact]
    public void NothingIsNamedWhenNoSingleSensorStandsOut()
    {
        Assert.Null(Of(Pressure("P-031-1", 3.0), Pressure("P-031-2", 4.0), Pressure("P-031-3", 5.0)));
        Assert.Null(Of(Pressure("P-031-1", 4.0), Pressure("P-031-2", 4.0), Pressure("P-031-3", 4.0)));
        Assert.Null(Of(Pressure("P-031-1", 4.0), Pressure("P-031-2", 3.0)));
    }

    [Fact]
    public void AWindowWithoutDevicesNamesNothing()
    {
        Assert.Null(Of());
        Assert.Null(DeviatingSensor.Of(JsonSerializer.SerializeToElement(new { zoneId = "031" })));
        Assert.Null(DeviatingSensor.Of(default));
    }
}
