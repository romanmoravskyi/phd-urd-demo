using Demo.Contracts;
using PhD.ProvAging.LoadDriver.Water;
using Xunit;

namespace Demo.Generator.Tests;

public class RegistryBuilderTests
{
    private static readonly IReadOnlyList<DeviceRow> Rows = RegistryBuilder.Build(WaterOptions.DefaultSeed);

    private static string RepoFile(string name)
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "Demo.slnx")))
        {
            dir = dir.Parent;
        }
        return Path.Combine(dir?.FullName ?? throw new FileNotFoundException("Demo.slnx"), "data", name);
    }

    [Fact]
    public void CountsMatchTheNetwork()
    {
        Assert.Equal(480, Rows.Count);
        Assert.Equal(60, Rows.Count(r => r.TypeId == "FM-IN"));
        Assert.Equal(60, Rows.Count(r => r.TypeId == "PT-IN"));
        Assert.Equal(360, Rows.Count(r => r.TypeId == "PT-NET"));
        Assert.Equal(6, Rows.Select(r => r.DistrictId).Distinct().Count());
        Assert.Equal(60, Rows.Select(r => r.ZoneId).Distinct().Count());
        Assert.Equal(180, Rows.Select(r => r.SectionId).Distinct().Count());
        Assert.Equal(480, Rows.Select(r => r.DeviceId).Distinct().Count());
        Assert.All(Rows.GroupBy(r => r.ZoneId), g => Assert.Equal(8, g.Count()));
    }

    [Fact]
    public void ZoneAndDistrictFollowTheNaming()
    {
        var p = Rows.Single(r => r.DeviceId == "P-017-5");
        Assert.Equal("02", p.DistrictId);
        Assert.Equal("017", p.ZoneId);
        Assert.Equal("017-2", p.SectionId);
        Assert.Equal("PT-NET", p.TypeId);
        Assert.Equal("01", Rows.Single(r => r.DeviceId == "F-001").DistrictId);
        Assert.Equal("06", Rows.Single(r => r.DeviceId == "F-060").DistrictId);
        Assert.Equal("017-1", Rows.Single(r => r.DeviceId == "F-017").SectionId);
        Assert.Equal("017-1", Rows.Single(r => r.DeviceId == "P-017-0").SectionId);
        Assert.Equal("017-3", Rows.Single(r => r.DeviceId == "P-017-6").SectionId);
        Assert.Equal("031-3", Rows.Single(r => r.DeviceId == "P-031-5").SectionId);
    }

    [Fact]
    public void VersionAndCorrectionsAreInRange()
    {
        Assert.All(Rows, r =>
        {
            Assert.Equal(41, r.Version);
            Assert.Equal(RegistryBuilder.ValidFrom, r.ValidFrom);
            Assert.True(r.Active);
            Assert.InRange(r.CalibrationOffset, -0.03, 0.03);
        });
        Assert.Contains(Rows, r => r.CalibrationOffset != 0);
        Assert.All(Rows.Where(r => r.TypeId == "FM-IN"), r => Assert.Equal(0, r.CalibrationOffset));
    }

    [Fact]
    public void SameSeedSameRowsOtherSeedOtherRows()
    {
        Assert.Equal(Rows, RegistryBuilder.Build(WaterOptions.DefaultSeed));
        Assert.NotEqual(Rows, RegistryBuilder.Build(WaterOptions.DefaultSeed + 1));
    }

    [Fact]
    public void TypesMatchTheContract()
    {
        Assert.Equal(
            [
                new DeviceTypeRow("FM-IN", "flow", "l/s", "m3/h", 3.6, 0, 400),
                new DeviceTypeRow("PT-IN", "pressure", "bar", "bar", 1, 0, 16),
                new DeviceTypeRow("PT-NET", "pressure", "Pa", "bar", 0.00001, 0, 16)
            ],
            DeviceTypeCsv.Parse(RegistryBuilder.DeviceTypesCsv()));
    }

    [Fact]
    public async Task CommittedFilesEqualTheModeOutput()
    {
        var dir = Path.Combine(Path.GetTempPath(), "demo-registry-" + Guid.NewGuid().ToString("N"));
        try
        {
            var path = Path.Combine(dir, "devices.csv");
            var code = await WaterProgram.RunAsync(["--workload", "water", "--seed", WaterOptions.DefaultSeed.ToString(), "--emit-devices-csv", path]);
            Assert.Equal(0, code);
            Assert.Equal(File.ReadAllText(RepoFile("devices.csv")), File.ReadAllText(path));
            Assert.Equal(File.ReadAllText(RepoFile("device-types.csv")), File.ReadAllText(Path.Combine(dir, "device-types.csv")));
            Assert.Equal(Rows, DeviceCsv.Parse(File.ReadAllText(path)));
            Assert.DoesNotContain('\r', File.ReadAllText(path));
        }
        finally
        {
            if (Directory.Exists(dir))
            {
                Directory.Delete(dir, true);
            }
        }
    }

    [Fact]
    public void UnknownWaterArgumentIsRejected()
    {
        Assert.Throws<ArgumentException>(() => WaterOptions.Parse(["--workload", "water", "--bogus", "1"]));
    }
}
