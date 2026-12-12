using System.Globalization;

namespace PhD.ProvAging.LoadDriver.Water;

/// <summary>
/// Arguments of the water workload (<c>--workload water</c>): the registry export (<c>--emit-devices-csv</c>) or
/// the stream (<c>--bootstrap</c>, <c>--scenario</c>, <c>--data</c>). <c>--seed</c>, when given, wins over the
/// scenario file.
/// </summary>
public sealed record WaterOptions(
    int Seed,
    string? EmitDevicesCsv,
    string Bootstrap = WaterOptions.DefaultBootstrap,
    string? Scenario = null,
    string DataDir = WaterOptions.DefaultDataDir,
    bool SeedGiven = false)
{
    public const int DefaultSeed = 12345;
    public const string DefaultBootstrap = "demo-kafka:29092";
    public const string DefaultDataDir = "/data";

    public static WaterOptions Parse(string[] args)
    {
        var values = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        for (var i = 0; i < args.Length; i += 2)
        {
            if (i + 1 >= args.Length || !args[i].StartsWith("--", StringComparison.Ordinal))
            {
                throw new ArgumentException($"Expected --name value pairs; got '{args[i]}'.");
            }
            values[args[i][2..]] = args[i + 1];
        }

        values.Remove("workload");
        var seed = DefaultSeed;
        var seedGiven = false;
        if (values.Remove("seed", out var seedText))
        {
            seed = int.Parse(seedText, CultureInfo.InvariantCulture);
            seedGiven = true;
        }
        values.Remove("emit-devices-csv", out var emit);
        values.Remove("scenario", out var scenario);
        var bootstrap = values.Remove("bootstrap", out var b) ? b : DefaultBootstrap;
        var dataDir = values.Remove("data", out var d) ? d : DefaultDataDir;
        if (values.Count > 0)
        {
            throw new ArgumentException($"Unknown argument --{values.Keys.First()} for --workload water.");
        }
        return new WaterOptions(seed, emit, bootstrap, scenario, dataDir, seedGiven);
    }
}
