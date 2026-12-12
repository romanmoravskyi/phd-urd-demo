namespace PhD.ProvAging.LoadDriver.Water;

/// <summary>
/// The daily demand curve of the water network. One simulated hour lasts one real minute, so a day is 24 minutes.
/// Demand s(h) lies in [-1, 1]: peaks near 7 and 19 o'clock (morning and evening), the minimum near 3 o'clock.
/// Two harmonics, 24 h and 12 h. Pressure falls and flow rises with demand.
/// </summary>
public static class DiurnalCurve
{
    /// <summary>One simulated hour in real milliseconds.</summary>
    public const long SimulatedHourMs = 60_000;

    private const double PhaseOf24h = 18.0;
    private const double PhaseOf12h = 6.5;
    private const double Weight12h = 0.36;

    private static readonly (double Min, double Max) Range = ScanRange();

    /// <summary>Demand at a simulated hour of the day (any real number; taken modulo 24).</summary>
    public static double Demand(double hour)
    {
        var scaled = (Raw(hour) - Range.Min) / (Range.Max - Range.Min);
        return 2 * scaled - 1;
    }

    private static double Raw(double hour) =>
        Math.Cos(2 * Math.PI * (hour - PhaseOf24h) / 24.0)
        + Weight12h * Math.Cos(2 * Math.PI * (hour - PhaseOf12h) / 12.0);

    private static (double Min, double Max) ScanRange()
    {
        var min = double.MaxValue;
        var max = double.MinValue;
        for (var i = 0; i < 24 * 600; i++)
        {
            var v = Raw(i / 600.0);
            min = Math.Min(min, v);
            max = Math.Max(max, v);
        }
        return (min, max);
    }
}
