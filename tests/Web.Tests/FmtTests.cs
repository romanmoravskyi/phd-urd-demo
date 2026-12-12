using Demo.Web.I18n;
using Xunit;

namespace Demo.Web.Tests;

/// <summary>The shared formatting: fixed decimals, the Ukrainian number and date shapes, units, ranges and badges.</summary>
public sealed class FmtTests
{
    [Fact]
    public void NumbersKeepTheirDecimalsSoColumnsAlign()
    {
        Assert.Equal("637.0", Fmt.Num(637d, "en"));
        Assert.Equal("1,234.5", Fmt.Num(1234.5, "en"));
        Assert.Equal("1 234,5", Fmt.Num(1234.5, "uk"));
        Assert.Equal("0.000", Fmt.Num(0d, "en", 3));
        Assert.Equal("502 450", Fmt.Num(502450L, "uk"));
        Assert.Equal("4 440", Fmt.Int(4440, "uk"));
        Assert.Equal("4,440", Fmt.Int(4440, "en"));
        Assert.Equal(Fmt.Dash, Fmt.Num((double?)null, "en"));
    }

    [Fact]
    public void UkrainianNumbersNeverBreakAtTheThousands() =>
        Assert.DoesNotContain(' ', Fmt.Num(52340.2, "uk"));

    [Fact]
    public void DatesFollowTheLanguage()
    {
        Assert.Equal("19.01.2012", Fmt.Date("2012-01-19", "uk"));
        Assert.Equal("2012-01-19", Fmt.Date("2012-01-19", "en"));
        Assert.Equal("19/01/2012", Fmt.Date("19/01/2012", "uk"));
        Assert.Equal(Fmt.Dash, Fmt.Date(null, "uk"));
    }

    [Fact]
    public void PercentHasASpaceOnlyInUkrainian()
    {
        Assert.Equal("50 %", Fmt.Percent(50, "uk"));
        Assert.Equal("50%", Fmt.Percent(50, "en"));
    }

    [Fact]
    public void QuantityJoinsNumberAndUnitWithANoBreakSpace()
    {
        var t = new Translations(Path.Combine(TestHelpers.RepoRoot(), "src", "web", "I18n"));
        Assert.Equal("1 054,5 м³/год", Fmt.Quantity(1054.5, "m3h", t, "uk"));
        Assert.Equal("1,054.5 m³/h", Fmt.Quantity(1054.5, "m3h", t, "en"));
        Assert.Equal("3,98 бар", Fmt.Quantity(3.98, "bar", t, "uk", 2));
        Assert.Equal("700 мс", Fmt.Quantity(700, "ms", t, "uk", 0));
        Assert.Equal("3 дн.", Fmt.Quantity(3, "d", t, "uk", 0));
        Assert.Equal(Fmt.Dash, Fmt.Quantity(null, "bar", t, "uk"));
    }

    [Fact]
    public void RangeHasAnUnspacedDash() => Assert.Equal("272,7–382,5", Fmt.Range(272.7, 382.5, "uk"));

    [Fact]
    public void TimeFollowsTheLanguage()
    {
        var ms = new DateTimeOffset(2026, 11, 5, 22, 53, 52, TimeZoneInfo.Local.GetUtcOffset(new DateTime(2026, 11, 5, 22, 53, 52))).ToUnixTimeMilliseconds();
        Assert.Equal("2026-11-05 22:53:52", Fmt.Time(ms, "en"));
        Assert.Equal("05.11.2026 22:53:52", Fmt.Time(ms, "uk"));
        Assert.Equal(Fmt.Dash, Fmt.Time(null, "uk"));
    }

    [Fact]
    public void WindowDropsTheEndDateOnlyOnTheSameDay()
    {
        static long At(int day, int h, int m) =>
            new DateTimeOffset(2026, 11, day, h, m, 0, TimeZoneInfo.Local.GetUtcOffset(new DateTime(2026, 11, day, h, m, 0))).ToUnixTimeMilliseconds();
        Assert.Equal("05.11.2026 22:53:00–22:54:00", Fmt.Window(At(5, 22, 53), At(5, 22, 54), "uk"));
        Assert.Equal("2026-11-05 23:59:00–2026-11-06 00:00:00", Fmt.Window(At(5, 23, 59), At(6, 0, 0), "en"));
        Assert.Equal(Fmt.Dash, Fmt.Window(null, null, "uk"));
    }

    [Fact]
    public void TimeRangesHaveAnUnspacedDashAndARunningEnd()
    {
        static long At(int h, int m, int s) =>
            new DateTimeOffset(2026, 11, 5, h, m, s, TimeZoneInfo.Local.GetUtcOffset(new DateTime(2026, 11, 5, h, m, s))).ToUnixTimeMilliseconds();
        Assert.Equal("08:21:32–08:24:00", Fmt.ClockRange(At(8, 21, 32), At(8, 24, 0), "зараз"));
        Assert.Equal("08:21:32–зараз", Fmt.ClockRange(At(8, 21, 32), null, "зараз"));
        Assert.Equal(Fmt.Dash, Fmt.ClockRange(null, At(8, 24, 0), "now"));
        Assert.Equal("05.11.2026 08:21:32–05.11.2026 08:24:00", Fmt.TimeRange(At(8, 21, 32), At(8, 24, 0), "uk"));
    }

    [Theory]
    [InlineData(1, "one", "one")]
    [InlineData(2, "few", "many")]
    [InlineData(5, "many", "many")]
    [InlineData(11, "many", "many")]
    [InlineData(21, "one", "many")]
    [InlineData(22, "few", "many")]
    [InlineData(25, "many", "many")]
    [InlineData(12, "many", "many")]
    [InlineData(111, "many", "many")]
    [InlineData(0, "many", "many")]
    public void PluralFormFollowsTheLanguage(long n, string uk, string en)
    {
        Assert.Equal(uk, Fmt.PluralForm(n, "uk"));
        Assert.Equal(en, Fmt.PluralForm(n, "en"));
    }

    [Fact]
    public void UnknownCountTakesTheManyForm() => Assert.Equal("many", Fmt.PluralForm(null, "uk"));

    [Theory]
    [InlineData(1, "епізод · episode")]
    [InlineData(2, "епізоди · episodes")]
    [InlineData(5, "епізодів · episodes")]
    [InlineData(11, "епізодів · episodes")]
    [InlineData(21, "епізод · episodes")]
    [InlineData(22, "епізоди · episodes")]
    [InlineData(25, "епізодів · episodes")]
    public void CountStringsTakeTheRightNoun(long n, string expected)
    {
        var t = new Translations(Path.Combine(TestHelpers.RepoRoot(), "src", "web", "I18n"));
        var uk = new LangState(t);
        uk.Set("uk", notify: false);
        var en = new LangState(t);
        var p = new (string, object?)[] { ("n", n) };
        var ukNoun = uk.TCount("settings.aging.moved", n, p).Split(' ')[^1];
        var enNoun = en.TCount("settings.aging.moved", n, p).Split(' ')[^1];
        Assert.Equal(expected, $"{ukNoun} · {enNoun}");
    }

    [Fact]
    public void ListTimeDropsTheDateForToday()
    {
        var now = new DateTimeOffset(2026, 12, 2, 12, 0, 0, TimeZoneInfo.Local.GetUtcOffset(new DateTime(2026, 12, 2, 12, 0, 0)));
        var today = now.AddHours(-1).ToUnixTimeMilliseconds();
        var earlier = now.AddDays(-2).ToUnixTimeMilliseconds();
        Assert.Equal(Fmt.Clock(today), Fmt.ListTime(today, "uk", now));
        Assert.Equal(Fmt.Time(earlier, "uk"), Fmt.ListTime(earlier, "uk", now));
        Assert.Equal(Fmt.Dash, Fmt.ListTime(null, "en", now));
    }

    [Fact]
    public void BadgeCapsAtNinetyNine()
    {
        Assert.Equal("7", Fmt.Badge(7, "en"));
        Assert.Equal("99+", Fmt.Badge(502450, "uk"));
    }

    [Fact]
    public void ZoneIsAUtcOffset()
    {
        Assert.Equal("UTC+02:00", Fmt.Zone(TimeSpan.FromHours(2)));
        Assert.Equal("UTC−05:30", Fmt.Zone(TimeSpan.FromMinutes(-330)));
    }

    [Theory]
    [InlineData("inc-z017-0002", 2)]
    [InlineData("inc-z0170-12345", 12345)]
    [InlineData("z017-0002", null)]
    [InlineData("inc-z017", null)]
    [InlineData(null, null)]
    public void TheIncidentNumberIsReadFromTheIdentifier(string? id, int? seq) => Assert.Equal(seq, Fmt.IncidentSeq(id));
}
