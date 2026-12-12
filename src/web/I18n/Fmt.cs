using System.Globalization;

namespace Demo.Web.I18n;

/// <summary>
/// Formatting shared by the pages. Times are the laptop's local wall clock to the second:
/// "2026-11-05 22:53:52" in English, "05.11.2026 22:53:52" in Ukrainian; the zone is stated once
/// per screen (<see cref="Zone"/>). Numbers follow the language: "1,234.5" in English, "1 234,5" in
/// Ukrainian (decimal comma, a no-break space between thousands), always with the given number of
/// decimals so right-aligned columns line up; the web app runs with invariant globalization, so the
/// Ukrainian shape is produced by hand. A number and its unit are joined by a no-break space too, so
/// a narrow column never breaks them apart.
/// </summary>
public static class Fmt
{
    public const string Dash = "\u2014";

    /// <summary>The no-break space (U+00A0) between thousands and between a number and its unit.</summary>
    public const string Nbsp = "\u00a0";

    public static string Time(long? unixMs, string lang)
    {
        if (unixMs is null)
        {
            return Dash;
        }
        var local = DateTimeOffset.FromUnixTimeMilliseconds(unixMs.Value).ToLocalTime();
        return local.ToString(lang == "uk" ? "dd.MM.yyyy HH:mm:ss" : "yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
    }

    /// <summary>A time in a list row: the clock alone for today, the date and the clock for an earlier day.</summary>
    public static string ListTime(long? unixMs, string lang) => ListTime(unixMs, lang, DateTimeOffset.Now);

    internal static string ListTime(long? unixMs, string lang, DateTimeOffset now) =>
        unixMs is { } ms && DateTimeOffset.FromUnixTimeMilliseconds(ms).ToLocalTime().Date == now.ToLocalTime().Date ? Clock(ms) : Time(unixMs, lang);

    /// <summary>
    /// A time window in one cell: "05.11.2026 22:53:00–22:54:00" when both ends fall on the same local
    /// day, both full times otherwise, so a list column fits without cutting either end.
    /// </summary>
    public static string Window(long? from, long? to, string lang)
    {
        if (from is null || to is null)
        {
            return from is null && to is null ? Dash : $"{Time(from, lang)}–{Time(to, lang)}";
        }
        var start = DateTimeOffset.FromUnixTimeMilliseconds(from.Value).ToLocalTime();
        var end = DateTimeOffset.FromUnixTimeMilliseconds(to.Value).ToLocalTime();
        return start.Date == end.Date ? $"{Time(from, lang)}–{Clock(to.Value)}" : $"{Time(from, lang)}–{Time(to, lang)}";
    }

    public static string Clock(long unixMs) =>
        DateTimeOffset.FromUnixTimeMilliseconds(unixMs).ToLocalTime().ToString("HH:mm:ss", CultureInfo.InvariantCulture);

    /// <summary>The local zone as a UTC offset, e.g. "UTC+02:00", for the one place a screen names it.</summary>
    public static string Zone() => Zone(TimeZoneInfo.Local.GetUtcOffset(DateTime.UtcNow));

    internal static string Zone(TimeSpan offset) =>
        "UTC" + (offset < TimeSpan.Zero ? "−" : "+") + offset.Duration().ToString(@"hh\:mm", CultureInfo.InvariantCulture);

    /// <summary>A number with exactly <paramref name="digits"/> decimals in the language's shape.</summary>
    public static string Num(double? value, string lang, int digits = 1)
    {
        if (value is null || double.IsNaN(value.Value))
        {
            return Dash;
        }
        var d = Math.Max(0, digits);
        var s = value.Value.ToString(d == 0 ? "#,##0" : "#,##0." + new string('0', d), CultureInfo.InvariantCulture);
        if (lang != "uk")
        {
            return s;
        }
        return s.Replace(",", Nbsp, StringComparison.Ordinal).Replace('.', ',');
    }

    public static string Num(long? value, string lang) => value is null ? Dash : Num((double)value.Value, lang, 0);

    public static string Int(long value, string lang) => Num((double)value, lang, 0);

    /// <summary>A registry date "yyyy-MM-dd": "19.01.2012" in Ukrainian, unchanged in English; any other shape as is.</summary>
    public static string Date(string? isoDate, string lang)
    {
        if (string.IsNullOrWhiteSpace(isoDate))
        {
            return Dash;
        }
        if (!DateOnly.TryParseExact(isoDate.Trim(), "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out var d))
        {
            return isoDate;
        }
        return d.ToString(lang == "uk" ? "dd.MM.yyyy" : "yyyy-MM-dd", CultureInfo.InvariantCulture);
    }

    /// <summary>A percentage: "50 %" in Ukrainian (no-break space), "50%" in English.</summary>
    public static string Percent(double? value, string lang, int digits = 0)
    {
        var n = Num(value, lang, digits);
        return n == Dash ? Dash : lang == "uk" ? n + Nbsp + "%" : n + "%";
    }

    /// <summary>
    /// A retention age from the rules file ("1d", "12h", "30m") as "1 d" / "1 дн."; the dash when it is missing or
    /// not a whole number with one of the units d, h, m. <paramref name="unit"/> turns a unit code (d, h, min) into its text.
    /// </summary>
    public static string Age(string? age, Func<string, string> unit, string lang)
    {
        var s = age?.Trim();
        if (string.IsNullOrEmpty(s) || s.Length < 2)
        {
            return Dash;
        }
        var code = s[^1] switch { 'd' => "d", 'h' => "h", 'm' => "min", _ => null };
        return code is not null && long.TryParse(s[..^1], NumberStyles.None, CultureInfo.InvariantCulture, out var n)
            ? Int(n, lang) + Nbsp + unit(code)
            : Dash;
    }

    /// <summary>A number and its unit, "1 054,5 Вт" / "1,054.5 W": the unit is the key unit.&lt;code&gt; of the language.</summary>
    public static string Quantity(double? value, string unit, Translations translations, string lang, int digits = 1)
    {
        var n = Num(value, lang, digits);
        return n == Dash ? Dash : n + Nbsp + translations.Get(lang, "unit." + unit);
    }

    /// <summary>
    /// The plural form a count takes, the suffix of a count key ("sensors.count.one"). Ukrainian has
    /// three: "one" for 1, 21, 101 (not 11); "few" for 2-4, 22-24 (not 12-14); "many" for the rest.
    /// English has two, singular for exactly 1 and plural otherwise; its keys carry the plural text
    /// under both "few" and "many", so the two files keep the same keys. An unknown count is "many".
    /// </summary>
    public static string PluralForm(long? n, string lang)
    {
        if (n is null)
        {
            return "many";
        }
        var abs = Math.Abs(n.Value);
        if (lang != "uk")
        {
            return abs == 1 ? "one" : "many";
        }
        var rem10 = abs % 10;
        var rem100 = abs % 100;
        return rem10 == 1 && rem100 != 11 ? "one"
            : rem10 is >= 2 and <= 4 && rem100 is not (>= 12 and <= 14) ? "few"
            : "many";
    }

    /// <summary>An unread count for a badge: "99+" above 99.</summary>
    public static string Badge(long value, string lang) => value > 99 ? "99+" : Int(value, lang);

    /// <summary>The sequence number of an incident of a zone, 2 for "inc-z017-0002"; null for an identifier of another shape.</summary>
    public static int? IncidentSeq(string? id)
    {
        var dash = id?.LastIndexOf('-') ?? -1;
        return id is not null && id.StartsWith("inc-z", StringComparison.Ordinal) && dash > 5
            && int.TryParse(id[(dash + 1)..], NumberStyles.None, CultureInfo.InvariantCulture, out var n) ? n : null;
    }

    public static string ShortId(string? id) =>
        id is { Length: > 13 } ? $"{id[..8]}…{id[^4..]}" : (string.IsNullOrEmpty(id) ? Dash : id);

    /// <summary>A value range with an unspaced en dash, "272.7–382.5".</summary>
    public static string Range(double? min, double? max, string lang, int digits = 1) =>
        min is null ? Dash : $"{Num(min, lang, digits)}–{Num(max, lang, digits)}";

    /// <summary>Two full times with an unspaced en dash, "05.11.2026 22:53:00–05.11.2026 23:10:00".</summary>
    public static string TimeRange(long? from, long? to, string lang) => $"{Time(from, lang)}–{Time(to, lang)}";

    /// <summary>
    /// A clock range with an unspaced en dash, "08:21:32–08:24:00". A range still running ends in
    /// <paramref name="running"/> (the page passes its "now" word: "08:21:32–зараз"); no start is a dash.
    /// </summary>
    public static string ClockRange(long? from, long? to, string running) =>
        from is not { } start ? Dash : $"{Clock(start)}–{(to is { } end ? Clock(end) : running)}";

    /// <summary>A browser datetime-local value (bound as an unspecified-kind DateTime) to Unix milliseconds, read as local time.</summary>
    public static long? ParseLocal(DateTime? value)
    {
        if (value is null)
        {
            return null;
        }
        var local = DateTime.SpecifyKind(value.Value, DateTimeKind.Local);
        return new DateTimeOffset(local).ToUnixTimeMilliseconds();
    }
}
