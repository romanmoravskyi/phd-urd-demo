using System.Text.Json;
using System.Text.RegularExpressions;
using Demo.Web.Components;
using Xunit;

namespace Demo.Web.Tests;

/// <summary>
/// The shell: a header with five menu items, one level chip and the profile button; two themes on
/// colour tokens; the old addresses redirect; the local profile name.
/// </summary>
public sealed partial class ShellTests
{
    private static readonly string WebRoot = Path.Combine(TestHelpers.RepoRoot(), "src", "web");
    private static readonly string ComponentsDir = Path.Combine(WebRoot, "Components");

    private static string Read(params string[] parts) => File.ReadAllText(Path.Combine([WebRoot, .. parts]));

    private static Dictionary<string, string> Load(string lang) =>
        JsonSerializer.Deserialize<Dictionary<string, string>>(Read("I18n", $"{lang}.json")) ?? throw new InvalidOperationException(lang);

    [Fact]
    public void HeaderHasFiveMenuItemsOneLevelChipAndTheProfileButton()
    {
        var layout = Read("Components", "Layout", "MainLayout.razor");
        var items = NavItem().Matches(layout).Select(m => m.Groups[2].Value).ToArray();
        Assert.Equal(["/", "/devices", "/incidents", "/storage", "/settings"], items);
        Assert.Single(Regex.Matches(layout, "<LevelBadge "));
        Assert.Single(Regex.Matches(layout, "<ProfileMenu "));
        Assert.DoesNotContain("chip.backpressure", layout, StringComparison.Ordinal);
        Assert.DoesNotContain("<footer", layout, StringComparison.Ordinal);
    }

    [Fact]
    public void EveryMenuItemHasBothLanguages()
    {
        foreach (var lang in new[] { "en", "uk" })
        {
            var strings = Load(lang);
            foreach (var key in new[] { "overview", "devices", "incidents", "storage", "settings" })
            {
                Assert.True(strings.ContainsKey("nav." + key), $"{lang}: nav.{key}");
            }
        }
        Assert.Equal("Моніторинг водомережі", Load("uk")["app.name"]);
        foreach (var (k, v) in Load("uk").Where(kv => kv.Key.StartsWith("app.", StringComparison.Ordinal) || kv.Key.StartsWith("nav.", StringComparison.Ordinal)))
        {
            Assert.DoesNotContain("лічильник", v, StringComparison.OrdinalIgnoreCase);
        }
    }

    [Fact]
    public void LevelNamesAreTheDissertationTermsInLowerCase()
    {
        var uk = Load("uk");
        Assert.Equal("детальний", uk["level.DETAILED"]);
        Assert.Equal("зведений", uk["level.SUMMARY"]);
        Assert.Equal("без відстеження", uk["level.NONE"]);
        Assert.Equal("Рівень:", uk["chip.level"]);
        Assert.Contains("{code}", uk["chip.level.hint"], StringComparison.Ordinal);
        Assert.Contains("{code}", Load("en")["chip.level.hint"], StringComparison.Ordinal);
    }

    [Fact]
    public void LanguagesAreNamedEachInItsOwnLanguage()
    {
        foreach (var lang in new[] { "en", "uk" })
        {
            Assert.Equal("English", Load(lang)["lang.en"]);
            Assert.Equal("Українська", Load(lang)["lang.uk"]);
        }
    }

    [Fact]
    public void ColoursLiveOnlyInTheTwoThemeTokenBlocks()
    {
        var css = Read("wwwroot", "css", "app.css");
        css = CssComments().Replace(css, "");
        var blocks = css.Split('}');
        Assert.True(blocks.Length > 3);
        Assert.Contains("--canvas", blocks[0], StringComparison.Ordinal);
        Assert.Contains("--canvas", blocks[1], StringComparison.Ordinal);
        Assert.Contains("data-theme=\"dark\"", blocks[1], StringComparison.Ordinal);
        Assert.Contains("system-dark", blocks[1], StringComparison.Ordinal);
        foreach (var rest in blocks.Skip(2))
        {
            Assert.False(HexColour().IsMatch(rest), $"colour outside the token blocks: {rest.Trim()}");
        }
    }

    [Fact]
    public void EveryStyleSheetKeepsToTheTypeScale()
    {
        // 20 h1, 16 card title, 14 body, 13 caption, header and monospace, 12 micro; 40 only for the level code of Overview.
        // Nothing below 12: a screenshot printed at 16 cm keeps its labels readable
        int[] scale = [12, 13, 14, 16, 20, 40];
        var sheets = Directory.GetFiles(ComponentsDir, "*.razor.css", SearchOption.AllDirectories).Append(Path.Combine(WebRoot, "wwwroot", "css", "app.css"));
        foreach (var sheet in sheets)
        {
            foreach (Match m in FontSize().Matches(CssComments().Replace(File.ReadAllText(sheet), "")))
            {
                Assert.True(scale.Contains(int.Parse(m.Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture)), $"{Path.GetFileName(sheet)}: font-size {m.Groups[1].Value}px");
            }
        }
    }

    [Fact]
    public void SharedRulesAreDefinedOnceInTheAppStyleSheet()
    {
        var css = CssComments().Replace(Read("wwwroot", "css", "app.css"), "");
        var blocks = css.Split('}');
        Assert.Contains("--danger:", blocks[0], StringComparison.Ordinal);
        Assert.Contains("--danger:", blocks[1], StringComparison.Ordinal);
        foreach (var rule in new[] { ".chip", ".form-msg", ".input", ".select", ".field-error", ".chev", ".spacer", ".link-btn", ".stats", ".card.table-card", "tr.changed" })
        {
            Assert.Contains(rule, css, StringComparison.Ordinal);
        }
        foreach (var sheet in Directory.GetFiles(ComponentsDir, "*.razor.css", SearchOption.AllDirectories))
        {
            // a scoped sheet may place a shared element in its own layout, never restyle it at the top level
            var text = "\n" + CssComments().Replace(File.ReadAllText(sheet), "");
            foreach (var shared in new[] { "\n.form-msg", "\n.input", "\n.select", "\n.field-error", "\n.spacer", "\n.link-btn", "\n.chev", ".danger", "tr.changed", ".seg button" })
            {
                Assert.DoesNotContain(shared, text, StringComparison.Ordinal);
            }
        }
        foreach (var dead in new[] { ".count-pill", ".alert-dot", ".kv-grid", ".pair", ".feed-down", ".lvl.meta", "tr.far", ".bar-cell", ".alerts-grid", ".card-label", ".small", ".num-input", ".zone-filter", ".tag", ".grid-card", ".status-line", ".card.reason" })
        {
            Assert.DoesNotContain(dead, css, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void StatesDrawTheirOwnCardAndDialogsCanBeDestructive()
    {
        var panel = Read("Components", "Shared", "StatePanel.razor");
        Assert.Contains("card state-card", panel, StringComparison.Ordinal);
        Assert.Contains("public bool Bare", panel, StringComparison.Ordinal);
        Assert.DoesNotContain("FluentMessageBar", panel, StringComparison.Ordinal);
        var dialog = Read("Components", "Shared", "ConfirmDialog.razor");
        Assert.Contains("public bool Danger", dialog, StringComparison.Ordinal);
        Assert.Contains("class=\"body\"", dialog, StringComparison.Ordinal);
        // the profile name is asked through the same dialog, not a hand-written copy
        var profile = Read("Components", "Shared", "ProfileMenu.razor");
        Assert.Contains("<ConfirmDialog ", profile, StringComparison.Ordinal);
        Assert.DoesNotContain("class=\"dialog\"", profile, StringComparison.Ordinal);
    }

    [Fact]
    public void ThemeIsStoredUnderOneNameAndSetBeforeBlazorStarts()
    {
        Assert.Contains("StorageName=\"demo-theme\"", Read("Components", "Layout", "MainLayout.razor"), StringComparison.Ordinal);
        Assert.Contains("'demo-theme'", Read("wwwroot", "js", "app.js"), StringComparison.Ordinal);
        var app = Read("Components", "App.razor");
        var head = app[..app.IndexOf("</head>", StringComparison.Ordinal)];
        Assert.Contains("js/app.js", head, StringComparison.Ordinal);
    }

    [Fact]
    public void SharedStatesShowARingNotGreyBars()
    {
        foreach (var dir in new[] { "Shared", "Layout" })
        {
            foreach (var file in Directory.GetFiles(Path.Combine(ComponentsDir, dir), "*.razor"))
            {
                Assert.DoesNotContain("FluentSkeleton", File.ReadAllText(file), StringComparison.Ordinal);
            }
        }
    }

    [Fact]
    public void OldAddressesRedirect()
    {
        var redirects = Read("Components", "Pages", "Redirects.razor");
        Assert.Contains("@page \"/system\"", redirects, StringComparison.Ordinal);
        Assert.Contains("@page \"/readings\"", redirects, StringComparison.Ordinal);
        foreach (var file in Directory.GetFiles(Path.Combine(ComponentsDir, "Pages"), "*.razor").Where(f => !f.EndsWith("Redirects.razor", StringComparison.Ordinal)))
        {
            var text = File.ReadAllText(file);
            Assert.DoesNotContain("@page \"/system\"", text, StringComparison.Ordinal);
            Assert.DoesNotContain("@page \"/readings\"", text, StringComparison.Ordinal);
        }
        Assert.False(File.Exists(Path.Combine(ComponentsDir, "Pages", "ReadingsPage.razor")));
    }

    [Theory]
    [InlineData("/sensors", "/devices")]
    [InlineData("/sensors/urn:dev:mac:6ED9C3F6A390", "/devices")]
    [InlineData("/readings", "/devices")]
    [InlineData("/alerts", "/incidents")]
    [InlineData("/alerts/a-17", "/incidents")]
    [InlineData("/system", "/")]
    public void TheMeterAddressesLeadToTheWaterScreens(string path, string target) =>
        Assert.Equal(target, Demo.Web.Components.Pages.Redirects.Target(path));

    [Fact]
    public void TheMeterScreensAndServicesAreGone()
    {
        foreach (var page in new[] { "SensorsPage", "SensorDetailPage", "AlertsPage", "AlertDetailPage" })
        {
            Assert.False(File.Exists(Path.Combine(ComponentsDir, "Pages", page + ".razor")), page);
        }
        foreach (var dir in new[] { "Sensors", "Alerts", "Readings" })
        {
            Assert.False(Directory.Exists(Path.Combine(WebRoot, dir)) && Directory.GetFiles(Path.Combine(WebRoot, dir)).Length > 0, dir);
        }
        var redirects = Read("Components", "Pages", "Redirects.razor");
        foreach (var route in new[] { "/sensors", "/sensors/{*rest}", "/alerts", "/alerts/{*rest}" })
        {
            Assert.Contains($"@page \"{route}\"", redirects, StringComparison.Ordinal);
        }
        foreach (var lang in new[] { "en", "uk" })
        {
            Assert.DoesNotContain(Load(lang).Keys, k => k is "nav.sensors" or "nav.alerts" || k.StartsWith("meterList.", StringComparison.Ordinal)
                || k.StartsWith("meterCard.", StringComparison.Ordinal) || k.StartsWith("alertList.", StringComparison.Ordinal) || k.StartsWith("alertCard.", StringComparison.Ordinal)
                || k.StartsWith("facility.", StringComparison.Ordinal) || k.StartsWith("region", StringComparison.Ordinal) || k.StartsWith("location", StringComparison.Ordinal)
                || k is "unit.W" or "unit.kW" or "unit.kWh");
        }
        Assert.Equal("provenance-detailed-ep-*", new DemoOptions().DetailedPattern);
    }

    [Theory]
    [InlineData("Оператор", "О")]
    [InlineData("  роман ", "Р")]
    [InlineData("operator", "O")]
    [InlineData("", "")]
    public void TheCircleShowsTheFirstLetter(string name, string initial) => Assert.Equal(initial, ProfileState.Initial(name));

    [Fact]
    public void ABlankNameMeansTheDefaultAndALongOneIsCut()
    {
        var p = new ProfileState();
        Assert.Equal("", p.SetName("   "));
        Assert.Null(p.Name);
        Assert.True(p.Loaded);
        Assert.Equal(ProfileState.MaxNameLength, p.SetName(new string('a', 100)).Length);
        Assert.Equal("Роман", p.SetName(" Роман "));
    }

    [Fact]
    public void ChangingTheThemeNotifiesOnce()
    {
        var p = new ProfileState();
        var calls = 0;
        p.Changed += () => calls++;
        p.Theme = Microsoft.FluentUI.AspNetCore.Components.DesignThemeModes.Dark;
        p.Theme = Microsoft.FluentUI.AspNetCore.Components.DesignThemeModes.Dark;
        Assert.Equal(1, calls);
    }

    [GeneratedRegex(@"\(""(\w+)"", ""(/[^""]*)""\)")]
    private static partial Regex NavItem();

    [GeneratedRegex(@"/\*.*?\*/", RegexOptions.Singleline)]
    private static partial Regex CssComments();

    [GeneratedRegex(@"font-size:\s*(\d+)px")]
    private static partial Regex FontSize();

    [GeneratedRegex(@"#[0-9a-fA-F]{3,8}\b")]
    private static partial Regex HexColour();
}
