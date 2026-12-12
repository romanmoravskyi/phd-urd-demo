using System.Text.Json;
using System.Text.RegularExpressions;
using Demo.Web.I18n;
using Xunit;

namespace Demo.Web.Tests;

/// <summary>
/// Rule 4 of CONTRIBUTING.md: both translation files carry the same keys, every key a page asks for
/// exists, and no page holds literal visible text.
/// </summary>
public sealed partial class I18nTests
{
    private static readonly string WebRoot = Path.Combine(TestHelpers.RepoRoot(), "src", "web");
    private static readonly string I18nDir = Path.Combine(WebRoot, "I18n");
    private static readonly string ComponentsDir = Path.Combine(WebRoot, "Components");

    private static Dictionary<string, string> Load(string lang)
    {
        var text = File.ReadAllText(Path.Combine(I18nDir, $"{lang}.json"));
        return JsonSerializer.Deserialize<Dictionary<string, string>>(text) ?? throw new InvalidOperationException(lang);
    }

    private static IEnumerable<string> RazorFiles() => Directory.GetFiles(ComponentsDir, "*.razor", SearchOption.AllDirectories);

    [Fact]
    public void EnglishAndUkrainianHaveTheSameKeys()
    {
        var en = Load("en");
        var uk = Load("uk");
        Assert.Empty(en.Keys.Except(uk.Keys));
        Assert.Empty(uk.Keys.Except(en.Keys));
    }

    [Fact]
    public void NoPageShowsTheManufacturer()
    {
        // The registry keeps the manufacturer (FLAG ID) in the data and the API; no page renders it.
        foreach (var file in RazorFiles())
        {
            Assert.DoesNotContain("Manufacturer", File.ReadAllText(file), StringComparison.OrdinalIgnoreCase);
        }
        foreach (var lang in Translations.Supported)
        {
            Assert.DoesNotContain(Load(lang).Keys, k => k.Contains("manufacturer", StringComparison.OrdinalIgnoreCase));
        }
    }

    [Fact]
    public void NoTranslationIsEmpty()
    {
        foreach (var lang in Translations.Supported)
        {
            foreach (var (k, v) in Load(lang))
            {
                Assert.False(string.IsNullOrWhiteSpace(v), $"{lang}: {k} is empty");
            }
        }
    }

    [Fact]
    public void EveryLiteralKeyInPagesExists()
    {
        var en = Load("en");
        foreach (var file in RazorFiles())
        {
            var code = File.ReadAllText(file);
            foreach (Match m in TCallLiteral().Matches(code))
            {
                Assert.True(en.ContainsKey(m.Groups[1].Value), $"{Path.GetFileName(file)}: key {m.Groups[1].Value} missing in en.json");
            }
            foreach (Match m in TCallPrefix().Matches(code))
            {
                var prefix = m.Groups[1].Value;
                Assert.True(en.Keys.Any(k => k.StartsWith(prefix, StringComparison.Ordinal)), $"{Path.GetFileName(file)}: no key starts with {prefix}");
            }
        }
    }

    [Fact]
    public void EveryCountKeyInPagesHasAllPluralForms()
    {
        var files = new[] { Load("en"), Load("uk") };
        var found = 0;
        foreach (var file in RazorFiles())
        {
            foreach (Match m in TCountLiteral().Matches(File.ReadAllText(file)))
            {
                found++;
                foreach (var form in new[] { "one", "few", "many" })
                {
                    var key = $"{m.Groups[1].Value}.{form}";
                    Assert.All(files, f => Assert.True(f.ContainsKey(key), $"{Path.GetFileName(file)}: key {key} missing"));
                }
            }
        }
        Assert.True(found > 0);
    }

    [Fact]
    public void PagesCarryNoLiteralText()
    {
        foreach (var file in RazorFiles())
        {
            var markup = File.ReadAllText(file);
            var at = markup.IndexOf("@code", StringComparison.Ordinal);
            if (at >= 0)
            {
                markup = markup[..at];
            }
            markup = RazorComments().Replace(markup, "");
            markup = Directives().Replace(markup, "");
            markup = RazorExpressions().Replace(markup, "");
            markup = Attributes().Replace(markup, "");
            foreach (var line in Tags().Replace(markup, "\n").Split('\n'))
            {
                var trimmed = line.Trim();
                if (trimmed.Length == 0 || trimmed.StartsWith('@') || trimmed.StartsWith('{') || trimmed.StartsWith('}') || trimmed.StartsWith("var ", StringComparison.Ordinal))
                {
                    continue;
                }
                Assert.False(Letters().IsMatch(trimmed), $"{Path.GetFileName(file)}: literal text '{trimmed}'");
            }
        }
    }

    [Fact]
    public void NoVisibleAttributeHoldsLiteralText()
    {
        foreach (var file in RazorFiles())
        {
            foreach (Match m in VisibleAttributes().Matches(File.ReadAllText(file)))
            {
                Assert.False(Letters().IsMatch(m.Groups[2].Value), $"{Path.GetFileName(file)}: literal {m.Groups[1].Value}=\"{m.Groups[2].Value}\"");
            }
        }
    }

    [Fact]
    public void ApiCodesUsedByPagesHaveTranslations()
    {
        var en = Load("en");
        foreach (var code in new[] { "unknown_action", "unknown_slowdown", "another_action_running", "action_failed", "generator_start_failed", "reset_script_missing", "reset_script_failed", "job_submit_failed", "invalid_settings", "scenario_running", "broker_unreachable" })
        {
            Assert.True(en.ContainsKey($"control.error.{code}"), code);
        }
        Assert.True(en.ContainsKey("storage.error.not_exportable"));
        foreach (var code in new[] { "another_action_running", "action_failed", "job_submit_failed", "invalid_settings" })
        {
            Assert.True(en.ContainsKey($"settings.level.applyError.{code}"), code);
        }
        // the window answers (contract 5.8): detailed, context and summary show the level word, none and pending their own line
        foreach (var answer in new[] { "none", "pending" })
        {
            Assert.True(en.ContainsKey($"answer.{answer}"), answer);
        }
        Assert.DoesNotContain(en.Keys, k => k.StartsWith("meta.", StringComparison.Ordinal));
        foreach (var level in new[] { "DETAILED", "CONTEXT", "SUMMARY", "NONE", "UNKNOWN" })
        {
            Assert.True(en.ContainsKey($"level.{level}"), level);
        }
    }

    [Fact]
    public void EveryKeyIsUsed()
    {
        // a key nothing asks for is an old screen's leftover: by its literal, by its count base, or by a prefix the code appends a code to
        var code = string.Join("\n", Directory.GetFiles(WebRoot, "*.*", SearchOption.AllDirectories)
            .Where(f => f.EndsWith(".razor", StringComparison.Ordinal) || f.EndsWith(".cs", StringComparison.Ordinal))
            .Where(f => !f.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.Ordinal) && !f.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}", StringComparison.Ordinal))
            .Select(File.ReadAllText));
        var prefixes = KeyPrefix().Matches(code).Select(m => m.Groups[1].Value).Distinct().ToList();
        foreach (var key in Load("en").Keys.Except(KeysForPendingPages))
        {
            var countBase = PluralSuffix().Replace(key, "");
            var used = code.Contains($"\"{key}\"", StringComparison.Ordinal) || code.Contains($"\"{countBase}\"", StringComparison.Ordinal)
                || prefixes.Any(p => key.StartsWith(p, StringComparison.Ordinal));
            Assert.True(used, $"{key} is not used by any page");
        }
    }

    // Keys added ahead of the pages of the UI consistency pass (2026-12-04). Package B (list pages) and
    // package C (incident card, Settings, Stand) start using them; remove each one here once a page asks for it.
    private static readonly string[] KeysForPendingPages = [];

    [Fact]
    public void OneLineStatesEndWithoutAFullStop()
    {
        foreach (var lang in Translations.Supported)
        {
            // the empty and no-match lines of the state panels; field errors (".error.") are sentences of their own
            foreach (var (k, v) in Load(lang).Where(kv => !kv.Key.Contains(".error.", StringComparison.Ordinal)
                && (kv.Key.EndsWith(".empty", StringComparison.Ordinal) || kv.Key.EndsWith(".noMatch", StringComparison.Ordinal))))
            {
                Assert.False(v.EndsWith('.'), $"{lang}.json {k}: '{v}' ends with a full stop");
            }
        }
    }

    [Fact]
    public void UkrainianValuesHaveNoLatinWords()
    {
        // Ukrainian screens carry Ukrainian terms and units; the names below are proper names
        var allowed = new[] { "Flink", "English" };
        foreach (var (k, v) in Load("uk"))
        {
            foreach (Match m in LatinWord().Matches(Placeholders().Replace(v, "")))
            {
                Assert.True(allowed.Contains(m.Value), $"uk.json {k}: '{v}' carries '{m.Value}'");
            }
            foreach (var banned in new[] { "сповіщ", "тривог", "регіон" })
            {
                Assert.False(v.Contains(banned, StringComparison.OrdinalIgnoreCase), $"uk.json {k}: '{v}' carries '{banned}'");
            }
        }
    }

    [Fact]
    public void NoScreenClaimsSpeedNoveltyOrConfirmation()
    {
        // the honesty limits of the plan: no "faster", "first", "unchanged" or "confirms" on any screen, in either language
        var banned = new Dictionary<string, string[]>
        {
            ["uk"] = ["швидше", "вперше", "незмінн", "підтверджу"],
            ["en"] = ["faster", "first", "unchanged", "confirms"]
        };
        foreach (var (lang, words) in banned)
        {
            foreach (var (k, v) in Load(lang))
            {
                foreach (var word in words)
                {
                    Assert.False(v.Contains(word, StringComparison.OrdinalIgnoreCase), $"{lang}.json {k}: '{v}' carries '{word}'");
                }
            }
        }
    }

    [Fact]
    public void LevelAndStateWordsAreLowercaseInBothLanguages()
    {
        foreach (var lang in Translations.Supported)
        {
            foreach (var (k, v) in Load(lang).Where(kv => kv.Key.StartsWith("level.", StringComparison.Ordinal) || kv.Key.StartsWith("storage.stage.", StringComparison.Ordinal)))
            {
                Assert.True(char.IsLower(v[0]), $"{lang}.json {k}: '{v}' starts with a capital");
            }
        }
    }

    [Fact]
    public void NoDemoWordingInTheMainPages()
    {
        // the main interface must read as a utility's system; demo wording lives in the control.* keys (the Stand page) only
        var en = Load("en");
        Assert.Contains(en.Keys, k => k.StartsWith("control.", StringComparison.Ordinal));
        foreach (var (k, v) in en.Where(kv => !kv.Key.StartsWith("control.", StringComparison.Ordinal)))
        {
            foreach (var banned in new[] { "demo", "scenario", "synthes", "engineering feature", "not part of the method" })
            {
                Assert.False(v.Contains(banned, StringComparison.OrdinalIgnoreCase), $"en.json {k}: '{v}' carries '{banned}'");
            }
        }
    }

    [Fact]
    public void OnlyTheStandPageAsksForTheControlKeys()
    {
        var users = RazorFiles().Where(f => File.ReadAllText(f).Contains("\"control.", StringComparison.Ordinal)).Select(f => Path.GetFileName(f)!).Order().ToArray();
        Assert.Equal(["ControlPage.razor", "StandCard.razor"], users);
    }

    [Fact]
    public void TheStandWordsCarryTheDemoWordingInBothLanguages()
    {
        var en = Load("en");
        var uk = Load("uk");
        Assert.Equal("Stand", en["control.title"]);
        Assert.Equal("Стенд", uk["control.title"]);
        Assert.Equal(["Порив", "Несправність сенсора", "Два інциденти", "Зупинити сценарій"],
            new[] { "burst", "sensor-fault", "two-incidents", "stop" }.Select(e => uk[$"control.scenario.{e}"]));
        Assert.Equal("Burst", en["control.scenario.burst"]);
    }

    [Fact]
    public void TheSealAndAgingHelpTextsAreThePlannedOnes()
    {
        var uk = Load("uk");
        Assert.Equal("Кожен епізод детального збирання зони пишеться в окремий індекс. Індекс закривається, коли всі підзадачі повідомили кількість документів епізоду, завершено контрольну точку, а документів у індексі не менше за суму: запис блокується, сегменти зливаються.", uk["settings.seal.help"]);
        foreach (var stage in new[] { "детальні", "зведені", "агреговані", "запис аудиту" })
        {
            Assert.Contains(stage, uk["settings.aging.help"], StringComparison.Ordinal);
        }
        foreach (var lang in new[] { Load("en"), uk })
        {
            Assert.DoesNotContain(lang["settings.aging.help"].Split(' ', ',', '.', ':'), w => w is "хвилин" or "годин" or "днів" or "minutes" or "hours" or "days" || (w is not ("D1" or "D2" or "D3") && w.Any(char.IsDigit)));
        }
    }

    [Fact]
    public void TranslationsFillPlaceholdersAndMarkMissingKeys()
    {
        var t = new Translations(I18nDir);
        Assert.Equal("6 of 7", t.Get("en", "overview.stat.servicesValue", new Dictionary<string, string?> { ["up"] = "6", ["total"] = "7" }));
        Assert.Equal("[no.such.key]", t.Get("uk", "no.such.key"));
        Assert.Equal("en", Translations.Normalize("fr"));
        Assert.Equal("uk", Translations.Normalize("uk"));
    }

    [GeneratedRegex(@"\bT\(""([^""]+)""[,)]")]
    private static partial Regex TCallLiteral();

    [GeneratedRegex(@"\bTCount\(""([^""]+)"",")]
    private static partial Regex TCountLiteral();

    [GeneratedRegex(@"\bT\(""([^""]+)"" \+")]
    private static partial Regex TCallPrefix();

    [GeneratedRegex(@"@\*.*?\*@", RegexOptions.Singleline)]
    private static partial Regex RazorComments();

    [GeneratedRegex(@"^\s*(@(page|using|inject|inherits|layout|implements|attribute|foreach|if|for|while|switch)\b|else\b|case\b)[^\n]*$", RegexOptions.Multiline)]
    private static partial Regex Directives();

    [GeneratedRegex(@"@\((?:[^()]|(?<o>\()|(?<-o>\)))*(?(o)(?!))\)|@[A-Za-z_][\w.]*(\s*\((?:[^()]|(?<o>\()|(?<-o>\)))*(?(o)(?!))\))?")]
    private static partial Regex RazorExpressions();

    [GeneratedRegex(@"\s[\w:@.-]+=""[^""]*""")]
    private static partial Regex Attributes();

    [GeneratedRegex("<[^>]+>")]
    private static partial Regex Tags();

    [GeneratedRegex(@"\s(Label|Title|Placeholder|Text|Header|CheckedMessage|UncheckedMessage)=""([^""@]*)""")]
    private static partial Regex VisibleAttributes();

    [GeneratedRegex(@"\p{L}")]
    private static partial Regex Letters();

    [GeneratedRegex(@"""([A-Za-z][\w.]*)"" \+")]
    private static partial Regex KeyPrefix();

    [GeneratedRegex(@"\.(one|few|many)$")]
    private static partial Regex PluralSuffix();

    [GeneratedRegex(@"\{\w+\}")]
    private static partial Regex Placeholders();

    [GeneratedRegex(@"[A-Za-z]{2,}")]
    private static partial Regex LatinWord();
}
