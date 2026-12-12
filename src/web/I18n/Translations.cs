using System.Text.Json;

namespace Demo.Web.I18n;

/// <summary>
/// The two translation files, I18n/en.json and I18n/uk.json, loaded once at startup (the
/// i18n rule in CONTRIBUTING.md). Every visible string of the web app is a key here; a missing key renders as the
/// key in brackets so it is visible during review.
/// </summary>
public sealed class Translations
{
    public static readonly string[] Supported = ["en", "uk"];

    private readonly Dictionary<string, Dictionary<string, string>> _byLang;

    public Translations(IHostEnvironment env) : this(Path.Combine(env.ContentRootPath, "I18n"))
    {
    }

    public Translations(string directory)
    {
        _byLang = [];
        foreach (var lang in Supported)
        {
            var path = Path.Combine(directory, lang + ".json");
            var text = File.Exists(path) ? File.ReadAllText(path) : "{}";
            _byLang[lang] = JsonSerializer.Deserialize<Dictionary<string, string>>(text) ?? [];
        }
    }

    public string Get(string lang, string key, IReadOnlyDictionary<string, string?>? parameters = null)
    {
        if (!_byLang.TryGetValue(lang, out var strings) || !strings.TryGetValue(key, out var s))
        {
            return $"[{key}]";
        }
        if (parameters is null)
        {
            return s;
        }
        foreach (var (k, v) in parameters)
        {
            s = s.Replace("{" + k + "}", v ?? "", StringComparison.Ordinal);
        }
        return s;
    }

    public bool Has(string lang, string key) => _byLang.TryGetValue(lang, out var strings) && strings.ContainsKey(key);

    public static string Normalize(string? lang) => lang is not null && Supported.Contains(lang) ? lang : "en";
}
