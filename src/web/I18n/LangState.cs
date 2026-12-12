namespace Demo.Web.I18n;

/// <summary>
/// The language of one browser circuit (scoped). The choice is kept in the "lang" cookie so a
/// reload keeps it; ?lang=uk in the URL overrides it for one load. Pages re-render on
/// <see cref="Changed"/>.
/// </summary>
public sealed class LangState(Translations translations)
{
    public string Current { get; private set; } = "en";

    public event Action? Changed;

    public void Set(string? lang, bool notify = true)
    {
        var next = Translations.Normalize(lang);
        if (next == Current)
        {
            return;
        }
        Current = next;
        if (notify)
        {
            Changed?.Invoke();
        }
    }

    /// <summary>The string for a key in the current language.</summary>
    public string T(string key) => translations.Get(Current, key);

    /// <summary>The string for a key with {name} placeholders filled from the pairs.</summary>
    public string T(string key, params (string Name, object? Value)[] parameters)
    {
        var map = new Dictionary<string, string?>();
        foreach (var (name, value) in parameters)
        {
            map[name] = value?.ToString();
        }
        return translations.Get(Current, key, map);
    }

    /// <summary>A count string: the key's plural form for <paramref name="count"/> ("key.one", "key.few", "key.many").</summary>
    public string TCount(string key, long? count, params (string Name, object? Value)[] parameters) =>
        T($"{key}.{Fmt.PluralForm(count, Current)}", parameters);

    public bool Has(string key) => translations.Has(Current, key);
}
