using Microsoft.FluentUI.AspNetCore.Components;

namespace Demo.Web.Components;

/// <summary>
/// The local operator profile of one browser circuit (scoped): the name shown in the profile circle
/// and the theme mode. There is no sign-in; the name lives only in this browser, in the "profile"
/// cookie, and the theme in localStorage["demo-theme"] (kept by FluentDesignTheme itself). Components
/// re-render on <see cref="Changed"/>.
/// </summary>
public sealed class ProfileState
{
    /// <summary>The longest name kept; the circle shows only its first letter.</summary>
    public const int MaxNameLength = 40;

    /// <summary>The operator name, or null for the default name of the current language.</summary>
    public string? Name { get; private set; }

    /// <summary>True once the name has been read from the browser.</summary>
    public bool Loaded { get; private set; }

    public DesignThemeModes Theme
    {
        get;
        set
        {
            if (field != value)
            {
                field = value;
                Changed?.Invoke();
            }
        }
    } = DesignThemeModes.System;

    public event Action? Changed;

    /// <summary>Sets the name; blank means the default name. Returns the value to store (empty for the default).</summary>
    public string SetName(string? name)
    {
        var trimmed = Normalize(name);
        Name = trimmed;
        Loaded = true;
        Changed?.Invoke();
        return trimmed ?? "";
    }

    /// <summary>The first letter of the name, upper case, for the profile circle.</summary>
    public static string Initial(string name)
    {
        var trimmed = name.Trim();
        return trimmed.Length == 0 ? "" : char.ToUpperInvariant(trimmed[0]).ToString();
    }

    internal static string? Normalize(string? name)
    {
        var trimmed = name?.Trim();
        if (string.IsNullOrEmpty(trimmed))
        {
            return null;
        }
        return trimmed.Length > MaxNameLength ? trimmed[..MaxNameLength] : trimmed;
    }
}
