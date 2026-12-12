using Demo.Web.I18n;
using Demo.Web.Live;
using Microsoft.AspNetCore.Components;

namespace Demo.Web.Components;

/// <summary>
/// Base of every page and shared component: T(key) for strings, re-render on a language switch,
/// and an optional subscription to the live event hub that re-renders on the circuit.
/// </summary>
public abstract class LocalizedComponent : ComponentBase, IDisposable
{
    private IDisposable? _subscription;
    private bool _disposed;

    [Inject]
    protected LangState Lang { get; set; } = default!;

    [Inject]
    protected EventHub Hub { get; set; } = default!;

    protected string T(string key) => Lang.T(key);

    protected string T(string key, params (string Name, object? Value)[] parameters) => Lang.T(key, parameters);

    protected string TCount(string key, long? count, params (string Name, object? Value)[] parameters) => Lang.TCount(key, count, parameters);

    protected string Num(double? value, int digits = 1) => Fmt.Num(value, Lang.Current, digits);

    protected string Num(long? value) => Fmt.Num(value, Lang.Current);

    protected string Range(double? min, double? max, int digits = 1) => Fmt.Range(min, max, Lang.Current, digits);

    protected override void OnInitialized()
    {
        Lang.Changed += OnLangChanged;
        base.OnInitialized();
    }

    /// <summary>Subscribes to the live events; the handler runs on the circuit and may touch component state.</summary>
    protected void Listen(Action<LiveEvent> handler)
    {
        _subscription?.Dispose();
        _subscription = Hub.Subscribe(e =>
        {
            if (_disposed)
            {
                return;
            }
            _ = InvokeAsync(() =>
            {
                if (_disposed)
                {
                    return;
                }
                handler(e);
                StateHasChanged();
            });
        });
    }

    protected virtual void OnLanguageChanged()
    {
    }

    private void OnLangChanged()
    {
        _ = InvokeAsync(() =>
        {
            if (_disposed)
            {
                return;
            }
            OnLanguageChanged();
            StateHasChanged();
        });
    }

    public virtual void Dispose()
    {
        if (_disposed)
        {
            return;
        }
        _disposed = true;
        Lang.Changed -= OnLangChanged;
        _subscription?.Dispose();
        GC.SuppressFinalize(this);
    }
}
