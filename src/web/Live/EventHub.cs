namespace Demo.Web.Live;

/// <summary>One live event: a name (component, timeline, alert, scenario, level, backpressure, generator) and its payload.</summary>
public sealed record LiveEvent(string Name, object Payload);

/// <summary>
/// In-process fan-out of live events to every open page. Fed from the web app's memory only, never
/// from OpenSearch, so slowed storage does not freeze the chips, the feed or the timeline.
/// Pages subscribe with <see cref="Subscribe"/> and re-render on the Blazor circuit.
/// </summary>
public sealed class EventHub
{
    private readonly object _lock = new();
    private readonly List<Action<LiveEvent>> _subscribers = [];

    public int SubscriberCount
    {
        get { lock (_lock) { return _subscribers.Count; } }
    }

    public void Publish(string eventName, object payload)
    {
        var e = new LiveEvent(eventName, payload);
        List<Action<LiveEvent>> targets;
        lock (_lock)
        {
            targets = [.. _subscribers];
        }
        foreach (var handler in targets)
        {
            try
            {
                handler(e);
            }
            catch (Exception ex) when (ex is ObjectDisposedException or InvalidOperationException)
            {
                // a circuit that went away between the copy and the call
            }
        }
    }

    public IDisposable Subscribe(Action<LiveEvent> handler)
    {
        lock (_lock)
        {
            _subscribers.Add(handler);
        }
        return new Unsubscriber(this, handler);
    }

    private void Remove(Action<LiveEvent> handler)
    {
        lock (_lock)
        {
            _subscribers.Remove(handler);
        }
    }

    private sealed class Unsubscriber(EventHub hub, Action<LiveEvent> handler) : IDisposable
    {
        public void Dispose() => hub.Remove(handler);
    }
}
