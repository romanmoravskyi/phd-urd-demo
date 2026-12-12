namespace Demo.Web.Live;

/// <summary>
/// Lets the reset close the Kafka consumers (alerts, zone levels, scenario states) before the stack goes down and open
/// them again after; the reset waits until every consumer that entered has left.
/// librdkafka 2.5.0 crashed the whole web app (access violation) when the alert topic was deleted and
/// recreated under a live consumer, which is what docker compose down -v and a fresh stack do.
/// </summary>
public sealed class AlertFeedGate
{
    private readonly Lock _lock = new();
    private CancellationTokenSource _suspend = new();
    private TaskCompletionSource _open = Completed();
    private TaskCompletionSource _idle = Completed();
    private int _active;

    /// <summary>Cancelled when the feed is suspended; the consumer passes it to its loop.</summary>
    public CancellationToken Token
    {
        get { lock (_lock) { return _suspend.Token; } }
    }

    public bool IsSuspended
    {
        get { lock (_lock) { return !_open.Task.IsCompleted; } }
    }

    public Task WaitOpenAsync(CancellationToken ct)
    {
        lock (_lock) { return _open.Task.WaitAsync(ct); }
    }

    /// <summary>A consumer calls this before it builds a Kafka client.</summary>
    public void Enter()
    {
        lock (_lock)
        {
            if (_active++ == 0 && _idle.Task.IsCompleted)
            {
                _idle = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            }
        }
    }

    /// <summary>A consumer calls this after its Kafka client is closed and disposed; the feed is idle when the last one has called it.</summary>
    public void Exit()
    {
        lock (_lock)
        {
            if (_active > 0 && --_active == 0)
            {
                _idle.TrySetResult();
            }
        }
    }

    /// <summary>Stops the consumers and waits until every Kafka client is closed, at most <paramref name="timeout"/>.</summary>
    public async Task SuspendAsync(TimeSpan timeout, CancellationToken ct)
    {
        Task idle;
        lock (_lock)
        {
            if (_open.Task.IsCompleted)
            {
                _open = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            }
            _suspend.Cancel();
            idle = _idle.Task;
        }
        try
        {
            await idle.WaitAsync(timeout, ct);
        }
        catch (TimeoutException)
        {
            // the reset goes on; a consumer that does not close in time is no reason to block it
        }
    }

    public void Resume()
    {
        lock (_lock)
        {
            if (_suspend.IsCancellationRequested)
            {
                _suspend.Dispose();
                _suspend = new CancellationTokenSource();
            }
            _open.TrySetResult();
        }
    }

    private static TaskCompletionSource Completed()
    {
        var t = new TaskCompletionSource();
        t.SetResult();
        return t;
    }
}
