using System.Net;
using Demo.Web.Infrastructure;
using Demo.Web.Live;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Demo.Web.Tests;

/// <summary>The polling loop when OpenSearch answers the index list late, with something other than JSON, or not at all.</summary>
public sealed class StatusPollerFailureTests
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(10);

    /// <summary>An OpenSearch whose health is good; the test decides how each index list request ends.</summary>
    private sealed class Backend(Func<int, CancellationToken, Task<string>> list) : HttpMessageHandler
    {
        private int _lists;

        public int Lists => Volatile.Read(ref _lists);

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            var body = request.RequestUri!.AbsolutePath.StartsWith("/_cat/indices", StringComparison.Ordinal)
                ? await list(Interlocked.Increment(ref _lists), ct)
                : "{}";
            return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent(body) };
        }
    }

    private sealed class Warnings : ILogger<StatusPoller>
    {
        private int _count;

        public int Count => Volatile.Read(ref _count);

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel == LogLevel.Warning)
            {
                Interlocked.Increment(ref _count);
            }
        }
    }

    private sealed record Rig(StatusPoller Poller, Backend Os, Warnings Log, SystemState State, LevelLog Levels, SignalHistory Signal) : IDisposable
    {
        public void Dispose()
        {
            Poller.Dispose();
            Os.Dispose();
        }
    }

    private static Rig Build(Func<int, CancellationToken, Task<string>> list)
    {
        var hub = new EventHub();
        var os = new Backend(list);
        var http = new HttpClient(os) { BaseAddress = new Uri("http://opensearch.test") };
        var log = new Warnings();
        var state = new SystemState(hub);
        var levels = new LevelLog();
        var signal = new SignalHistory(hub);
        var poller = new StatusPoller(new FakeFlink(), new FakePrometheus(), new OpenSearchClient(http), new FakeToxiproxy { Latency = 700 },
            state, levels, new Timeline(hub), hub, TestHelpers.Options(o => o.PollSeconds = 1), log, signal);
        return new Rig(poller, os, log, state, levels, signal);
    }

    private static async Task Until(Func<bool> condition, string what)
    {
        var deadline = DateTime.UtcNow + Patience;
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < deadline, "not seen in time: " + what);
            await Task.Delay(10);
        }
    }

    [Theory]
    [InlineData("timeout")]
    [InlineData("not JSON")]
    public async Task AFailedRoundIsLoggedAndTheNextOneHappens(string failure)
    {
        using var r = Build((n, _) => n > 1
            ? Task.FromResult("[]")
            // what HttpClient throws on its own timeout: a cancellation nobody asked for
            : failure == "timeout" ? throw new TaskCanceledException("fake: timeout") : Task.FromResult("<html>"));
        await r.Poller.StartAsync(CancellationToken.None);

        await Until(() => r.Log.Count == 1, "the warning");
        Assert.Equal(Levels.Detailed, r.Levels.Current);
        Assert.Equal("job-1", r.State.JobId);
        Assert.True(r.State.SlowdownOn);
        Assert.NotEmpty(r.Signal.Points);

        // the failed list and the two of the next round
        await Until(() => r.Os.Lists >= 3, "the next round");
        Assert.False(r.Poller.ExecuteTask!.IsCompleted);
        Assert.Equal(1, r.Log.Count);
        await r.Poller.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task StoppingEndsARoundThatWaitsForAnAnswer()
    {
        using var r = Build(async (_, ct) =>
        {
            await Task.Delay(Timeout.Infinite, ct);
            return "[]";
        });
        await r.Poller.StartAsync(CancellationToken.None);
        await Until(() => r.Os.Lists == 1, "the index list request");

        await r.Poller.StopAsync(CancellationToken.None).WaitAsync(Patience);

        Assert.True(r.Poller.ExecuteTask!.IsCompletedSuccessfully);
        Assert.Equal(1, r.Os.Lists);
        Assert.Equal(0, r.Log.Count);
    }
}
