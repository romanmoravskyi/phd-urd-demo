using Confluent.Kafka;
using Demo.Web.Live;
using Microsoft.Extensions.Options;

namespace Demo.Web.Scenario;

/// <summary>
/// The reading stream as the Stand page sees it. The app learns that the stream runs from its own start button, which a
/// web app restart forgets and which does not tell when the generator dies. This probe looks at the readings topic
/// twice, a poll apart: an unknown stream is running when the topic grew, and a running one is unknown again when the
/// topic did not grow in <see cref="StallsToUnknown"/> looks in a row (a generator just started needs a moment). It
/// never says stopped. Like the consumers it stays closed while a reset recreates the topics.
/// </summary>
public sealed class GeneratorProbe(
    SystemState state,
    EventHub hub,
    AlertFeedGate gate,
    IOptions<DemoOptions> options,
    ILogger<GeneratorProbe> log) : BackgroundService
{
    private const int StallsToUnknown = 2;
    private static readonly TimeSpan BrokerTimeout = TimeSpan.FromSeconds(5);
    private int _stalls;
    private volatile bool _looked;

    /// <summary>
    /// The first look since the web app started has finished, with or without an answer from the broker. It stays true
    /// after a reset, which removes the generator: the stream can be started at once then.
    /// </summary>
    public bool FirstLookDone => _looked;

    /// <summary>
    /// Whether a start would or could replace a running stream: it runs, or the app has just started and has not looked
    /// yet. <paramref name="firstLookDone"/> is read before the state, so the end of the first look is not missed.
    /// </summary>
    public static bool BlocksStart(bool firstLookDone, SystemState state) =>
        state.Snapshot.GetValueOrDefault(SystemComponents.Generator) switch
        {
            ComponentStates.Up => true,
            ComponentStates.Unknown => !firstLookDone,
            _ => false
        };

    /// <summary>Notes the end of a look; the first one is published, so an open page enables its start button.</summary>
    public void NoteLook()
    {
        if (!_looked)
        {
            _looked = true;
            hub.Publish("generator", new { looked = true });
        }
    }

    /// <summary>
    /// Takes the topic's end before and after one look and moves the generator state between unknown and running; true
    /// when it changed. No answer from the broker says nothing about the stream.
    /// </summary>
    public bool Apply(long? before, long? after)
    {
        if (before is not { } b || after is not { } a)
        {
            return false;
        }
        var current = state.Snapshot.GetValueOrDefault(SystemComponents.Generator);
        _stalls = a <= b && current == ComponentStates.Up ? _stalls + 1 : 0;
        if (a > b && current == ComponentStates.Unknown)
        {
            state.SetComponent(SystemComponents.Generator, ComponentStates.Up);
            hub.Publish("generator", new { state = "running" });
            return true;
        }
        if (_stalls < StallsToUnknown)
        {
            return false;
        }
        _stalls = 0;
        state.SetComponent(SystemComponents.Generator, ComponentStates.Unknown);
        return true;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var o = options.Value;
        var wait = TimeSpan.FromSeconds(Math.Max(1, o.PollSeconds));
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                if (state.Snapshot.GetValueOrDefault(SystemComponents.Generator) != ComponentStates.Down)
                {
                    await gate.WaitOpenAsync(stoppingToken);
                    using var run = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken, gate.Token);
                    await Task.Run(() => Probe(o, wait, run.Token), stoppingToken);
                }
                await Task.Delay(wait * 2, stoppingToken);
            }
            catch (OperationCanceledException) when (!stoppingToken.IsCancellationRequested)
            {
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    private void Probe(DemoOptions o, TimeSpan wait, CancellationToken ct)
    {
        gate.Enter();
        try
        {
            if (ct.IsCancellationRequested)
            {
                return;
            }
            using var consumer = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig
            {
                BootstrapServers = o.KafkaBootstrap,
                GroupId = o.KafkaGroup + "-probe-" + Environment.MachineName,
                AllowAutoCreateTopics = false,
                SocketTimeoutMs = 5000
            }).SetLogHandler((_, _) => { }).Build();
            var before = EndOffset(consumer, o.ReadingsTopic);
            if (before is null || ct.WaitHandle.WaitOne(wait))
            {
                return;
            }
            if (Apply(before, EndOffset(consumer, o.ReadingsTopic)))
            {
                log.LogInformation("reading stream by the readings topic: {State}", state.Snapshot.GetValueOrDefault(SystemComponents.Generator));
            }
        }
        finally
        {
            gate.Exit();
            NoteLook();
        }
    }

    /// <summary>The end of the whole topic; null when the broker does not answer for it or for one of its partitions.</summary>
    private static long? EndOffset(IConsumer<Ignore, Ignore> consumer, string topic)
    {
        try
        {
            using var admin = new DependentAdminClientBuilder(consumer.Handle).Build();
            var info = admin.GetMetadata(topic, BrokerTimeout).Topics.Single();
            return info.Error.IsError
                ? null
                : SumEnds(info.Partitions.Select(p => p.PartitionId).ToList(),
                    p => consumer.QueryWatermarkOffsets(new TopicPartition(topic, p), BrokerTimeout).High.Value);
        }
        catch (KafkaException)
        {
            return null;
        }
    }

    /// <summary>The sum of the partition ends; null when one is missing, since a partial sum would read as a topic that shrank.</summary>
    internal static long? SumEnds(IReadOnlyList<int> partitions, Func<int, long> end)
    {
        try
        {
            return partitions.Count == 0 ? null : partitions.Sum(end);
        }
        catch (KafkaException)
        {
            return null;
        }
    }
}
