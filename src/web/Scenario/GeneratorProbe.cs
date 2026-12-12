using Confluent.Kafka;
using Demo.Web.Live;
using Microsoft.Extensions.Options;

namespace Demo.Web.Scenario;

/// <summary>
/// The reading stream as the Stand page sees it after a web app restart. The app learns that the stream runs from its own
/// start button, which a restart forgets; while the generator state is unknown this probe looks at the readings topic
/// twice, a poll apart, and calls the stream running when the topic grew. It never says stopped: a topic that does not
/// grow leaves the state unknown, as before. Like the consumers it stays closed while a reset recreates the topics.
/// </summary>
public sealed class GeneratorProbe(
    SystemState state,
    EventHub hub,
    AlertFeedGate gate,
    IOptions<DemoOptions> options,
    ILogger<GeneratorProbe> log) : BackgroundService
{
    private const int MaxPartitions = 64;

    /// <summary>Marks the stream running when the topic's end moved forward between two looks; true when it did.</summary>
    public bool Apply(long? before, long? after)
    {
        if (before is not { } b || after is not { } a || a <= b
            || state.Snapshot.GetValueOrDefault(SystemComponents.Generator) != ComponentStates.Unknown)
        {
            return false;
        }
        state.SetComponent(SystemComponents.Generator, ComponentStates.Up);
        hub.Publish("generator", new { state = "running" });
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
                if (state.Snapshot.GetValueOrDefault(SystemComponents.Generator) == ComponentStates.Unknown)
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
                log.LogInformation("the readings topic grows: the reading stream runs");
            }
        }
        finally
        {
            gate.Exit();
        }
    }

    /// <summary>The sum of the high watermarks of the topic's partitions; null when the broker or the topic does not answer.</summary>
    private static long? EndOffset(IConsumer<Ignore, Ignore> consumer, string topic)
    {
        long sum = 0;
        var any = false;
        for (var p = 0; p < MaxPartitions; p++)
        {
            try
            {
                sum += consumer.QueryWatermarkOffsets(new TopicPartition(topic, p), TimeSpan.FromSeconds(5)).High.Value;
                any = true;
            }
            catch (KafkaException)
            {
                break;
            }
        }
        return any ? sum : null;
    }
}
