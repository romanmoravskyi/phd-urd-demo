using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace Demo.Web.Live;

/// <summary>
/// Reads output.zone-level from the earliest offset in a group of its own and fills the <see cref="ZoneLevelLog"/>;
/// the reset closes it with the other consumers (<see cref="AlertFeedGate"/>) while the topic is recreated.
/// Every run of the consumer starts the log over, since it reads the topic from the beginning; while it catches up
/// the pages hear one "zone" event at the end of the topic, afterwards one per record. It is also the web app's
/// view of the broker for the status line: an assignment or a record says reachable, a transport error unreachable.
/// A reset run as a script recreates the topic under the running consumer: an offset below the one already read
/// means a new topic, and the log is cleared then.
/// </summary>
public sealed class KafkaZoneLevelConsumer(
    ZoneLevelLog levels,
    EventHub hub,
    AlertFeedGate gate,
    IOptions<DemoOptions> options,
    ILogger<KafkaZoneLevelConsumer> log,
    SystemState? state = null,
    StatusPoller? poller = null) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var o = options.Value;
        var config = new ConsumerConfig
        {
            BootstrapServers = o.KafkaBootstrap,
            GroupId = o.KafkaGroup + "-zone-" + Environment.MachineName,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
            EnablePartitionEof = true,
            SocketTimeoutMs = 10000,
            SessionTimeoutMs = 10000
        };
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await gate.WaitOpenAsync(stoppingToken);
                using var run = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken, gate.Token);
                await Task.Run(() => ConsumeLoop(config, o.ZoneLevelTopic, run.Token), stoppingToken);
                if (!stoppingToken.IsCancellationRequested)
                {
                    continue;
                }
            }
            catch (OperationCanceledException) when (!stoppingToken.IsCancellationRequested)
            {
                continue;
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex) when (ex is KafkaException or ConsumeException)
            {
                state?.SetKafka(false);
                log.LogWarning("zone level consumer: {Message}; retrying", ex.Message);
            }
            await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
        }
    }

    private void ConsumeLoop(ConsumerConfig config, string topic, CancellationToken ct)
    {
        gate.Enter();
        try
        {
            if (!ct.IsCancellationRequested)
            {
                RunConsumer(config, topic, ct);
            }
        }
        finally
        {
            gate.Exit();
        }
    }

    private void RunConsumer(ConsumerConfig config, string topic, CancellationToken ct)
    {
        using var consumer = new ConsumerBuilder<string, string>(config)
            .SetErrorHandler((_, e) =>
            {
                if (e.IsFatal || e.Code is ErrorCode.Local_AllBrokersDown or ErrorCode.Local_Transport)
                {
                    state?.SetKafka(false);
                }
            })
            .SetPartitionsAssignedHandler((_, _) => state?.SetKafka(true))
            .Build();
        consumer.Subscribe(topic);
        // the topic is read from the beginning: what the log holds from an earlier run would be counted twice
        levels.Clear();
        var caughtUp = false;
        try
        {
            while (!ct.IsCancellationRequested)
            {
                var cr = consumer.Consume(TimeSpan.FromSeconds(1));
                if (cr is null)
                {
                    continue;
                }
                state?.SetKafka(true);
                if (levels.NoteOffset(cr.Partition.Value, cr.Offset.Value, cr.IsPartitionEOF))
                {
                    log.LogInformation("zone level topic recreated (a reset): the zone levels start over");
                    // a reset run as a script recreated Flink too: the job runs from before it leave the journal
                    poller?.ResetGenerationCount();
                    hub.Publish("zone", new { recreated = true });
                }
                if (cr.IsPartitionEOF)
                {
                    if (!caughtUp)
                    {
                        caughtUp = true;
                        hub.Publish("zone", new { caughtUp = true });
                    }
                    continue;
                }
                if (cr.Message?.Value is not { Length: > 0 } text)
                {
                    continue;
                }
                if (levels.TryApply(text) is { } change)
                {
                    if (caughtUp)
                    {
                        hub.Publish("zone", change);
                    }
                }
                else
                {
                    log.LogWarning("zone level record skipped: not a record of the topic");
                }
            }
        }
        finally
        {
            consumer.Close();
        }
    }
}
