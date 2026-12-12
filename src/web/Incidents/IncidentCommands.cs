using System.Text.Json;
using Confluent.Kafka;
using Demo.Contracts;
using Microsoft.Extensions.Options;

namespace Demo.Web.Incidents;

/// <summary>
/// A message to the zone-watch topic (contract 3.2); the C# side of the Java record. Every field is written,
/// null ones as null, so the job reads one fixed shape. The web app sends only RELEASE with MANUAL_CLOSE.
/// </summary>
public sealed record ZoneWatchEvent(
    string ZoneId,
    string? DistrictId,
    string Action,
    string Reason,
    string? CloseReason,
    string? IncidentId,
    long At,
    string Source);

/// <summary>The broker did not take the message (down, timed out); the API answers 503 broker_unreachable.</summary>
public sealed class BrokerUnreachableException(Exception inner) : Exception("the message broker did not take the message", inner);

/// <summary>Sends one JSON text to a topic under a key. The one place that holds a Kafka producer.</summary>
public interface IKafkaJsonProducer
{
    /// <summary>Throws <see cref="KafkaException"/> when the broker does not take the message.</summary>
    Task ProduceAsync(string topic, string? key, string json, CancellationToken ct);

    /// <summary>
    /// Drops the producer so the next send builds a new one. A reset recreates the broker with a new cluster ID;
    /// a librdkafka producer from before it must never send again (it crashed the process with an access violation).
    /// </summary>
    void Renew();
}

/// <summary>
/// Confluent.Kafka producer built on the first send; the bootstrap server is the loopback port of the stack. It is
/// renewed after a reset (<see cref="Renew"/>), and also when librdkafka reports a different cluster ID or a fatal
/// error, so a reset run as a script outside the web app is covered too.
/// </summary>
public sealed class KafkaJsonProducer(IOptions<DemoOptions> options, ILogger<KafkaJsonProducer> log) : IKafkaJsonProducer, IDisposable
{
    private readonly object _lock = new();
    private IProducer<string, string>? _producer;
    private volatile bool _stale;

    public async Task ProduceAsync(string topic, string? key, string json, CancellationToken ct) =>
        await Producer().ProduceAsync(topic, new Message<string, string> { Key = key!, Value = json }, ct);

    /// <summary>A librdkafka log line that says the broker is another cluster now (the reset recreated it).</summary>
    public static bool MeansNewCluster(string facility) => string.Equals(facility, "CLUSTERID", StringComparison.OrdinalIgnoreCase);

    public void Renew()
    {
        IProducer<string, string>? old;
        lock (_lock)
        {
            old = _producer;
            _producer = null;
            _stale = false;
        }
        Retire(old);
    }

    private IProducer<string, string> Producer()
    {
        IProducer<string, string>? old = null;
        IProducer<string, string> current;
        lock (_lock)
        {
            if (_stale)
            {
                old = _producer;
                _producer = null;
                _stale = false;
            }
            current = _producer ??= Build();
        }
        Retire(old);
        return current;
    }

    private IProducer<string, string> Build() =>
        new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = options.Value.KafkaBootstrap,
            Acks = Acks.All,
            MessageTimeoutMs = 5000,
            SocketTimeoutMs = 5000
        })
        .SetLogHandler((_, m) =>
        {
            // runs on a librdkafka thread: only mark the producer, never dispose it here
            if (MeansNewCluster(m.Facility))
            {
                _stale = true;
                log.LogWarning("kafka producer: the broker is another cluster now; the next send uses a new producer");
            }
            else if (m.Level <= SyslogLevel.Warning)
            {
                log.LogWarning("kafka producer: {Facility} {Message}", m.Facility, m.Message);
            }
        })
        .SetErrorHandler((_, e) =>
        {
            if (e.IsFatal)
            {
                _stale = true;
                log.LogWarning("kafka producer: fatal error {Reason}; the next send uses a new producer", e.Reason);
            }
        })
        .Build();

    /// <summary>Lets the sends still in flight end (they time out after five seconds), then frees the old producer.</summary>
    private void Retire(IProducer<string, string>? old)
    {
        if (old is null)
        {
            return;
        }
        _ = Task.Run(() =>
        {
            try
            {
                old.Flush(TimeSpan.FromSeconds(6));
            }
            catch (KafkaException)
            {
            }
            finally
            {
                old.Dispose();
            }
        });
    }

    public void Dispose()
    {
        lock (_lock)
        {
            _producer?.Dispose();
            _producer = null;
        }
    }
}

/// <summary>
/// The commands the web app puts on Kafka: the manual closing of an incident (control.zone-watch, key zoneId) and,
/// for the Stand page, a scenario command (control.scenario).
/// </summary>
public sealed class IncidentCommands(IKafkaJsonProducer producer, IOptions<DemoOptions> options)
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    /// <summary>The key of the text a page shows for an API code of the closing (<c>sent</c>, <c>bad_reason</c>, ...).</summary>
    public static string TextKey(string code) => "incident.close." + code;

    public static ZoneWatchEvent ManualClose(string zoneId, string incidentId, string closeReason, long at) =>
        new(zoneId, null, "RELEASE", "MANUAL_CLOSE", closeReason, incidentId, at, "web");

    public Task SendCloseAsync(string zoneId, string incidentId, string closeReason, CancellationToken ct) =>
        SendAsync(options.Value.ZoneWatchTopic, zoneId, ManualClose(zoneId, incidentId, closeReason, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()), ct);

    /// <summary>Puts a scenario command on control.scenario (no key); the answer comes on the scenario-state topic.</summary>
    public Task SendScenarioAsync(ScenarioCommand command, CancellationToken ct) =>
        SendAsync(options.Value.ScenarioTopic, null, command, ct);

    private async Task SendAsync<T>(string topic, string? key, T message, CancellationToken ct)
    {
        try
        {
            await producer.ProduceAsync(topic, key, JsonSerializer.Serialize(message, Json), ct);
        }
        catch (KafkaException ex)
        {
            throw new BrokerUnreachableException(ex);
        }
    }
}
