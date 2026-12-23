using System.Text.Json;
using Confluent.Kafka;
using Demo.Contracts;
using Demo.Web.Incidents;
using Demo.Web.Live;
using Microsoft.Extensions.Options;

namespace Demo.Web.Scenario;

/// <summary>
/// Reads the scenario-state topic (contract 3.5) from the earliest offset in a group of its own and keeps the last
/// state of the live scenario: the Stand page shows it and the API answers 409 scenario_running by it. A
/// <c>rejected</c> answer does not change it (the scenario it names is still the one running). Like the other
/// consumers it closes while the reset recreates the topics (<see cref="AlertFeedGate"/>) and starts the picture over
/// on every run, since it reads the topic from the beginning. A reset run as a script recreates the topic under the
/// running consumer: an offset below the one already read means a new topic, so the state is cleared then too, and
/// the generator, which the reset removes, reads as unknown.
/// </summary>
public sealed class ScenarioStateConsumer(
    EventHub hub,
    AlertFeedGate gate,
    IOptions<DemoOptions> options,
    ILogger<ScenarioStateConsumer> log,
    SystemState? system = null,
    IKafkaJsonProducer? producer = null) : BackgroundService
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    private readonly object _lock = new();
    private ScenarioState? _current;
    private readonly Dictionary<int, long> _next = [];

    /// <summary>The last <c>started</c> or <c>finished</c> state; null before the first one.</summary>
    public ScenarioState? Current
    {
        get { lock (_lock) { return _current; } }
    }

    /// <summary>
    /// A scenario is running from its <c>started</c> state until the <c>finished</c> one; should that one never come,
    /// the scenario's own duration ends it.
    /// </summary>
    public bool IsRunning(long nowMs) => Current is { State: ScenarioStates.Started } c && nowMs < c.StartedAt + c.DurationSec * 1000L;

    /// <summary>Drops the scenario of a generator that is gone; the offsets stay, so a recreated topic is still noticed.</summary>
    public void Forget()
    {
        lock (_lock) { _current = null; }
    }

    public void Clear()
    {
        lock (_lock)
        {
            _current = null;
            _next.Clear();
        }
    }

    /// <summary>
    /// Notes the offset of a record (or of the end of a partition) and says whether the topic was recreated: the offset
    /// is below the next one expected from what was read before. The state is cleared then.
    /// </summary>
    public bool NoteOffset(int partition, long offset, bool endOfPartition)
    {
        if (offset < 0)
        {
            return false;
        }
        lock (_lock)
        {
            var recreated = _next.TryGetValue(partition, out var next) && offset < next;
            if (recreated)
            {
                _current = null;
                _next.Clear();
            }
            _next[partition] = endOfPartition ? offset : offset + 1;
            return recreated;
        }
    }

    /// <summary>Takes one record of the topic; the state when it is one, null when it is not a state (the record is skipped).</summary>
    public ScenarioState? Apply(string text)
    {
        ScenarioState? state;
        try
        {
            state = JsonSerializer.Deserialize<ScenarioState>(text, Json);
        }
        catch (JsonException)
        {
            return null;
        }
        if (state is not { CommandId: not null, Event: not null, State: ScenarioStates.Started or ScenarioStates.Finished or ScenarioStates.Rejected })
        {
            return null;
        }
        if (state.State != ScenarioStates.Rejected)
        {
            lock (_lock) { _current = state; }
        }
        return state;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var o = options.Value;
        var config = new ConsumerConfig
        {
            BootstrapServers = o.KafkaBootstrap,
            GroupId = o.KafkaGroup + "-scenario-" + Environment.MachineName,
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
                await Task.Run(() => ConsumeLoop(config, o.ScenarioStateTopic, run.Token), stoppingToken);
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
                log.LogWarning("scenario state consumer: {Message}; retrying", ex.Message);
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
        using var consumer = new ConsumerBuilder<string, string>(config).Build();
        consumer.Subscribe(topic);
        // read from the beginning: what an earlier run left would be counted twice
        Clear();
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
                if (NoteOffset(cr.Partition.Value, cr.Offset.Value, cr.IsPartitionEOF))
                {
                    log.LogInformation("scenario state topic recreated (a reset): the scenario state starts over");
                    system?.SetComponent(SystemComponents.Generator, ComponentStates.Unknown);
                    // a reset run as a script recreated the broker too: a producer from before it must not send again
                    producer?.Renew();
                    hub.Publish("scenario", new { recreated = true });
                }
                if (cr.IsPartitionEOF)
                {
                    caughtUp = true;
                    hub.Publish("scenario", new { caughtUp = true });
                    continue;
                }
                if (cr.Message?.Value is not { Length: > 0 } text)
                {
                    continue;
                }
                if (Apply(text) is { } state)
                {
                    if (caughtUp)
                    {
                        hub.Publish("scenario", state);
                    }
                }
                else
                {
                    log.LogWarning("scenario state record skipped: not a state of the topic");
                }
            }
        }
        finally
        {
            consumer.Close();
        }
    }
}

/// <summary>The values of <c>ScenarioState.State</c> (contract 3.5).</summary>
public static class ScenarioStates
{
    public const string Started = "started";
    public const string Finished = "finished";
    public const string Rejected = "rejected";
}
