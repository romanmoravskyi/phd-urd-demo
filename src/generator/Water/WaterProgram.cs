using System.Diagnostics;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Demo.Contracts;
using PhD.ProvAging.LoadDriver.AvroModels;
using PhD.ProvAging.LoadDriver.Serialization;

namespace PhD.ProvAging.LoadDriver.Water;

/// <summary>
/// Entry of <c>--workload water</c>: the registry export (<c>--emit-devices-csv</c>) or the stream. The stream reads
/// the registry files at the start, publishes the registry once, then writes one pack per device at every step
/// (<c>stepSeconds</c>, on the second <c>phaseSeconds</c> of the epoch) until it is stopped.
/// </summary>
public static class WaterProgram
{
    public const string ReadingsTopic = "input.senml-readings";
    public const string RegistryTopic = "input.device-registry";
    public const string ScenarioTopic = "control.scenario";
    public const string ScenarioStateTopic = "output.scenario-state";

    private static readonly JsonSerializerOptions Json = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        PropertyNameCaseInsensitive = true
    };

    public static async Task<int> RunAsync(string[] args)
    {
        var options = WaterOptions.Parse(args);
        if (options.EmitDevicesCsv is not null)
        {
            EmitDevicesCsv(options);
            return 0;
        }
        if (options.Scenario is null)
        {
            throw new ArgumentException("--workload water needs --scenario <file> or --emit-devices-csv <path>.");
        }

        using var stop = new CancellationTokenSource();
        Console.CancelKeyPress += (_, e) =>
        {
            e.Cancel = true;
            stop.Cancel();
        };
        AppDomain.CurrentDomain.ProcessExit += (_, _) => stop.Cancel();
        try
        {
            return await StreamAsync(options, stop.Token);
        }
        catch (InvalidOperationException ex)
        {
            Console.Error.WriteLine($"error: {ex.Message}");
            return 1;
        }
    }

    /// <summary>The <c>generator</c> block of the scenario file; missing fields keep the contract defaults.</summary>
    public static GeneratorSettings ReadSettings(string scenarioJson, WaterOptions options)
    {
        using var doc = JsonDocument.Parse(scenarioJson);
        var settings = doc.RootElement.TryGetProperty("generator", out var block)
            ? block.Deserialize<GeneratorSettings>(Json) ?? new GeneratorSettings()
            : new GeneratorSettings();
        if (options.SeedGiven)
        {
            settings = settings with { Seed = options.Seed };
        }
        if (settings.StepSeconds < 1 || settings.PhaseSeconds < 0 || settings.PhaseSeconds >= settings.StepSeconds)
        {
            throw new ArgumentException("generator.stepSeconds must be at least 1 and phaseSeconds must be below it.");
        }
        return settings;
    }

    /// <summary>The registry rows as messages: the device type is nested in <c>measurements</c> (contract 3.1).</summary>
    public static IEnumerable<DeviceRecordMessage> RegistryMessages(IReadOnlyList<DeviceRow> devices, IReadOnlyList<DeviceTypeRow> types)
    {
        var byId = types.ToDictionary(t => t.TypeId);
        foreach (var d in devices)
        {
            var t = byId.TryGetValue(d.TypeId, out var type)
                ? type
                : throw new ArgumentException($"Unknown device type '{d.TypeId}' of {d.DeviceId}.");
            yield return new DeviceRecordMessage(
                d.DeviceId, d.TypeId, d.DistrictId, d.ZoneId, d.SectionId, d.SerialNumber, d.InstallDate,
                d.CalibrationOffset, d.Version, d.ValidFrom, d.Active,
                [new MeasurementSpec(t.Kind, t.RawUnit, t.Unit, t.Factor, t.Min, t.Max)]);
        }
    }

    private static void EmitDevicesCsv(WaterOptions options)
    {
        var path = Path.GetFullPath(options.EmitDevicesCsv!);
        var dir = Path.GetDirectoryName(path)!;
        Directory.CreateDirectory(dir);
        var utf8 = new UTF8Encoding(false);
        File.WriteAllText(path, RegistryBuilder.DevicesCsv(options.Seed), utf8);
        File.WriteAllText(Path.Combine(dir, "device-types.csv"), RegistryBuilder.DeviceTypesCsv(), utf8);
        Console.WriteLine($"DEVICES_CSV rows={RegistryBuilder.Zones * 8} seed={options.Seed} path={path}");
    }

    private static async Task<int> StreamAsync(WaterOptions options, CancellationToken stop)
    {
        var settings = ReadSettings(File.ReadAllText(options.Scenario!), options);
        var devices = DeviceCsv.Parse(File.ReadAllText(Path.Combine(options.DataDir, "devices.csv")));
        var types = DeviceTypeCsv.Parse(File.ReadAllText(Path.Combine(options.DataDir, "device-types.csv")));
        var workload = new WaterWorkload(devices, types, settings, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        var controller = new ScenarioController(ScenarioFile.Parse(File.ReadAllText(options.Scenario!)), settings.Seed);

        using var registry = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = options.Bootstrap }).Build();
        var published = PublishRegistry(options.Bootstrap, registry, devices, types);

        using var readings = new ProducerBuilder<string, SenMLPack>(new ProducerConfig { BootstrapServers = options.Bootstrap })
            .SetValueSerializer(new AvroSerializer<SenMLPack>()).Build();
        Console.WriteLine($"WATER_START devices={devices.Count} registryPublished={published} stepSeconds={settings.StepSeconds} " +
                          $"phaseSeconds={settings.PhaseSeconds} seed={settings.Seed} startHour={settings.StartHour:R} bootstrap={options.Bootstrap}");

        long produced = 0, dropped = 0, skipped = 0, lastStepMs = 0;
        var watch = Stopwatch.StartNew();
        var scenarioLoop = Task.Run(() => ScenarioLoopAsync(options.Bootstrap, controller, stop), CancellationToken.None);
        try
        {
            while (!stop.IsCancellationRequested)
            {
                var stepMs = workload.NextStepMs(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
                var wait = stepMs - DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                if (wait > 0)
                {
                    await Task.Delay(TimeSpan.FromMilliseconds(wait), stop);
                }
                var missed = SkippedSteps(lastStepMs, stepMs, settings.StepSeconds);
                if (missed > 0)
                {
                    skipped += missed;
                    Console.WriteLine($"STEP_SKIPPED missed={missed} skippedTotal={skipped} stepMs={stepMs}");
                }
                lastStepMs = stepMs;
                var scale = controller.ScaleAt(stepMs);
                foreach (var pack in devices.Select(d => workload.BuildPack(d, stepMs, scale(d))))
                {
                    try
                    {
                        readings.Produce(ReadingsTopic, new Message<string, SenMLPack> { Key = pack.meterId, Value = pack });
                        produced++;
                    }
                    catch (ProduceException<string, SenMLPack> ex) when (ex.Error.Code == ErrorCode.Local_QueueFull)
                    {
                        dropped++;
                        readings.Poll(TimeSpan.FromMilliseconds(50));
                    }
                }
                // The next step is a whole step later, so a step that ran long is not repeated.
                await Task.Delay(TimeSpan.FromMilliseconds(Math.Max(1, settings.StepSeconds * 1000 / 2)), stop);
            }
        }
        catch (OperationCanceledException)
        {
        }
        readings.Flush(TimeSpan.FromSeconds(10));
        await scenarioLoop;
        Console.WriteLine($"WATER_END elapsed={watch.Elapsed} readingProduced={produced} readingDropped={dropped} stepsSkipped={skipped}");
        return 0;
    }

    /// <summary>
    /// Reads <see cref="ScenarioTopic"/> from its end (commands from before the start are not replayed) and writes
    /// every state change to <see cref="ScenarioStateTopic"/>. A failure is logged and ends only this loop.
    /// </summary>
    private static async Task ScenarioLoopAsync(string bootstrap, ScenarioController controller, CancellationToken stop)
    {
        try
        {
            using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrap }).Build();
            var info = admin.GetMetadata(ScenarioTopic, TimeSpan.FromSeconds(30)).Topics.Single();
            if (info.Error.IsError)
            {
                throw new InvalidOperationException($"Topic {ScenarioTopic}: {info.Error.Reason}");
            }
            using var consumer = new ConsumerBuilder<Ignore, string>(new ConsumerConfig
            {
                BootstrapServers = bootstrap,
                GroupId = "demo-generator-scenario",
                EnableAutoCommit = false
            }).Build();
            consumer.Assign(info.Partitions.Select(p => new TopicPartitionOffset(ScenarioTopic, p.PartitionId, Offset.End)));
            using var states = new ProducerBuilder<Null, string>(new ProducerConfig { BootstrapServers = bootstrap }).Build();
            while (!stop.IsCancellationRequested)
            {
                var result = consumer.Consume(TimeSpan.FromMilliseconds(200));
                var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                var changes = new List<ScenarioState>(controller.Tick(now));
                if (result?.Message?.Value is { } text)
                {
                    ScenarioCommand? command = null;
                    try
                    {
                        command = JsonSerializer.Deserialize<ScenarioCommand>(text, Json);
                    }
                    catch (JsonException)
                    {
                    }
                    if (command is { CommandId: not null, Event: not null })
                    {
                        changes.AddRange(controller.Handle(command, now));
                    }
                    else
                    {
                        Console.WriteLine("SCENARIO_COMMAND_IGNORED reason=not-a-command");
                    }
                }
                foreach (var state in changes)
                {
                    await states.ProduceAsync(ScenarioStateTopic, new Message<Null, string> { Value = JsonSerializer.Serialize(state, Json) });
                    Console.WriteLine($"SCENARIO_STATE commandId={state.CommandId} event={state.Event} state={state.State} " +
                                      $"zones={string.Join(',', state.Zones)} startedAt={state.StartedAt} durationSec={state.DurationSec}");
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
        catch (Exception ex) when (ex is KafkaException or InvalidOperationException)
        {
            Console.Error.WriteLine($"error: scenario commands stopped: {ex.Message}");
        }
    }

    /// <summary>Steps lost between two written steps; none for the first step (<paramref name="lastStepMs"/> 0).</summary>
    public static long SkippedSteps(long lastStepMs, long stepMs, int stepSeconds) =>
        lastStepMs <= 0 ? 0 : Math.Max(0, (stepMs - lastStepMs) / (stepSeconds * 1000L) - 1);

    /// <summary>
    /// Publishes the registry unless the topic already holds it: the registry topic keeps messages forever, so a
    /// second start would double them. Returns the number of messages written (0 when skipped).
    /// </summary>
    private static int PublishRegistry(string bootstrap, IProducer<string, string> producer,
        IReadOnlyList<DeviceRow> devices, IReadOnlyList<DeviceTypeRow> types)
    {
        var existing = CountMessages(bootstrap, RegistryTopic);
        if (existing > 0 && existing < devices.Count)
        {
            throw new InvalidOperationException(
                $"{RegistryTopic} holds {existing} of {devices.Count} registry messages; run scripts/Reset-Demo.ps1 and start again.");
        }
        if (existing >= devices.Count)
        {
            Console.WriteLine($"REGISTRY_SKIPPED topic={RegistryTopic} messages={existing}");
            return 0;
        }
        var count = 0;
        var failed = 0;
        string? firstError = null;
        foreach (var message in RegistryMessages(devices, types))
        {
            producer.Produce(RegistryTopic, new Message<string, string> { Key = message.DeviceId, Value = JsonSerializer.Serialize(message, Json) },
                report =>
                {
                    if (report.Error.IsError)
                    {
                        Interlocked.Increment(ref failed);
                        firstError ??= report.Error.Reason;
                    }
                });
            count++;
        }
        var undelivered = producer.Flush(TimeSpan.FromSeconds(30));
        if (undelivered != 0 || Volatile.Read(ref failed) != 0)
        {
            throw new InvalidOperationException(
                $"registry publishing failed: {undelivered} not delivered, {failed} failed ({firstError}); run scripts/Reset-Demo.ps1 and start again.");
        }
        Console.WriteLine($"REGISTRY_PUBLISHED topic={RegistryTopic} messages={count}");
        return count;
    }

    private static long CountMessages(string bootstrap, string topic)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrap }).Build();
        var meta = admin.GetMetadata(topic, TimeSpan.FromSeconds(30));
        var info = meta.Topics.Single();
        if (info.Error.IsError)
        {
            throw new InvalidOperationException($"Topic {topic}: {info.Error.Reason}");
        }
        using var consumer = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig
        {
            BootstrapServers = bootstrap,
            GroupId = "demo-generator-registry-check",
            EnableAutoCommit = false
        }).Build();
        long total = 0;
        foreach (var partition in info.Partitions)
        {
            var offsets = consumer.QueryWatermarkOffsets(new TopicPartition(topic, partition.PartitionId), TimeSpan.FromSeconds(30));
            total += offsets.High.Value - offsets.Low.Value;
        }
        return total;
    }
}

/// <summary>
/// The live scenario of the water stream: one scenario at a time. A start command (<c>burst</c>, <c>sensor-fault</c>,
/// <c>two-incidents</c>, or any scenario name of the file) sets t0 at the next minute plus 2 s and answers
/// <c>started</c>; while the scenario runs, a new start command answers <c>rejected</c>; at t0 plus the scenario
/// duration the state is <c>finished</c>; <c>stop</c> ends the scenario at once and answers <c>finished</c>.
/// Pure: the clock is passed in, so it is tested without Kafka.
/// </summary>
public sealed class ScenarioController
{
    public const string StopEvent = "stop";
    public const string Started = "started";
    public const string Finished = "finished";
    public const string Rejected = "rejected";

    private readonly ScenarioFile _file;
    private readonly int _seed;
    private readonly object _gate = new();
    private Running? _running;

    public ScenarioController(ScenarioFile file, int seed)
    {
        _file = file;
        _seed = seed;
    }

    /// <summary>t0 for a command received at <paramref name="nowMs"/>: the next whole minute plus 2 s.</summary>
    public static long StartTime(long nowMs) => (nowMs / 60_000 + 1) * 60_000 + 2_000;

    /// <summary>Ends a scenario whose time is up; the state to publish, if any.</summary>
    public IReadOnlyList<ScenarioState> Tick(long nowMs)
    {
        lock (_gate)
        {
            return ExpireLocked(nowMs);
        }
    }

    public IReadOnlyList<ScenarioState> Handle(ScenarioCommand command, long nowMs)
    {
        lock (_gate)
        {
            var states = new List<ScenarioState>(ExpireLocked(nowMs));
            if (command.Event == StopEvent)
            {
                var stopped = _running;
                _running = null;
                var ran = stopped is null ? 0 : (int)Math.Clamp((nowMs - stopped.StartedAt) / 1000, 0, stopped.DurationSec);
                states.Add(new ScenarioState(command.CommandId, command.Event, Finished,
                    stopped?.Zones ?? [], stopped?.StartedAt ?? nowMs, ran, nowMs));
            }
            else if (_running is { } current)
            {
                states.Add(new ScenarioState(command.CommandId, command.Event, Rejected,
                    current.Zones, current.StartedAt, current.DurationSec, nowMs));
            }
            else if (!_file.Contains(command.Event))
            {
                states.Add(new ScenarioState(command.CommandId, command.Event, Rejected, [], nowMs, 0, nowMs));
            }
            else
            {
                var definition = _file.Get(command.Event);
                var engine = new ScenarioEngine(definition, _seed);
                var zones = definition.Events.SelectMany(e => engine.ActiveZones(e.At)).Distinct().Order(StringComparer.Ordinal).ToList();
                _running = new Running(command.CommandId, command.Event, engine, zones, StartTime(nowMs), (int)definition.Duration.TotalSeconds);
                states.Add(new ScenarioState(command.CommandId, command.Event, Started,
                    zones, _running.StartedAt, _running.DurationSec, nowMs));
            }
            return states;
        }
    }

    /// <summary>
    /// The factor of every device's value for a step at <paramref name="timeMs"/>: 1 before t0, after the end and
    /// with no scenario. The state is read once, so a whole step uses one scenario.
    /// </summary>
    public Func<DeviceRow, double> ScaleAt(long timeMs)
    {
        Running? running;
        lock (_gate)
        {
            running = _running;
        }
        if (running is null || timeMs < running.StartedAt)
        {
            return _ => 1.0;
        }
        var elapsed = TimeSpan.FromMilliseconds(timeMs - running.StartedAt);
        return device => running.Engine.Scale(device, elapsed);
    }

    private List<ScenarioState> ExpireLocked(long nowMs)
    {
        if (_running is not { } r || nowMs < r.StartedAt + r.DurationSec * 1000L)
        {
            return [];
        }
        _running = null;
        return [new ScenarioState(r.CommandId, r.Event, Finished, r.Zones, r.StartedAt, r.DurationSec, nowMs)];
    }

    private sealed record Running(string CommandId, string Event, ScenarioEngine Engine, IReadOnlyList<string> Zones, long StartedAt, int DurationSec);
}
