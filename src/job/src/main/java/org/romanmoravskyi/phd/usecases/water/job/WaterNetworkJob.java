package org.romanmoravskyi.phd.usecases.water.job;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.romanmoravskyi.phd.Job;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.ProvenanceControlMessage;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.source.ProvenanceControlSource;
import org.romanmoravskyi.phd.usecases.backpressureprovenance.source.BackpressureControlSource;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.StorageDocument;
import org.romanmoravskyi.phd.usecases.storageprovenance.source.ScheduledControlSource;
import org.romanmoravskyi.phd.usecases.water.episode.HttpZoneEpisodeStore;
import org.romanmoravskyi.phd.usecases.water.episode.ZoneEpisodeBootstrap;
import org.romanmoravskyi.phd.usecases.water.episode.ZoneEpisodeRouter;
import org.romanmoravskyi.phd.usecases.water.episode.ZoneEpisodeSealer;
import org.romanmoravskyi.phd.usecases.water.episode.ZoneEpisodeStore;
import org.romanmoravskyi.phd.usecases.water.ingest.DeviceRegistryJoin;
import org.romanmoravskyi.phd.usecases.water.ingest.ReadingPrepare;
import org.romanmoravskyi.phd.usecases.water.ingest.WaterPackDecoder;
import org.romanmoravskyi.phd.usecases.water.ingest.WaterSources;
import org.romanmoravskyi.phd.usecases.water.level.ZoneLevelGraph;
import org.romanmoravskyi.phd.usecases.water.model.DeviceRecord;
import org.romanmoravskyi.phd.usecases.water.model.WaterReading;
import org.romanmoravskyi.phd.usecases.water.model.ZoneWindowResult;
import org.romanmoravskyi.phd.usecases.water.window.ZoneWindowAggregate;
import org.romanmoravskyi.phd.usecases.water.window.ZoneWindowFunction;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/**
 * The water network job ({@code job.type=water-network}).
 *
 * <pre>
 * input.senml-readings -> water-pack-decoder --keyBy(deviceId)--+
 * input.device-registry -> device-registry-decoder --keyBy(deviceId)--+-> device-registry-join -> reading-prepare
 *                          +-> device-registry-sink (directly)
 * reading-prepare -+-> readings-archive-sink (through Toxiproxy, every reading)
 *                  +-> zone-level-stamp --keyBy(zoneId)-->
 * zone-window (60 s, processing time), in one chain:
 *   WATCH -> zone-watch-kafka-sink; ALERTS -> zone-alert-kafka-sink;
 *   ZoneWindowResult -> zone-windows-sink (directly);
 *   PROVENANCE -> zone-episode-router -> provenance-sink (through Toxiproxy)
 * provenance-control-source (1) + control.zone-watch -> zone-level-combiner (1) -> plans, broadcast -> zone-level-stamp
 * reports of zone-episode-router + book events of zone-level-combiner -> zone-episode-sealer (1)
 * </pre>
 *
 * <p>No source has watermarks and no operator assigns timestamps: the window runs on processing time, and the
 * only watermarks the job carries are the drain signals of the zone level stamp. The archive sits before the
 * stamp, so it does not depend on the level. The control source, the combining node, the journal sink and the
 * sealing step have parallelism 1; nothing else sets it.
 *
 * <p>{@link #run} starts a new submission before the graph is built: {@link ZoneEpisodeBootstrap#startFresh}
 * closes what the earlier submission left open and gives the last episode and incident numbers per zone, which
 * the zone book continues from.
 */
public record WaterNetworkJob(String jobName) implements Job {

    public static final String READINGS_SOURCE_UID = "readings-kafka-source";
    public static final String PACK_DECODER_UID = "water-pack-decoder";
    public static final String REGISTRY_DECODER_UID = "device-registry-decoder";
    public static final String REGISTRY_JOIN_UID = "device-registry-join";
    public static final String READING_PREPARE_UID = "reading-prepare";
    public static final String CONTROL_SOURCE_UID = "provenance-control-source";
    public static final String ZONE_WINDOW_UID = "zone-window";

    @Override
    public void run(StreamExecutionEnvironment env, ParameterTool params) throws Exception {
        ZoneEpisodeStore store = new HttpZoneEpisodeStore(params);
        ZoneEpisodeBootstrap.LastNumbers last = ZoneEpisodeBootstrap.startFresh(store, params);
        build(env, params, store, last.getEpisodeSeqByZone(), last.getIncidentSeqByZone());
        env.execute(jobName);
    }

    /**
     * Builds the graph without running it and without a call to the store; the graph test calls this. The two
     * maps are the last numbers per zone of {@link ZoneEpisodeBootstrap#startFresh}.
     */
    public static void build(StreamExecutionEnvironment env, ParameterTool params, ZoneEpisodeStore store,
                             Map<String, Integer> lastEpisodeSeqByZone,
                             Map<String, Integer> lastIncidentSeqByZone) {
        // The run parameters become the job's global parameters, so Flink REST (/jobs/<id>/config, user-config)
        // shows the level keys this submission runs with; the web app reads the mode and schedule from there.
        env.getConfig().setGlobalJobParameters(params);

        DataStream<WaterReading> decoded = env
                .fromSource(WaterSources.readings(params), WatermarkStrategy.noWatermarks(), READINGS_SOURCE_UID)
                .uid(READINGS_SOURCE_UID)
                .name(READINGS_SOURCE_UID)
                .flatMap(new WaterPackDecoder())
                .uid(PACK_DECODER_UID)
                .name(PACK_DECODER_UID);

        // The registry source decodes the JSON rows itself, so its vertex is the registry decoder.
        DataStream<DeviceRecord> registry = env
                .fromSource(WaterSources.registry(params), WatermarkStrategy.noWatermarks(), REGISTRY_DECODER_UID)
                .uid(REGISTRY_DECODER_UID)
                .name(REGISTRY_DECODER_UID);

        registry.sinkTo(WaterSinks.registrySink(params))
                .uid(WaterSinks.REGISTRY_SINK_UID)
                .name(WaterSinks.REGISTRY_SINK_UID);

        SingleOutputStreamOperator<WaterReading> prepared = decoded
                .keyBy(new ReadingDevice())
                .connect(registry.keyBy(new RecordDevice()))
                .process(new DeviceRegistryJoin())
                .uid(REGISTRY_JOIN_UID)
                .name(REGISTRY_JOIN_UID)
                .map(new ReadingPrepare())
                .uid(READING_PREPARE_UID)
                .name(READING_PREPARE_UID);

        prepared.sinkTo(WaterSinks.archiveSink(params))
                .uid(WaterSinks.ARCHIVE_SINK_UID)
                .name(WaterSinks.ARCHIVE_SINK_UID);

        DataStream<ProvenanceControlMessage> ceiling = env
                .fromSource(selectControlSource(params),
                        WatermarkStrategy.noWatermarks(), CONTROL_SOURCE_UID)
                .returns(Types.POJO(ProvenanceControlMessage.class))
                .setParallelism(1)
                .uid(CONTROL_SOURCE_UID)
                .name(CONTROL_SOURCE_UID);

        // The stamp sits before keyBy(zoneId): a non-keyed operator sends the drain signal on every channel.
        ZoneLevelGraph.Attached<WaterReading> levels = ZoneLevelGraph.attach(env, prepared, ceiling, params,
                lastEpisodeSeqByZone, lastIncidentSeqByZone);

        SingleOutputStreamOperator<ZoneWindowResult> windows = levels.stamped()
                .keyBy(new ReadingZone())
                .window(TumblingProcessingTimeWindows.of(
                        Duration.ofSeconds(params.getInt("processing.windows.size.seconds"))))
                .aggregate(new ZoneWindowAggregate(), new ZoneWindowFunction(params))
                .uid(ZONE_WINDOW_UID)
                .name(ZONE_WINDOW_UID);

        // Contract 3.4 order inside the window function: WATCH, alerts, result, documents.
        windows.getSideOutput(ZoneWindowFunction.WATCH)
                .sinkTo(WaterSinks.zoneWatchSink(params))
                .uid(WaterSinks.ZONE_WATCH_SINK_UID)
                .name(WaterSinks.ZONE_WATCH_SINK_UID);

        windows.getSideOutput(ZoneWindowFunction.ALERTS)
                .sinkTo(WaterSinks.zoneAlertSink(params))
                .uid(WaterSinks.ZONE_ALERT_SINK_UID)
                .name(WaterSinks.ZONE_ALERT_SINK_UID);

        windows.sinkTo(WaterSinks.zoneWindowsSink(params))
                .uid(WaterSinks.ZONE_WINDOWS_SINK_UID)
                .name(WaterSinks.ZONE_WINDOWS_SINK_UID);

        // The router is chained to the window and the sink writer to the router: the window fire, the routing
        // and the hand-over to the writer run in one call, which the drain of the router relies on.
        SingleOutputStreamOperator<StorageDocument> routed = windows.getSideOutput(ZoneWindowFunction.PROVENANCE)
                .transform(ZoneEpisodeRouter.UID, TypeInformation.of(StorageDocument.class),
                        new ZoneEpisodeRouter(params))
                .uid(ZoneEpisodeRouter.UID)
                .name(ZoneEpisodeRouter.UID);

        routed.sinkTo(WaterSinks.provenanceSink(params))
                .uid(WaterSinks.PROVENANCE_SINK_UID)
                .name(WaterSinks.PROVENANCE_SINK_UID);

        // The sealing step: first input the reports of every router subtask, second the events of the zone book.
        // It writes to the store itself and emits nothing, so nothing follows it.
        routed.getSideOutput(ZoneEpisodeRouter.REPORTS)
                .connect(levels.bookEvents())
                .transform(ZoneEpisodeSealer.UID, Types.VOID, new ZoneEpisodeSealer(params, store))
                .setParallelism(1)
                .setMaxParallelism(1)
                .uid(ZoneEpisodeSealer.UID)
                .name(ZoneEpisodeSealer.UID);
    }

    /**
     * Selects the ceiling source by {@code control.source.type}. All three emit the shared
     * {@link ProvenanceControlMessage}. Unknown values fail fast.
     *
     * <ul>
     *   <li>{@code scheduled} (default) &rarr; {@link ScheduledControlSource}: deterministic level schedule.</li>
     *   <li>{@code cpu} &rarr; the resource {@link ProvenanceControlSource}.</li>
     *   <li>{@code backpressure} &rarr; {@link BackpressureControlSource}, the demo build's default through
     *       demo.properties.</li>
     * </ul>
     *
     * <p>demo: moved here unchanged from the copied storage job when that job was removed (see NOTICE).
     */
    public static Source<ProvenanceControlMessage, ?, ?> selectControlSource(ParameterTool parameters) {
        String type = parameters.get("control.source.type", "scheduled");
        return switch (type) {
            case "scheduled" -> new ScheduledControlSource(parameters);
            case "cpu" -> new ProvenanceControlSource(parameters);
            case "backpressure" -> new BackpressureControlSource(withStorageBackpressureTarget(parameters));
            default -> throw new IllegalArgumentException(
                    "Unknown control.source.type '" + type + "' (expected: scheduled | cpu | backpressure)");
        };
    }

    /**
     * The copied {@link BackpressureControlSource} reads {@code control.target.operator.name} internally and must
     * not be edited, so it gets an adjusted copy of the parameters whose target is
     * {@code storage.control.target.operator.name} (the zone level stamp in demo.properties), the vertex upstream
     * of the window {@code keyBy} shuffle.
     *
     * <p>demo: moved here unchanged from the copied storage job when that job was removed (see NOTICE).
     */
    static ParameterTool withStorageBackpressureTarget(ParameterTool parameters) {
        String target = parameters.get("storage.control.target.operator.name", "storage-provenance-control-function");
        Map<String, String> merged = new HashMap<>(parameters.toMap());
        merged.put("control.target.operator.name", target);
        return ParameterTool.fromMap(merged);
    }

    /**
     * Named selectors, not method references: with two method references to one inherited getter in a capturing
     * class, {@code $deserializeLambda$} dispatches on the impl method only, and after the job graph is
     * deserialized on the cluster a selector can resolve to the wrong lambda. A named class has no such ambiguity.
     */
    private static final class ReadingDevice implements KeySelector<WaterReading, String> {
        @Override
        public String getKey(WaterReading reading) {
            return reading.getDeviceId();
        }
    }

    private static final class RecordDevice implements KeySelector<DeviceRecord, String> {
        @Override
        public String getKey(DeviceRecord record) {
            return record.getDeviceId();
        }
    }

    private static final class ReadingZone implements KeySelector<WaterReading, String> {
        @Override
        public String getKey(WaterReading reading) {
            return reading.getZoneId();
        }
    }
}
