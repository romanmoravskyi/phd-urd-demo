package org.romanmoravskyi.phd.usecases.water.level;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.AbstractDeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.ProvenanceControlMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Map;

/**
 * Attaches the zone levels to a stream of readings.
 *
 * <pre>
 * ceiling (control source, parallelism 1, built by the caller) ----------+
 * control.zone-watch (zone-watch-kafka-source, latest offset on a fresh submission) --+-> zone-level-combiner (1)
 *     journal -> zone-level-kafka-sink (output.zone-level)   book events -> bookEvents
 *     plan -> broadcast() -> zone-level-stamp (before keyBy(zoneId)) -> stamped
 * </pre>
 *
 * <p>One combining node gives every stamp subtask the same plans in the same order. The stamp is a non-keyed
 * two-input operator, so it can emit the drain watermark on every channel; the caller keys {@code stamped} by zone.
 * The watch topic is read from the latest offset on a submission without state and from the restored offsets after a
 * restore. The journal is written at least once, as the alert sink of the copied job.
 */
public final class ZoneLevelGraph {

    private static final Logger LOG = LoggerFactory.getLogger(ZoneLevelGraph.class);

    /** The uids and vertex names of contract 9.1. */
    public static final String WATCH_SOURCE_UID = "zone-watch-kafka-source";
    public static final String COMBINER_UID = "zone-level-combiner";
    public static final String STAMP_UID = ZoneLevelStampOperator.UID;
    public static final String JOURNAL_SINK_UID = "zone-level-kafka-sink";

    private ZoneLevelGraph() {
    }

    /** The stamped readings (not yet keyed) and the events of the zone book. */
    public record Attached<T>(SingleOutputStreamOperator<T> stamped, DataStream<ZoneBookEvent> bookEvents) {
    }

    public static <T extends ZoneStamped> Attached<T> attach(StreamExecutionEnvironment env, DataStream<T> readings,
                                                             DataStream<ProvenanceControlMessage> ceiling,
                                                             ParameterTool params,
                                                             Map<String, Integer> lastEpisodeSeqByZone,
                                                             Map<String, Integer> lastIncidentSeqByZone) {
        ZoneLevelSettings settings = ZoneLevelSettings.fromParams(params);

        DataStream<ZoneWatchEvent> watch = env
                .fromSource(watchSource(params, settings), WatermarkStrategy.noWatermarks(), WATCH_SOURCE_UID)
                .returns(TypeInformation.of(ZoneWatchEvent.class))
                .uid(WATCH_SOURCE_UID)
                .name(WATCH_SOURCE_UID);

        SingleOutputStreamOperator<ZoneLevelPlan> plans = ceiling
                .connect(watch)
                .process(new ZoneLevelCombinerFunction(settings, params.getRequired("run.id"),
                        lastEpisodeSeqByZone, lastIncidentSeqByZone))
                .returns(TypeInformation.of(ZoneLevelPlan.class))
                .setParallelism(1)
                .setMaxParallelism(1)
                .uid(COMBINER_UID)
                .name(COMBINER_UID);

        plans.getSideOutput(ZoneLevelCombinerFunction.JOURNAL)
                .sinkTo(journalSink(params, settings))
                .setParallelism(1)
                .uid(JOURNAL_SINK_UID)
                .name(JOURNAL_SINK_UID);

        SingleOutputStreamOperator<T> stamped = readings
                .connect(plans.broadcast())
                .transform(STAMP_UID, readings.getType(), new ZoneLevelStampOperator<T>())
                .uid(STAMP_UID)
                .name(STAMP_UID);

        return new Attached<>(stamped, plans.getSideOutput(ZoneLevelCombinerFunction.BOOK_EVENTS));
    }

    /** The watch topic: JSON {@link ZoneWatchEvent}, latest offset on a submission without state. */
    static KafkaSource<ZoneWatchEvent> watchSource(ParameterTool params, ZoneLevelSettings settings) {
        return KafkaSource.<ZoneWatchEvent>builder()
                .setBootstrapServers(params.getRequired("source.bootstrap.servers"))
                .setTopics(settings.getWatchTopic())
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new WatchEventDeserializer())
                .build();
    }

    /** The journal topic: JSON {@link ZoneLevelChange}, no key, at least once. */
    static KafkaSink<ZoneLevelChange> journalSink(ParameterTool params, ZoneLevelSettings settings) {
        return KafkaSink.<ZoneLevelChange>builder()
                .setBootstrapServers(params.getRequired("sink.bootstrap.servers"))
                .setRecordSerializer(KafkaRecordSerializationSchema.<ZoneLevelChange>builder()
                        .setTopic(settings.getChangeTopic())
                        .setValueSerializationSchema(ZoneLevelGraph::json)
                        .build())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
    }

    private static final ObjectMapper JSON = new ObjectMapper();

    static byte[] json(ZoneLevelChange change) {
        try {
            return JSON.writeValueAsBytes(change);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot write a ZoneLevelChange as JSON", e);
        }
    }

    /** JSON of the watch topic; a message that is not a watch event is skipped with a log line. */
    static final class WatchEventDeserializer extends AbstractDeserializationSchema<ZoneWatchEvent> {

        private static final long serialVersionUID = 1L;

        private transient ObjectMapper mapper;

        @Override
        public ZoneWatchEvent deserialize(byte[] message) throws IOException {
            if (mapper == null) {
                mapper = new ObjectMapper();
            }
            if (message == null) {
                return null;
            }
            try {
                return mapper.readValue(message, ZoneWatchEvent.class);
            } catch (IOException e) {
                LOG.warn("Skipping a message of the watch topic that is not a ZoneWatchEvent: {}", e.getMessage());
                return null;
            }
        }
    }
}
