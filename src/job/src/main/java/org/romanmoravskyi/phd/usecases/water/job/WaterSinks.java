package org.romanmoravskyi.phd.usecases.water.job;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.opensearch.sink.Opensearch2Sink;
import org.apache.flink.connector.opensearch.sink.Opensearch2SinkBuilder;
import org.apache.http.HttpHost;
import org.opensearch.action.index.IndexRequest;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.StorageDocument;
import org.romanmoravskyi.phd.usecases.water.level.ZoneWatchEvent;
import org.romanmoravskyi.phd.usecases.water.model.DeviceRecord;
import org.romanmoravskyi.phd.usecases.water.model.WaterReading;
import org.romanmoravskyi.phd.usecases.water.model.ZoneAlert;
import org.romanmoravskyi.phd.usecases.water.model.ZoneWindowResult;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The sinks of the water job.
 *
 * <ul>
 *   <li>The readings archive (contract 7.6): every prepared reading goes to the index {@code readings-archive}, at
 *       every level, through the slowed Toxiproxy path ({@code sink.opensearch.hostname} and {@code .port}). The
 *       archive is the steady write load that makes the storage path slow enough for backpressure to build up, so
 *       it has its own bulk keys and does not take the shared ones.</li>
 *   <li>The provenance documents, also through Toxiproxy, written as {@link StorageDocument}: index or alias,
 *       {@code _id}, body ({@code sink.opensearch.provenance.batch.size}).</li>
 *   <li>The window results ({@code zone-windows.aggregated}) and the device registry ({@code device-registry}),
 *       directly to OpenSearch, each with its own host and port keys.</li>
 *   <li>The zone alerts ({@code output.zone-alert}) and the WATCH events ({@code control.zone-watch}) to Kafka,
 *       JSON with the zone as the key, at least once: exactly once would hold a WATCH until the checkpoint.</li>
 * </ul>
 */
public final class WaterSinks {

    /** The uid and name of the archive sink vertex (contract 9.1). */
    public static final String ARCHIVE_SINK_UID = "readings-archive-sink";
    /** The uid and name of the provenance sink vertex (contract 9.1). */
    public static final String PROVENANCE_SINK_UID = "provenance-sink";
    /** The uid and name of the window results sink vertex (contract 9.1). */
    public static final String ZONE_WINDOWS_SINK_UID = "zone-windows-sink";
    /** The uid and name of the registry sink vertex (contract 9.1). */
    public static final String REGISTRY_SINK_UID = "device-registry-sink";
    /** The uid and name of the alert sink vertex (contract 9.1). */
    public static final String ZONE_ALERT_SINK_UID = "zone-alert-kafka-sink";
    /** The uid and name of the WATCH sink vertex (contract 9.1). */
    public static final String ZONE_WATCH_SINK_UID = "zone-watch-kafka-sink";

    /** The write alias of the CONTEXT and SUMMARY documents (contract 6.1). */
    public static final String SUMMARY_WRITE_ALIAS = "provenance-summary-write";

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final TypeReference<LinkedHashMap<String, Object>> MAP = new TypeReference<>() { };

    private WaterSinks() {
    }

    public static Opensearch2Sink<WaterReading> archiveSink(ParameterTool params) {
        String index = params.get("sink.opensearch.archive.index", "readings-archive");
        return new Opensearch2SinkBuilder<WaterReading>()
                .setBulkFlushMaxActions(params.getInt("sink.opensearch.archive.batch.size", 1000))
                .setBulkFlushInterval(params.getInt("sink.opensearch.archive.batch.interval.milliseconds", 500))
                .setHosts(archiveHost(params))
                .setEmitter((reading, context, indexer) -> indexer.add(archiveRequest(index, reading)))
                .build();
    }

    /** The Toxiproxy host and port, the shared keys of the slowed storage path. */
    static HttpHost archiveHost(ParameterTool params) {
        return new HttpHost(params.get("sink.opensearch.hostname"), params.getInt("sink.opensearch.port"));
    }

    /** An index request without an id: OpenSearch assigns it. */
    static IndexRequest archiveRequest(String index, WaterReading reading) {
        return new IndexRequest(index).source(archiveDocument(reading));
    }

    /** The document of contract 7.6: exactly these eight fields. */
    static Map<String, Object> archiveDocument(WaterReading reading) {
        Map<String, Object> document = new LinkedHashMap<>();
        document.put("deviceId", reading.getDeviceId());
        document.put("zoneId", reading.getZoneId());
        document.put("kind", reading.getKind());
        document.put("timestamp", reading.getTimestamp());
        document.put("value", reading.getValue());
        document.put("flag", reading.getFlag());
        document.put("registryVersion", reading.getRegistryVersion());
        document.put("receivedAt", reading.getReceivedAt());
        return document;
    }

    /**
     * The provenance sink: one index request per {@link StorageDocument}, as the tiered sink of the copied job
     * writes them, through Toxiproxy. The flush interval is the shared one.
     */
    public static Opensearch2Sink<StorageDocument> provenanceSink(ParameterTool params) {
        return new Opensearch2SinkBuilder<StorageDocument>()
                .setBulkFlushMaxActions(params.getInt("sink.opensearch.provenance.batch.size"))
                .setBulkFlushInterval(params.getInt("sink.opensearch.batch.interval.milliseconds"))
                .setHosts(archiveHost(params))
                .setEmitter((document, context, indexer) -> indexer.add(storageRequest(document)))
                .build();
    }

    /** The index request of a storage document: its target, its id when it has one, its body. */
    static IndexRequest storageRequest(StorageDocument document) {
        IndexRequest request = new IndexRequest(document.getTargetAlias());
        if (document.getDocId() != null) {
            request.id(document.getDocId());
        }
        return request.source(document.getSource());
    }

    /** The window results: index {@code sink.opensearch.zone-windows.index}, directly, id of contract 7.5. */
    public static Opensearch2Sink<ZoneWindowResult> zoneWindowsSink(ParameterTool params) {
        String index = params.getRequired("sink.opensearch.zone-windows.index");
        return new Opensearch2SinkBuilder<ZoneWindowResult>()
                .setBulkFlushMaxActions(params.getInt("sink.opensearch.batch.size"))
                .setBulkFlushInterval(params.getInt("sink.opensearch.batch.interval.milliseconds"))
                .setHosts(new HttpHost(params.getRequired("sink.opensearch.zone-windows.hostname"),
                        params.getInt("sink.opensearch.zone-windows.port")))
                .setEmitter((result, context, indexer) -> indexer.add(zoneWindowRequest(index, result)))
                .build();
    }

    static IndexRequest zoneWindowRequest(String index, ZoneWindowResult result) {
        return new IndexRequest(index).id(result.id()).source(JSON.convertValue(result, MAP));
    }

    /** The registry rows: index {@code sink.opensearch.registry.index}, directly, id {@code {deviceId}-{version}}. */
    public static Opensearch2Sink<DeviceRecord> registrySink(ParameterTool params) {
        String index = params.getRequired("sink.opensearch.registry.index");
        return new Opensearch2SinkBuilder<DeviceRecord>()
                .setBulkFlushMaxActions(params.getInt("sink.opensearch.batch.size"))
                .setBulkFlushInterval(params.getInt("sink.opensearch.batch.interval.milliseconds"))
                .setHosts(new HttpHost(params.getRequired("sink.opensearch.registry.hostname"),
                        params.getInt("sink.opensearch.registry.port")))
                .setEmitter((record, context, indexer) -> indexer.add(registryRequest(index, record)))
                .build();
    }

    static IndexRequest registryRequest(String index, DeviceRecord record) {
        return new IndexRequest(index).id(record.getDeviceId() + "-" + record.getVersion())
                .source(JSON.convertValue(record, MAP));
    }

    /**
     * The WATCH events to {@code control.zone-watch}. The topic key {@code level.watch.topic} belongs to the level
     * part; until it is in the properties, the topic of contract 2 is used.
     */
    public static KafkaSink<ZoneWatchEvent> zoneWatchSink(ParameterTool params) {
        return jsonKafkaSink(params, params.get("level.watch.topic", "control.zone-watch"));
    }

    /** The zone alerts to the topic of {@code sink.zone-alert.topic} ({@code output.zone-alert}). */
    public static KafkaSink<ZoneAlert> zoneAlertSink(ParameterTool params) {
        return jsonKafkaSink(params, params.getRequired("sink.zone-alert.topic"));
    }

    private static <T> KafkaSink<T> jsonKafkaSink(ParameterTool params, String topic) {
        return KafkaSink.<T>builder()
                .setBootstrapServers(params.getRequired("sink.bootstrap.servers"))
                .setRecordSerializer(KafkaRecordSerializationSchema.<T>builder()
                        .setTopic(topic)
                        .setKeySerializationSchema(WaterSinks::zoneKey)
                        .setValueSerializationSchema(WaterSinks::json)
                        .build())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
    }

    /** The JSON of a message, camelCase as its fields. */
    static byte[] json(Object message) {
        try {
            return JSON.writeValueAsBytes(message);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot write " + message.getClass().getSimpleName() + " as JSON", e);
        }
    }

    /** The Kafka key: the {@code zoneId} field of the message, or none. */
    static byte[] zoneKey(Object message) {
        String zoneId = JSON.valueToTree(message).path("zoneId").asText(null);
        return zoneId == null ? null : zoneId.getBytes(StandardCharsets.UTF_8);
    }
}
