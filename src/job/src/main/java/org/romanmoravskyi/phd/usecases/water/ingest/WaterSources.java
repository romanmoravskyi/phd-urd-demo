package org.romanmoravskyi.phd.usecases.water.ingest;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.romanmoravskyi.phd.common.helpers.SourceProvider;
import org.romanmoravskyi.phd.common.model.SenMLPack;
import org.romanmoravskyi.phd.usecases.water.model.DeviceRecord;

/** Kafka sources of the water job. */
public final class WaterSources {

    private WaterSources() {
    }

    /** SenML packs: the existing source ({@code source.*} keys), from the committed offsets, else the earliest. */
    public static KafkaSource<SenMLPack> readings(ParameterTool params) {
        return SourceProvider.getSenMLPackKafkaSource(params);
    }

    /** Registry rows: from the earliest offset ({@code source.registry.topic}, {@code source.registry.group}). */
    public static KafkaSource<DeviceRecord> registry(ParameterTool params) {
        return KafkaSource.<DeviceRecord>builder()
                .setBootstrapServers(params.getRequired("source.bootstrap.servers"))
                .setTopics(params.getRequired("source.registry.topic"))
                .setGroupId(params.getRequired("source.registry.group"))
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new DeviceRecordDeserializer())
                .build();
    }
}
