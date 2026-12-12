package org.romanmoravskyi.phd.common.helpers;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.avro.AvroDeserializationSchema;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.romanmoravskyi.phd.common.model.SenMLPack;

/**
 * Kafka source for the readings stream.
 *
 * <p>Ported from {@code common/helpers/SourceProvider.java} of the aging-study code (see NOTICE). One change:
 * the deserialized type is {@link SenMLPack} (RFC 8428 SenML; demo: wording trimmed)
 * instead of that repo's flat {@code SensorReadingRawData}
 * ({@code sensorId} / {@code timestamp} / {@code value}). Everything else (bootstrap servers, topic,
 * group and committed-offsets-else-EARLIEST behaviour) is unchanged, so a dataset run resumes from its
 * committed offsets exactly as the graph-storage job did.
 *
 * <p>The pack is a batch: one Kafka record carries several SenML records for one device. The unpacking
 * into individual readings is the job's decoder, not this source's. (demo: reworded when the storage job was removed.)
 */
public class SourceProvider {

    public static KafkaSource<SenMLPack> getSenMLPackKafkaSource(ParameterTool parameters) {
        return KafkaSource.<SenMLPack>builder()
                .setBootstrapServers(parameters.get("source.bootstrap.servers"))
                .setTopics(parameters.get("source.topic"))
                .setGroupId(parameters.get("source.group"))
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setValueOnlyDeserializer(AvroDeserializationSchema.forSpecific(SenMLPack.class))
                .build();
    }
}
