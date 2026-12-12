package org.romanmoravskyi.phd.usecases.backpressureprovenance.source;

import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.ProvenanceControlMessage;

import java.nio.charset.StandardCharsets;

/**
 * Backpressure-driven control source. Same shape as
 * {@code usecases.adaptiveprovenance.source.ProvenanceControlSource}: parallelism-1, unbounded, emits the
 * shared {@link ProvenanceControlMessage} so the broadcast plane stays identical. Only the reader differs:
 * it derives the provenance level from Flink-native backpressure instead of JVM CPU/heap.
 */
public class BackpressureControlSource implements Source<ProvenanceControlMessage, BackpressureControlSourceSplit, Void> {

    private final ParameterTool parameters;

    public BackpressureControlSource(ParameterTool parameters) {
        this.parameters = parameters;
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.CONTINUOUS_UNBOUNDED;
    }

    @Override
    public SourceReader<ProvenanceControlMessage, BackpressureControlSourceSplit> createReader(SourceReaderContext readerContext) {
        return new BackpressureControlSourceReader(parameters, readerContext);
    }

    @Override
    public SplitEnumerator<BackpressureControlSourceSplit, Void> createEnumerator(SplitEnumeratorContext<BackpressureControlSourceSplit> enumContext) {
        return new BackpressureControlSourceSplitEnumerator(enumContext);
    }

    @Override
    public SplitEnumerator<BackpressureControlSourceSplit, Void> restoreEnumerator(SplitEnumeratorContext<BackpressureControlSourceSplit> enumContext, Void checkpoint) {
        return new BackpressureControlSourceSplitEnumerator(enumContext);
    }

    @Override
    public SimpleVersionedSerializer<BackpressureControlSourceSplit> getSplitSerializer() {
        return new SimpleVersionedSerializer<>() {
            @Override
            public int getVersion() {
                return 1;
            }

            @Override
            public byte[] serialize(BackpressureControlSourceSplit split) {
                return split.splitId().getBytes(StandardCharsets.UTF_8);
            }

            @Override
            public BackpressureControlSourceSplit deserialize(int version, byte[] serialized) {
                return new BackpressureControlSourceSplit(new String(serialized, StandardCharsets.UTF_8));
            }
        };
    }

    @Override
    public SimpleVersionedSerializer<Void> getEnumeratorCheckpointSerializer() {
        return new SimpleVersionedSerializer<>() {
            @Override
            public int getVersion() {
                return 1;
            }

            @Override
            public byte[] serialize(Void checkpoint) {
                return new byte[0];
            }

            @Override
            public Void deserialize(int version, byte[] serialized) {
                return null;
            }
        };
    }
}
