package org.romanmoravskyi.phd.usecases.adaptiveprovenance.source;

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

public class ProvenanceControlSource implements Source<ProvenanceControlMessage, ProvenanceControlSourceSplit, Void> {

    private final ParameterTool parameters;

    public ProvenanceControlSource(ParameterTool parameters) {
        this.parameters = parameters;
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.CONTINUOUS_UNBOUNDED;
    }

    @Override
    public SourceReader<ProvenanceControlMessage, ProvenanceControlSourceSplit> createReader(SourceReaderContext readerContext) {
        return new ProvenanceControlSourceReader(parameters, readerContext);
    }

    @Override
    public SplitEnumerator<ProvenanceControlSourceSplit, Void> createEnumerator(SplitEnumeratorContext<ProvenanceControlSourceSplit> enumContext) {
        return new ProvenanceControlSourceSplitEnumerator(enumContext);
    }

    @Override
    public SplitEnumerator<ProvenanceControlSourceSplit, Void> restoreEnumerator(SplitEnumeratorContext<ProvenanceControlSourceSplit> enumContext, Void checkpoint) {
        return new ProvenanceControlSourceSplitEnumerator(enumContext);
    }

    @Override
    public SimpleVersionedSerializer<ProvenanceControlSourceSplit> getSplitSerializer() {
        return new SimpleVersionedSerializer<>() {
            @Override
            public int getVersion() {
                return 1;
            }

            @Override
            public byte[] serialize(ProvenanceControlSourceSplit split) {
                return split.splitId().getBytes(StandardCharsets.UTF_8);
            }

            @Override
            public ProvenanceControlSourceSplit deserialize(int version, byte[] serialized) {
                return new ProvenanceControlSourceSplit(new String(serialized, StandardCharsets.UTF_8));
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
