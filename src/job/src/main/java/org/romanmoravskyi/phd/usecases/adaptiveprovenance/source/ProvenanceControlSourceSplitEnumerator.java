package org.romanmoravskyi.phd.usecases.adaptiveprovenance.source;

import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;

import java.util.List;

public class ProvenanceControlSourceSplitEnumerator implements SplitEnumerator<ProvenanceControlSourceSplit, Void> {

    private final SplitEnumeratorContext<ProvenanceControlSourceSplit> context;
    private boolean assigned = false;

    public ProvenanceControlSourceSplitEnumerator(SplitEnumeratorContext<ProvenanceControlSourceSplit> context) {
        this.context = context;
    }

    @Override
    public void start() { }

    @Override
    public void handleSplitRequest(int subtaskId, String requesterHostname) {
        if (!assigned) {
            context.assignSplit(new ProvenanceControlSourceSplit("split-0"), subtaskId);
            assigned = true;
        }
    }

    @Override
    public void addSplitsBack(List<ProvenanceControlSourceSplit> splits, int subtaskId) { }

    @Override
    public void addReader(int subtaskId) { }

    @Override
    public Void snapshotState(long checkpointId) {
        return null;
    }

    @Override
    public void close() { }
}
