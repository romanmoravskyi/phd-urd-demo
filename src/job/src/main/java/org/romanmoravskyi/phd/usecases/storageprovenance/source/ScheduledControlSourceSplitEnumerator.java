package org.romanmoravskyi.phd.usecases.storageprovenance.source;

import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;

import java.util.List;

/**
 * Assigns the sole split to the sole reader. Copied unchanged in behavior from the
 * CPU-driven {@code ProvenanceControlSourceSplitEnumerator}: a parallelism-1 source, one split ("split-0"),
 * no checkpointed enumerator state.
 */
public class ScheduledControlSourceSplitEnumerator implements SplitEnumerator<ScheduledControlSourceSplit, Void> {

    private final SplitEnumeratorContext<ScheduledControlSourceSplit> context;
    private boolean assigned = false;

    public ScheduledControlSourceSplitEnumerator(SplitEnumeratorContext<ScheduledControlSourceSplit> context) {
        this.context = context;
    }

    @Override
    public void start() { }

    @Override
    public void handleSplitRequest(int subtaskId, String requesterHostname) {
        if (!assigned) {
            context.assignSplit(new ScheduledControlSourceSplit("split-0"), subtaskId);
            assigned = true;
        }
    }

    @Override
    public void addSplitsBack(List<ScheduledControlSourceSplit> splits, int subtaskId) { }

    @Override
    public void addReader(int subtaskId) { }

    @Override
    public Void snapshotState(long checkpointId) {
        return null;
    }

    @Override
    public void close() { }
}
