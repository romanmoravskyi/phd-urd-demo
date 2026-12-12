package org.romanmoravskyi.phd.usecases.storageprovenance.source;

import org.apache.flink.api.connector.source.SourceSplit;

/**
 * The single split for {@link ScheduledControlSource}. Identical shape to the CPU-driven
 * {@code ProvenanceControlSourceSplit}: the source is parallelism-1 and carries no partitionable work, so
 * the split is a bare id placeholder.
 */
public record ScheduledControlSourceSplit(String splitId) implements SourceSplit {
}
