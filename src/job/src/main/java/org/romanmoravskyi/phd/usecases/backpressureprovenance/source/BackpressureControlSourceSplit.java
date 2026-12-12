package org.romanmoravskyi.phd.usecases.backpressureprovenance.source;

import org.apache.flink.api.connector.source.SourceSplit;

public record BackpressureControlSourceSplit(String splitId) implements SourceSplit {
}
