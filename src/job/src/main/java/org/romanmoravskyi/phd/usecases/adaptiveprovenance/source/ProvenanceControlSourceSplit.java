package org.romanmoravskyi.phd.usecases.adaptiveprovenance.source;

import org.apache.flink.api.connector.source.SourceSplit;

public record ProvenanceControlSourceSplit(String splitId) implements SourceSplit {
}
