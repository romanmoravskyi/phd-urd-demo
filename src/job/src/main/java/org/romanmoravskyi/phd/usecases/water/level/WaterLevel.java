package org.romanmoravskyi.phd.usecases.water.level;

import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.provenance.level.DetailLevel;

/** Level of a zone, of a document and of the stream. Declared from the most to the least detailed. */
public enum WaterLevel implements DetailLevel {
    DETAILED,
    CONTEXT,
    SUMMARY,
    NONE;

    /** Maps a ceiling from the control source (DETAILED, SUMMARY or NONE) by name. */
    public static WaterLevel fromCeiling(ProvenanceLevel ceiling) {
        if (ceiling == null) {
            throw new IllegalArgumentException("Ceiling must not be null");
        }
        return valueOf(ceiling.name());
    }
}
