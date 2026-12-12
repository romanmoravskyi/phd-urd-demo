package org.romanmoravskyi.phd.usecases.water.provenance;

import org.romanmoravskyi.phd.usecases.water.level.WaterLevel;
import org.romanmoravskyi.phd.usecases.water.model.ZoneWindowResult;
import org.romanmoravskyi.phd.usecases.water.window.ZoneWindowAccumulator;

import java.io.Serializable;
import java.util.List;

/**
 * What a zone window keeps of its provenance at one level. The strategy is chosen once, on the first reading
 * of the window ({@link WaterStrategies#forLevel}); it holds no state, so it is the same for every window of
 * its level. Readings are kept by the accumulator, on the detailed level only.
 */
public interface WaterProvenanceStrategy extends Serializable {

    WaterLevel level();

    /** The documents of the window, in the order they leave the window function. */
    List<ProvenanceDocument> documents(ZoneWindowAccumulator window, ZoneWindowResult result,
                                       ProvenanceDocuments.RuleDetail rule);
}
