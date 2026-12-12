package org.romanmoravskyi.phd.usecases.water.provenance;

import org.romanmoravskyi.phd.usecases.water.level.WaterLevel;
import org.romanmoravskyi.phd.usecases.water.model.ZoneWindowResult;
import org.romanmoravskyi.phd.usecases.water.window.ZoneWindowAccumulator;

import java.util.Collections;
import java.util.List;

/** NONE: no documents. The result of the window, the alerts and WATCH still leave the window function. */
public class NoneStrategy implements WaterProvenanceStrategy {

    private static final long serialVersionUID = 1L;

    @Override
    public WaterLevel level() {
        return WaterLevel.NONE;
    }

    @Override
    public List<ProvenanceDocument> documents(ZoneWindowAccumulator window, ZoneWindowResult result,
                                              ProvenanceDocuments.RuleDetail rule) {
        return Collections.emptyList();
    }
}
