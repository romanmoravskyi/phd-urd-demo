package org.romanmoravskyi.phd.usecases.water.provenance;

import org.romanmoravskyi.phd.usecases.water.level.WaterLevel;
import org.romanmoravskyi.phd.usecases.water.model.ZoneWindowResult;
import org.romanmoravskyi.phd.usecases.water.window.ZoneWindowAccumulator;

import java.util.List;

/** DETAILED: one document per device with readings in the window and one document of the zone (contract 7.1, 7.2). */
public class DetailedStrategy implements WaterProvenanceStrategy {

    private static final long serialVersionUID = 1L;

    @Override
    public WaterLevel level() {
        return WaterLevel.DETAILED;
    }

    @Override
    public List<ProvenanceDocument> documents(ZoneWindowAccumulator window, ZoneWindowResult result,
                                              ProvenanceDocuments.RuleDetail rule) {
        return ProvenanceDocuments.detailed(window, result, rule);
    }
}
