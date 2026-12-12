package org.romanmoravskyi.phd.usecases.water.provenance;

import org.romanmoravskyi.phd.usecases.water.level.WaterLevel;
import org.romanmoravskyi.phd.usecases.water.model.ZoneWindowResult;
import org.romanmoravskyi.phd.usecases.water.window.ZoneWindowAccumulator;

import java.util.List;

/** CONTEXT: one document of the zone (contract 7.3). */
public class ContextStrategy implements WaterProvenanceStrategy {

    private static final long serialVersionUID = 1L;

    @Override
    public WaterLevel level() {
        return WaterLevel.CONTEXT;
    }

    @Override
    public List<ProvenanceDocument> documents(ZoneWindowAccumulator window, ZoneWindowResult result,
                                              ProvenanceDocuments.RuleDetail rule) {
        return List.of(ProvenanceDocuments.context(window, result, rule));
    }
}
