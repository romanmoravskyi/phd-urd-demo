package org.romanmoravskyi.phd.usecases.water.provenance;

import org.romanmoravskyi.phd.usecases.water.level.WaterLevel;

/** Picks the strategy of a level. Matches {@code ZoneWindowAggregate.StrategyFactory}. */
public final class WaterStrategies {

    private static final WaterProvenanceStrategy DETAILED = new DetailedStrategy();
    private static final WaterProvenanceStrategy CONTEXT = new ContextStrategy();
    private static final WaterProvenanceStrategy SUMMARY = new SummaryStrategy();
    private static final WaterProvenanceStrategy NONE = new NoneStrategy();

    private WaterStrategies() {
    }

    public static WaterProvenanceStrategy forLevel(WaterLevel level) {
        if (level == null) {
            throw new IllegalArgumentException("Level must not be null");
        }
        switch (level) {
            case DETAILED:
                return DETAILED;
            case CONTEXT:
                return CONTEXT;
            case SUMMARY:
                return SUMMARY;
            case NONE:
                return NONE;
            default:
                throw new IllegalArgumentException("No strategy for " + level);
        }
    }
}
