package org.romanmoravskyi.phd.usecases.water.level;

import org.romanmoravskyi.phd.provenance.level.OrderedLevelSet;

public final class WaterLevels {

    public static final OrderedLevelSet<WaterLevel> SET = OrderedLevelSet.<WaterLevel>builder()
            .level(WaterLevel.DETAILED)
            .level(WaterLevel.CONTEXT)
            .level(WaterLevel.SUMMARY)
            .level(WaterLevel.NONE)
            .build();

    private WaterLevels() {
    }
}
