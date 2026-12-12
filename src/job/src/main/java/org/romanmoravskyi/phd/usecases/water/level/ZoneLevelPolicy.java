package org.romanmoravskyi.phd.usecases.water.level;

import org.romanmoravskyi.phd.provenance.level.LevelTransitionPolicy;

import java.io.Serializable;

/**
 * Level of one zone: the lower of the ceiling and the zone's request. A zone under watch that holds a detailed
 * slot asks for DETAILED; a zone without a slot and a zone not under watch ask for CONTEXT. The policy keeps no
 * counters, so one instance serves every zone.
 */
public final class ZoneLevelPolicy implements LevelTransitionPolicy<WaterLevel, ZoneLevelPolicy.Input> {

    private static final long serialVersionUID = 1L;

    @Override
    public WaterLevel initial() {
        return WaterLevel.CONTEXT;
    }

    @Override
    public WaterLevel next(WaterLevel current, Input signal) {
        WaterLevel request = signal.isGranted() ? WaterLevel.DETAILED : WaterLevel.CONTEXT;
        return WaterLevels.SET.lower(signal.getCeiling(), request);
    }

    /** The ceiling from the control source and whether the zone holds a detailed slot. */
    public static final class Input implements Serializable {

        private static final long serialVersionUID = 1L;

        private final WaterLevel ceiling;
        private final boolean granted;

        public Input(WaterLevel ceiling, boolean granted) {
            if (ceiling == null) {
                throw new IllegalArgumentException("Ceiling must not be null");
            }
            this.ceiling = ceiling;
            this.granted = granted;
        }

        public WaterLevel getCeiling() {
            return ceiling;
        }

        public boolean isGranted() {
            return granted;
        }
    }
}
