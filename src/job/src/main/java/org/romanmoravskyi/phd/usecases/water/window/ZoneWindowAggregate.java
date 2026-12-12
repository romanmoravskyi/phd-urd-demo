package org.romanmoravskyi.phd.usecases.water.window;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.romanmoravskyi.phd.usecases.water.level.WaterLevel;
import org.romanmoravskyi.phd.usecases.water.model.WaterReading;
import org.romanmoravskyi.phd.usecases.water.provenance.WaterProvenanceStrategy;
import org.romanmoravskyi.phd.usecases.water.provenance.WaterStrategies;

import java.io.Serializable;

/**
 * Window aggregate of a zone: folds the readings of one zone and one window into a {@link ZoneWindowAccumulator}
 * and hands it, unchanged, to the window function. The strategy of the level is chosen lazily, once, on the
 * first reading of the window, as {@code GraphAwareProvenanceStrategy.initialize} does in the copied job.
 */
public class ZoneWindowAggregate
        implements AggregateFunction<WaterReading, ZoneWindowAccumulator, ZoneWindowAccumulator> {

    private static final long serialVersionUID = 1L;

    /** Picks the strategy of a level; {@link WaterStrategies#forLevel} is the factory of the job. */
    @FunctionalInterface
    public interface StrategyFactory extends Serializable {
        WaterProvenanceStrategy forLevel(WaterLevel level);
    }

    private final StrategyFactory strategies;

    public ZoneWindowAggregate() {
        this(WaterStrategies::forLevel);
    }

    public ZoneWindowAggregate(StrategyFactory strategies) {
        this.strategies = strategies;
    }

    @Override
    public ZoneWindowAccumulator createAccumulator() {
        return new ZoneWindowAccumulator();
    }

    @Override
    public ZoneWindowAccumulator add(WaterReading reading, ZoneWindowAccumulator accumulator) {
        accumulator.add(reading, strategies);
        return accumulator;
    }

    @Override
    public ZoneWindowAccumulator getResult(ZoneWindowAccumulator accumulator) {
        return accumulator;
    }

    @Override
    public ZoneWindowAccumulator merge(ZoneWindowAccumulator a, ZoneWindowAccumulator b) {
        throw new UnsupportedOperationException("merge");
    }
}
