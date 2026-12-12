package org.romanmoravskyi.phd.usecases.water.ingest;

import org.apache.flink.api.common.functions.MapFunction;
import org.romanmoravskyi.phd.usecases.water.model.WaterReading;

/**
 * Stages 3 and 4. {@code convertedValue = rawValue * factor} (Pa to bar, l/s to m3/h), and
 * {@code value = convertedValue + calibrationOffset}. The range of the kind (in the converted unit, bounds
 * included) is checked on {@code convertedValue}: a reading outside it, or not a number, gets the flag
 * {@code UNUSABLE} and the reason {@code RANGE}; any other reading gets {@code OK} and no reason.
 */
public class ReadingPrepare implements MapFunction<WaterReading, WaterReading> {

    private static final long serialVersionUID = 1L;

    @Override
    public WaterReading map(WaterReading reading) {
        double converted = reading.getRawValue() * reading.getFactor();
        reading.setConvertedValue(converted);
        reading.setValue(converted + reading.getCalibrationOffset());
        boolean inRange = converted >= reading.getMin() && converted <= reading.getMax();
        reading.setFlag(inRange ? WaterReading.FLAG_OK : WaterReading.FLAG_UNUSABLE);
        reading.setExcludedReason(inRange ? null : WaterReading.EXCLUDED_RANGE);
        return reading;
    }
}
