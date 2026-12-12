package org.romanmoravskyi.phd.usecases.water.ingest;

import org.romanmoravskyi.phd.usecases.water.model.WaterReading;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;

public class ReadingPrepareTest {

    private static WaterReading reading(double raw, double factor, double offset, double min, double max) {
        WaterReading r = new WaterReading();
        r.setRawValue(raw);
        r.setFactor(factor);
        r.setCalibrationOffset(offset);
        r.setMin(min);
        r.setMax(max);
        return r;
    }

    private static WaterReading prepare(WaterReading r) {
        return new ReadingPrepare().map(r);
    }

    @Test
    public void pascalsBecomeBarWithTheOffset() {
        WaterReading r = prepare(reading(400_000.0, 0.00001, 0.02, 0, 16));
        assertEquals(r.getConvertedValue(), 4.0, 1e-9);
        assertEquals(r.getValue(), 4.02, 1e-9);
        assertEquals(r.getFlag(), WaterReading.FLAG_OK);
        assertNull(r.getExcludedReason());
    }

    @Test
    public void litresPerSecondBecomeCubicMetresPerHour() {
        WaterReading r = prepare(reading(100.0, 3.6, -0.5, 0, 400));
        assertEquals(r.getConvertedValue(), 360.0, 1e-9);
        assertEquals(r.getValue(), 359.5, 1e-9);
        assertEquals(r.getFlag(), WaterReading.FLAG_OK);
    }

    @Test
    public void barKeepsItsValue() {
        WaterReading r = prepare(reading(4.1, 1.0, 0.0, 0, 16));
        assertEquals(r.getConvertedValue(), 4.1, 1e-9);
        assertEquals(r.getValue(), 4.1, 1e-9);
    }

    @Test
    public void boundsAreInsideAndJustOutsideIsUnusableByRange() {
        assertEquals(prepare(reading(0.0, 1.0, 0, 0, 16)).getFlag(), "OK");
        assertEquals(prepare(reading(16.0, 1.0, 0, 0, 16)).getFlag(), "OK");
        for (double raw : new double[] {-0.0001, 16.0001, Double.NaN}) {
            WaterReading r = prepare(reading(raw, 1.0, 0, 0, 16));
            assertEquals(r.getFlag(), WaterReading.FLAG_UNUSABLE);
            assertEquals(r.getExcludedReason(), WaterReading.EXCLUDED_RANGE);
        }
        // the range is in the converted unit: 1 700 000 Pa is 17 bar
        assertEquals(prepare(reading(1_700_000.0, 0.00001, 0, 0, 16)).getFlag(), "UNUSABLE");
    }
}
