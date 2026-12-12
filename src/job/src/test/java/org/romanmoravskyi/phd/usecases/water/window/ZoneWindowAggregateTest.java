package org.romanmoravskyi.phd.usecases.water.window;

import org.romanmoravskyi.phd.usecases.water.level.WaterLevel;
import org.romanmoravskyi.phd.usecases.water.model.WaterReading;
import org.romanmoravskyi.phd.usecases.water.provenance.WaterProvenanceStrategy;
import org.romanmoravskyi.phd.usecases.water.provenance.WaterStrategies;
import org.testng.annotations.Test;

import java.util.ArrayList;
import java.util.List;

import static org.romanmoravskyi.phd.usecases.water.window.WindowTestData.pressureId;
import static org.romanmoravskyi.phd.usecases.water.window.WindowTestData.reading;
import static org.romanmoravskyi.phd.usecases.water.window.WindowTestData.unusable;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;

public class ZoneWindowAggregateTest {

    @Test
    public void stampOfTheWindowIsThatOfTheFirstReadingEvenIfLaterOnesDiffer() {
        ZoneWindowAggregate aggregate = new ZoneWindowAggregate();
        ZoneWindowAccumulator acc = aggregate.createAccumulator();
        WaterReading first = reading("P-017-0", "pressure", 4.0, WaterLevel.CONTEXT, 7);
        WaterReading later = reading("P-017-1", "pressure", 4.2, WaterLevel.DETAILED, 8);
        later.setEpisodeKey("z017-0004");
        later.setEpisodeSeq(4);
        later.setIncidentId("inc-z017-0002");
        aggregate.add(first, acc);
        aggregate.add(later, acc);

        assertEquals(acc.getLevel(), WaterLevel.CONTEXT);
        assertEquals(acc.getEpisodeKey(), "z017-0003");
        assertEquals(acc.getEpisodeSeq(), 3);
        assertEquals(acc.getIncidentId(), "inc-z017-0001");
        assertEquals(acc.getChangeSeq(), 7L);
        assertEquals(acc.getZoneId(), "017");
        assertEquals(acc.getDistrictId(), "02");
        assertEquals(acc.getTupleCount(), 2);
    }

    @Test
    public void strategyIsChosenOnceAndLazily() {
        List<WaterLevel> asked = new ArrayList<>();
        WaterProvenanceStrategy chosen = WaterStrategies.forLevel(WaterLevel.NONE);
        ZoneWindowAggregate aggregate = new ZoneWindowAggregate(level -> {
            asked.add(level);
            return chosen;
        });
        ZoneWindowAccumulator acc = aggregate.createAccumulator();
        assertTrue(asked.isEmpty(), "nothing is chosen before a reading");
        assertNull(acc.getStrategy());

        aggregate.add(reading("P-017-0", "pressure", 4.0, WaterLevel.SUMMARY, 1), acc);
        aggregate.add(reading("P-017-1", "pressure", 4.1, WaterLevel.DETAILED, 2), acc);
        aggregate.add(reading("F-017", "flow", 120, WaterLevel.NONE, 3), acc);

        assertEquals(asked, List.of(WaterLevel.SUMMARY));
        assertSame(acc.getStrategy(), chosen);
    }

    @Test
    public void unusableReadingsStayOutOfTheMeanAndSensorsUsableIsSixOfSeven() {
        ZoneWindowAggregate aggregate = new ZoneWindowAggregate();
        ZoneWindowAccumulator acc = aggregate.createAccumulator();
        for (int n = 0; n < 7; n++) {
            for (int k = 0; k < 3; k++) {
                WaterReading r = reading(pressureId(n), "pressure", n == 3 ? 99.0 : 4.0 + n, WaterLevel.CONTEXT, 1);
                aggregate.add(n == 3 ? unusable(r) : r, acc);
            }
        }
        aggregate.add(reading("F-017", "flow", 120, WaterLevel.CONTEXT, 1), acc);
        ZoneWindowAccumulator result = aggregate.getResult(acc);

        assertEquals(result.sensorsTotal(), 7);
        assertEquals(result.sensorsUsable(), 6);
        assertEquals(result.excluded().get("P-017-3"), "RANGE");
        assertEquals(result.excluded().size(), 1);
        // sensors 0,1,2,4,5,6 average 4,5,6,8,9,10
        assertEquals(result.zoneMean(), 42.0 / 6, 1e-9);
        assertEquals(result.inletFlow(), 120.0, 1e-9);
        DeviceWindowStats bad = result.getDevices().get("P-017-3");
        assertEquals(bad.getReadingCount(), 3);
        assertEquals(bad.getUsedCount(), 0);
        assertEquals(bad.getRangeCount(), 3);
        assertNull(bad.avg());
    }

    @Test
    public void unusableReadingOfAUsableSensorIsOutsideItsAverage() {
        ZoneWindowAggregate aggregate = new ZoneWindowAggregate();
        ZoneWindowAccumulator acc = aggregate.createAccumulator();
        aggregate.add(reading("P-017-0", "pressure", 4.0, WaterLevel.CONTEXT, 1), acc);
        aggregate.add(reading("P-017-0", "pressure", 6.0, WaterLevel.CONTEXT, 1), acc);
        aggregate.add(unusable(reading("P-017-0", "pressure", 50.0, WaterLevel.CONTEXT, 1)), acc);
        DeviceWindowStats s = acc.getDevices().get("P-017-0");
        assertEquals(s.getReadingCount(), 3);
        assertEquals(s.getUsedCount(), 2);
        assertEquals(s.getRangeCount(), 1);
        assertEquals(s.avg(), 5.0, 1e-9);
        assertEquals(s.minOrNull(), 4.0, 1e-9);
        assertEquals(s.maxOrNull(), 6.0, 1e-9);
        assertEquals(acc.sensorsUsable(), 1);
    }

    @Test
    public void readingsAreKeptOnlyAtTheDetailedLevel() {
        for (WaterLevel level : WaterLevel.values()) {
            ZoneWindowAggregate aggregate = new ZoneWindowAggregate();
            ZoneWindowAccumulator acc = aggregate.createAccumulator();
            aggregate.add(reading("P-017-0", "pressure", 4.0, level, 1), acc);
            aggregate.add(reading("P-017-0", "pressure", 4.1, level, 1), acc);
            assertEquals(acc.getDevices().get("P-017-0").getReadings().size(), level == WaterLevel.DETAILED ? 2 : 0);
            assertEquals(acc.getTupleCount(), 2);
        }
    }

    @Test
    public void registryVersionsOfTheWindowAreAllKept() {
        ZoneWindowAggregate aggregate = new ZoneWindowAggregate();
        ZoneWindowAccumulator acc = aggregate.createAccumulator();
        aggregate.add(reading("P-017-0", "pressure", 4.0, WaterLevel.CONTEXT, 1), acc);
        WaterReading changed = reading("P-017-0", "pressure", 4.1, WaterLevel.CONTEXT, 1);
        changed.setRegistryVersion(42);
        changed.setRegistryValidFrom(2_000L);
        changed.setCalibrationOffset(0.02);
        aggregate.add(changed, acc);
        var versions = acc.getDevices().get("P-017-0").getRegistryVersions();
        assertEquals(versions.keySet().stream().toList(), List.of(41, 42));
        assertEquals(versions.get(42).getValidFrom(), 2_000L);
        assertNotNull(versions.get(42).getSerialNumber());
    }

    @Test
    public void readingWithoutALevelIsRejected() {
        ZoneWindowAggregate aggregate = new ZoneWindowAggregate();
        ZoneWindowAccumulator acc = aggregate.createAccumulator();
        WaterReading r = reading("P-017-0", "pressure", 4.0, null, 1);
        try {
            aggregate.add(r, acc);
            throw new AssertionError("expected IllegalStateException");
        } catch (IllegalStateException expected) {
            // fine
        }
    }
}
