package org.romanmoravskyi.phd.usecases.water.rule;

import org.apache.flink.api.java.utils.ParameterTool;
import org.romanmoravskyi.phd.usecases.water.level.WaterLevel;
import org.romanmoravskyi.phd.usecases.water.model.WaterReading;
import org.romanmoravskyi.phd.usecases.water.window.ZoneWindowAccumulator;
import org.romanmoravskyi.phd.usecases.water.window.ZoneWindowAggregate;
import org.testng.annotations.Test;

import java.util.List;
import java.util.Map;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

/** The rule on sequences of zone windows, with the settings of contract 9.1. */
public class AnomalyRuleTest {

    private static final double FLOW = 120.0;

    /** Static offset of each sensor, so the sensors of the zone are not all equal. */
    private static double nominal(int sensor) {
        return 4.0 + 0.01 * sensor;
    }

    private static WaterReading reading(String deviceId, String kind, double value) {
        WaterReading r = new WaterReading();
        r.setDeviceId(deviceId);
        r.setKind(kind);
        r.setZoneId("017");
        r.setDistrictId("02");
        r.setValue(value);
        r.setFlag(WaterReading.FLAG_OK);
        r.setLevel(WaterLevel.CONTEXT);
        return r;
    }

    /** A window of zone 017: each sensor at its nominal pressure times its factor, the flow times {@code flow}. */
    private static ZoneWindowAccumulator window(double[] factors, double flow) {
        ZoneWindowAggregate aggregate = new ZoneWindowAggregate();
        ZoneWindowAccumulator acc = aggregate.createAccumulator();
        for (int s = 0; s < 7; s++) {
            aggregate.add(reading("P-017-" + s, "pressure", nominal(s) * factors[s]), acc);
        }
        aggregate.add(reading("F-017", "flow", FLOW * flow), acc);
        return acc;
    }

    private static double[] all(double f) {
        return new double[] {f, f, f, f, f, f, f};
    }

    private static ZoneWindowAccumulator normal() {
        return window(all(1.0), 1.0);
    }

    /** Burst on section 017-2: P-017-3 and P-017-4 at -30 %, the rest at -10 %, inlet flow +40 %. */
    private static ZoneWindowAccumulator burst() {
        return window(new double[] {0.90, 0.90, 0.90, 0.70, 0.70, 0.90, 0.90}, 1.40);
    }

    /** Sensor fault: P-017-4 reads 25 % low, the rest as usual. */
    private static ZoneWindowAccumulator sensorFault() {
        return window(new double[] {1, 1, 1, 1, 0.75, 1, 1}, 1.0);
    }

    private final AnomalyRule rule = new AnomalyRule(RuleSettings.defaults());

    private AnomalyRule.Outcome run(AnomalyRule.State state, ZoneWindowAccumulator window) {
        return rule.evaluate(window, state);
    }

    private AnomalyRule.State warmed() {
        AnomalyRule.State state = new AnomalyRule.State();
        for (int i = 0; i < 5; i++) {
            assertTrue(run(state, normal()).getConditionsMet().isEmpty());
        }
        return state;
    }

    @Test
    public void burstGivesPressureDropInTheFirstWindowAndSensorDeviationInTheSecond() {
        AnomalyRule.State state = warmed();
        AnomalyRule.Outcome first = run(state, burst());
        assertEquals(first.getCauses(), List.of(AnomalyRule.PRESSURE_DROP));
        assertEquals(first.getConditionsMet(), List.of(AnomalyRule.PRESSURE_DROP, AnomalyRule.SENSOR_DEVIATION));
        assertTrue(first.isPressureBranch());
        assertEquals(first.getMetrics().sensorsDropped(8).size(), 7);
        assertTrue(first.getMetrics().getDropPct() >= 15, "zone drop " + first.getMetrics().getDropPct());
        assertTrue(first.getMetrics().getFlowRisePct() >= 30);
        assertEquals(first.getConsecutive(), Map.of("PRESSURE_DROP", 1, "SENSOR_DEVIATION", 1));

        AnomalyRule.Outcome second = run(state, burst());
        assertEquals(second.getCauses(), List.of(AnomalyRule.PRESSURE_DROP, AnomalyRule.SENSOR_DEVIATION));
        assertEquals(second.getConsecutive(), Map.of("PRESSURE_DROP", 2, "SENSOR_DEVIATION", 2));
    }

    @Test
    public void sensorFaultGivesOnlySensorDeviationInTheSecondWindow() {
        AnomalyRule.State state = warmed();
        AnomalyRule.Outcome first = run(state, sensorFault());
        assertEquals(first.getConditionsMet(), List.of(AnomalyRule.SENSOR_DEVIATION));
        assertTrue(first.getCauses().isEmpty());
        double zoneDrop = first.getMetrics().getDropPct();
        assertTrue(zoneDrop > 3 && zoneDrop < 4, "zone drop " + zoneDrop);
        assertEquals(first.getMetrics().getDeviations().get("P-017-4"), -25.0, 0.5);

        AnomalyRule.Outcome second = run(state, sensorFault());
        assertEquals(second.getCauses(), List.of(AnomalyRule.SENSOR_DEVIATION));
        assertFalse(second.getConditionsMet().contains(AnomalyRule.PRESSURE_DROP));
        for (int i = 0; i < 5; i++) {
            AnomalyRule.Outcome later = run(state, sensorFault());
            assertEquals(later.getCauses(), List.of(AnomalyRule.SENSOR_DEVIATION));
        }
    }

    @Test
    public void baselineStaysFrozenUntilCleanWindowsInARow() {
        AnomalyRule.State state = warmed();
        double before = run(state, normal()).getMetrics().getBaselineMean();
        AnomalyRule.Outcome cause = run(state, burst());
        assertFalse(cause.isBaselineFrozen());
        assertTrue(state.isBaselineFrozen());
        assertTrue(run(state, burst()).isBaselineFrozen());

        // Two clean windows, a window with a condition again, then three clean windows.
        assertFalse(run(state, normal()).isReleased());
        assertFalse(run(state, normal()).isReleased());
        AnomalyRule.Outcome again = run(state, burst());
        assertEquals(again.getMetrics().getBaselineMean(), before, 1e-12);
        assertFalse(again.isReleased());
        AnomalyRule.Outcome c1 = run(state, normal());
        AnomalyRule.Outcome c2 = run(state, normal());
        assertEquals(c1.getMetrics().getBaselineMean(), before, 1e-12);
        assertEquals(c2.getMetrics().getBaselineMean(), before, 1e-12);
        assertTrue(c2.isBaselineFrozen());
        assertFalse(c2.isReleased());
        AnomalyRule.Outcome c3 = run(state, normal());
        assertTrue(c3.isReleased());
        assertTrue(c3.isBaselineFrozen(), "the third clean window is still measured against the frozen baseline");
        assertFalse(state.isBaselineFrozen());
        AnomalyRule.Outcome after = run(state, normal());
        assertFalse(after.isBaselineFrozen());
        assertFalse(after.isReleased());
        assertEquals(after.getMetrics().getBaselineMean(), before, 1e-12, "no burst window entered the baseline");
    }

    @Test
    public void aConditionWithoutACauseDoesNotFreezeTheBaseline() {
        AnomalyRule.State state = warmed();
        run(state, sensorFault());
        assertFalse(state.isBaselineFrozen());
        run(state, normal());
        run(state, normal());
        assertFalse(run(state, normal()).isReleased());
    }

    @Test
    public void theFirstTwoWindowsAfterSubmissionDoNotCountTheDrop() {
        AnomalyRule.State state = new AnomalyRule.State();
        AnomalyRule.Outcome first = run(state, window(all(0.80), 1.50));
        assertTrue(first.getConditionsMet().isEmpty());
        assertNull(first.getMetrics().getBaselineMean());
        AnomalyRule.Outcome second = run(state, window(all(0.60), 2.00));
        assertNotNull(second.getMetrics().getDropPct());
        assertTrue(second.getMetrics().getDropPct() >= 15);
        assertTrue(second.getConditionsMet().isEmpty(), "warm-up: one window in the baseline");

        AnomalyRule.State fresh = new AnomalyRule.State();
        run(fresh, normal());
        run(fresh, normal());
        assertEquals(run(fresh, burst()).getCauses(), List.of(AnomalyRule.PRESSURE_DROP));
    }

    @Test
    public void theDailyCurveWithoutNoiseMeetsNoCondition() {
        AnomalyRule.State state = new AnomalyRule.State();
        double[] offsets = {0.05, -0.05, 0.03, -0.02, 0.0, 0.04, -0.04};
        // One simulated hour per window, two days from 10:00.
        for (int w = 0; w < 48; w++) {
            double h = 10 + w;
            double s = 0.6 * Math.cos(2 * Math.PI * (h - 7) / 12) - 0.4 * Math.cos(2 * Math.PI * (h - 3) / 24);
            double[] factors = new double[7];
            for (int i = 0; i < 7; i++) {
                factors[i] = (4.0 - 0.25 * s + offsets[i]) / nominal(i);
            }
            AnomalyRule.Outcome out = run(state, window(factors, 1 + 0.12 * s));
            assertTrue(out.getConditionsMet().isEmpty(), "window " + w + ": " + out.getConditionsMet());
        }
    }

    @Test
    public void onlySensorsDroppingIsNotAPressureDrop() {
        AnomalyRule.State state = warmed();
        AnomalyRule.Outcome out = run(state, window(new double[] {0.90, 0.90, 0.90, 1, 1, 1, 1}, 1.0));
        assertEquals(out.getMetrics().sensorsDropped(8).size(), 3);
        assertTrue(out.getMetrics().getDropPct() < 15);
        assertFalse(out.getConditionsMet().contains(AnomalyRule.PRESSURE_DROP));
    }

    @Test
    public void onlyTheZoneDroppingIsNotAPressureDrop() {
        AnomalyRule.State state = warmed();
        AnomalyRule.Outcome out = run(state, window(new double[] {1, 1, 1, 1, 1, 0.46, 0.46}, 1.0));
        assertTrue(out.getMetrics().getDropPct() >= 15, "zone drop " + out.getMetrics().getDropPct());
        assertEquals(out.getMetrics().sensorsDropped(8).size(), 2);
        assertFalse(out.getConditionsMet().contains(AnomalyRule.PRESSURE_DROP));
    }

    @Test
    public void aFlowRiseAloneIsAPressureDrop() {
        AnomalyRule.State state = warmed();
        AnomalyRule.Outcome out = run(state, window(all(1.0), 1.35));
        assertEquals(out.getCauses(), List.of(AnomalyRule.PRESSURE_DROP));
        assertFalse(out.isPressureBranch());
    }

    @Test
    public void settingsComeFromTheKeysWithTheContractValuesAsDefaults() {
        RuleSettings d = RuleSettings.from(ParameterTool.fromMap(Map.of()));
        assertEquals(d.getDropPct(), 15.0);
        assertEquals(d.getSensorDropPct(), 8.0);
        assertEquals(d.getMinSensorsDropped(), 3);
        assertEquals(d.getFlowRisePct(), 30.0);
        assertEquals(d.getSensorDeviationPct(), 20.0);
        assertEquals(d.getConsecutiveWindows(), 2);
        assertEquals(d.getCleanWindows(), 3);
        assertEquals(d.getBaselineWindows(), 5);
        assertEquals(d.getBaselineMinWindows(), 2);
        assertEquals(d.getVersion(), 1);
        RuleSettings s = RuleSettings.from(ParameterTool.fromMap(Map.of("water.rule.dropPct", "12",
                "water.rule.consecutiveWindows", "3")));
        assertEquals(s.getDropPct(), 12.0);
        assertEquals(s.getConsecutiveWindows(), 3);
    }

    @Test
    public void theBaselineKeepsAtMostBaselineWindows() {
        AnomalyRule.State state = warmed();
        for (int i = 0; i < 4; i++) {
            run(state, normal());
        }
        assertEquals(state.getBaseline().size(), 5);
        assertEquals(run(state, normal()).getMetrics().getBaselineWindows(), 5);
    }
}
