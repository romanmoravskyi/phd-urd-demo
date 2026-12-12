package org.romanmoravskyi.phd.usecases.water.rule;

import lombok.Getter;
import lombok.Setter;
import org.romanmoravskyi.phd.usecases.water.provenance.ProvenanceDocuments;
import org.romanmoravskyi.phd.usecases.water.window.ZoneWindowAccumulator;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The anomaly rule of a zone, stage 1 causes of contract 5.2, run at the end of every zone window.
 *
 * <ul>
 *   <li>{@code PRESSURE_DROP}: with at least {@code baselineMinWindows} previous windows in the baseline, the zone
 *       pressure is below its baseline by {@code dropPct} <b>and</b> at least {@code minSensorsDropped} sensors
 *       are below their own baselines by {@code sensorDropPct}; or the inlet flow is above its baseline by
 *       {@code flowRisePct}. One window confirms it. The "and" stays: the daily curve alone moves a single sensor
 *       by up to 8 % from its baseline, which is safe only because the zone must drop too.</li>
 *   <li>{@code SENSOR_DEVIATION}: a usable pressure sensor is off the median of the zone by
 *       {@code sensorDeviationPct}, in {@code consecutiveWindows} windows in a row.</li>
 * </ul>
 *
 * <p>A clean window meets no condition. The baseline freezes on a window with a cause and thaws after
 * {@code cleanWindows} clean windows in a row; while frozen, no window enters it. The window that thaws it is
 * the one that releases the zone.
 */
public final class AnomalyRule implements Serializable {

    private static final long serialVersionUID = 1L;

    public static final String PRESSURE_DROP = "PRESSURE_DROP";
    public static final String SENSOR_DEVIATION = "SENSOR_DEVIATION";
    /** The causes of stage 1, in the order of contract 5.2. */
    public static final List<String> CAUSES = List.of(PRESSURE_DROP, SENSOR_DEVIATION);

    private final RuleSettings settings;

    public AnomalyRule(RuleSettings settings) {
        this.settings = settings;
    }

    public RuleSettings settings() {
        return settings;
    }

    /** What the rule keeps for a zone across windows. */
    @Getter
    @Setter
    public static class State implements Serializable {

        private static final long serialVersionUID = 1L;

        /** The previous windows of the baseline, oldest first, at most {@code baselineWindows}. */
        private List<ZoneMetrics.Snapshot> baseline = new ArrayList<>();
        /** Windows in a row that met the condition of each cause. */
        private Map<String, Integer> consecutive = new LinkedHashMap<>();
        /** Windows in a row that met no condition. */
        private int cleanInRow;
        private boolean baselineFrozen;

        public State() {
        }
    }

    /** The decision of the rule on one window. */
    @Getter
    public static final class Outcome implements Serializable {

        private static final long serialVersionUID = 1L;

        private final ZoneMetrics metrics;
        private final List<String> conditionsMet = new ArrayList<>();
        /** Conditions met and confirmed by their number of windows in a row, in the order of {@link #CAUSES}. */
        private final List<String> causes = new ArrayList<>();
        private final Map<String, Integer> consecutive = new LinkedHashMap<>();
        /** The baseline the window was measured against was frozen. */
        private final boolean baselineFrozen;
        /** The pressure branch of {@code PRESSURE_DROP} held (not only the flow branch). */
        private boolean pressureBranch;
        /** This window ended a cause with {@code cleanWindows} clean windows in a row: the zone is released. */
        private boolean released;

        Outcome(ZoneMetrics metrics, boolean baselineFrozen) {
            this.metrics = metrics;
            this.baselineFrozen = baselineFrozen;
        }
    }

    /** Runs the rule on a window and moves the state on. */
    public Outcome evaluate(ZoneWindowAccumulator window, State state) {
        ZoneMetrics m = ZoneMetrics.compute(window, state.getBaseline());
        Outcome out = new Outcome(m, state.isBaselineFrozen());

        boolean warm = state.getBaseline().size() >= settings.getBaselineMinWindows();
        boolean pressure = warm && m.getDropPct() != null && m.getDropPct() >= settings.getDropPct()
                && m.sensorsDropped(settings.getSensorDropPct()).size() >= settings.getMinSensorsDropped();
        boolean flow = warm && m.getFlowRisePct() != null && m.getFlowRisePct() >= settings.getFlowRisePct();
        out.pressureBranch = pressure;
        boolean deviation = false;
        for (double d : m.getDeviations().values()) {
            if (Math.abs(d) >= settings.getSensorDeviationPct()) {
                deviation = true;
                break;
            }
        }

        step(out, state, PRESSURE_DROP, pressure || flow, 1);
        step(out, state, SENSOR_DEVIATION, deviation, settings.getConsecutiveWindows());

        if (out.conditionsMet.isEmpty()) {
            state.setCleanInRow(state.getCleanInRow() + 1);
        } else {
            state.setCleanInRow(0);
        }
        if (!out.causes.isEmpty()) {
            state.setBaselineFrozen(true);
        } else if (state.isBaselineFrozen() && state.getCleanInRow() >= settings.getCleanWindows()) {
            state.setBaselineFrozen(false);
            out.released = true;
        }
        if (!state.isBaselineFrozen()) {
            List<ZoneMetrics.Snapshot> ring = state.getBaseline();
            ring.add(ZoneMetrics.Snapshot.of(window));
            while (ring.size() > settings.getBaselineWindows()) {
                ring.remove(0);
            }
        }
        return out;
    }

    private static void step(Outcome out, State state, String cause, boolean met, int needed) {
        int n = met ? state.getConsecutive().getOrDefault(cause, 0) + 1 : 0;
        state.getConsecutive().put(cause, n);
        out.consecutive.put(cause, n);
        if (met) {
            out.conditionsMet.add(cause);
            if (n >= needed) {
                out.causes.add(cause);
            }
        }
    }

    /** The rule part of the provenance documents (contract 7.2, 7.3). */
    public ProvenanceDocuments.RuleDetail detail(Outcome outcome) {
        ZoneMetrics m = outcome.getMetrics();
        ProvenanceDocuments.RuleDetail d = new ProvenanceDocuments.RuleDetail();
        d.setBaselineFlow(m.getBaselineFlow());
        d.setBaselineWindows(m.getBaselineWindows());
        d.setBaselineFrozen(outcome.isBaselineFrozen());
        d.setMedian(m.getMedian());
        d.setSensorsDropped(m.sensorsDropped(settings.getSensorDropPct()));
        d.setDeviations(m.deviationList());
        d.setRuleVersion(settings.getVersion());
        d.setThresholds(settings.thresholds());
        d.setConsecutive(new LinkedHashMap<>(outcome.getConsecutive()));
        return d;
    }
}
