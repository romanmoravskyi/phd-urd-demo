package org.romanmoravskyi.phd.usecases.water.window;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.romanmoravskyi.phd.usecases.water.level.ZoneWatchEvent;
import org.romanmoravskyi.phd.usecases.water.model.ZoneAlert;
import org.romanmoravskyi.phd.usecases.water.model.ZoneWindowResult;
import org.romanmoravskyi.phd.usecases.water.provenance.ProvenanceDocument;
import org.romanmoravskyi.phd.usecases.water.provenance.ProvenanceDocuments;
import org.romanmoravskyi.phd.usecases.water.rule.AnomalyRule;
import org.romanmoravskyi.phd.usecases.water.rule.RepeatSuppressor;
import org.romanmoravskyi.phd.usecases.water.rule.RuleSettings;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Window function of a zone (keyed by {@code zoneId}). It builds the result of the window from the accumulator
 * and emits in the order of contract 3.4: the WATCH events, the alerts, the result of the window, the
 * provenance documents. The first two are cheap and must not wait behind the documents on a slow sink.
 *
 * <p>The side outputs are {@link #WATCH}, {@link #ALERTS} and {@link #PROVENANCE}; the main output is the
 * {@link ZoneWindowResult}. {@link #evaluate} runs the {@link AnomalyRule} on every window at every level and
 * fills the rule fields of the result; {@link #ruleDetail} gives its values to the documents. The documents come
 * from the strategy the accumulator chose on its first reading.
 *
 * <p>Events (contract 3.2, {@code source} {@code job}, no {@code incidentId}): a WATCH in every window with a
 * confirmed cause, its {@code reason} the first cause, never only because an alert is open; one RELEASE
 * {@code CLEAN_WINDOWS} when {@code cleanWindows} clean windows in a row follow a window with a cause. Alerts:
 * one per zone and cause when the {@link RepeatSuppressor} opens it; repeats are only counted. The {@code at} of
 * an event or alert is the end of its window: the processing-time window fires there.
 */
public class ZoneWindowFunction
        extends ProcessWindowFunction<ZoneWindowAccumulator, ZoneWindowResult, String, TimeWindow> {

    private static final long serialVersionUID = 1L;

    /** {@code ZoneWatchEvent} for {@code control.zone-watch}. */
    public static final OutputTag<ZoneWatchEvent> WATCH = new OutputTag<>("watch") { };
    /** Zone alerts for {@code output.zone-alert}. */
    public static final OutputTag<ZoneAlert> ALERTS = new OutputTag<>("alerts") { };
    /** Provenance documents for the episode router. */
    public static final OutputTag<ProvenanceDocument> PROVENANCE = new OutputTag<>("provenance") { };

    public static final String ACTION_WATCH = "WATCH";
    public static final String ACTION_RELEASE = "RELEASE";
    public static final String REASON_CLEAN_WINDOWS = "CLEAN_WINDOWS";
    public static final String SOURCE_JOB = "job";

    private final String runId;
    private final AnomalyRule rule;
    private final RepeatSuppressor suppressor;
    private transient ValueStateDescriptor<ZoneState> stateDescriptor;
    /** The rule part of the documents of the window being processed; set by {@link #evaluate}. */
    private transient ProvenanceDocuments.RuleDetail detail;

    public ZoneWindowFunction(String runId) {
        this(runId, RuleSettings.defaults());
    }

    public ZoneWindowFunction(String runId, RuleSettings settings) {
        this.runId = runId;
        this.rule = new AnomalyRule(settings);
        this.suppressor = new RepeatSuppressor(settings.getCleanWindows());
    }

    public ZoneWindowFunction(ParameterTool parameters) {
        this(parameters.getRequired("run.id"), RuleSettings.from(parameters));
    }

    /** What the rule decided for one window. */
    public static class Evaluation {
        public final List<ZoneWatchEvent> watch = new ArrayList<>();
        public final List<ZoneAlert> alerts = new ArrayList<>();
    }

    @Override
    public void process(String zoneId, Context context, Iterable<ZoneWindowAccumulator> elements,
                        Collector<ZoneWindowResult> out) throws Exception {
        ZoneWindowAccumulator window = elements.iterator().next();
        ZoneWindowResult result = result(window, context.window());

        ValueState<ZoneState> holder = context.globalState().getState(descriptor());
        ZoneState state = holder.value();
        if (state == null) {
            state = new ZoneState();
        }
        state.setWindowCount(state.getWindowCount() + 1);
        state.setLastWindowEnd(result.getWindowEnd());

        Evaluation evaluation = evaluate(window, result, state);

        for (ZoneWatchEvent event : evaluation.watch) {
            context.output(WATCH, event);
        }
        for (ZoneAlert alert : evaluation.alerts) {
            context.output(ALERTS, alert);
        }
        out.collect(result);
        for (ProvenanceDocument document : documents(window, result, state)) {
            context.output(PROVENANCE, document);
        }

        holder.update(state);
    }

    /** The rule: fills the rule fields of the result and returns the events and alerts. */
    protected Evaluation evaluate(ZoneWindowAccumulator window, ZoneWindowResult result, ZoneState state) {
        AnomalyRule.Outcome outcome = rule.evaluate(window, state.getRule());
        result.setBaselineMean(outcome.getMetrics().getBaselineMean());
        result.setDropPct(outcome.getMetrics().getDropPct());
        result.setFlowRisePct(outcome.getMetrics().getFlowRisePct());
        result.getConditionsMet().addAll(outcome.getConditionsMet());
        result.getCauses().addAll(outcome.getCauses());
        detail = rule.detail(outcome);

        Evaluation evaluation = new Evaluation();
        if (!outcome.getCauses().isEmpty()) {
            evaluation.watch.add(watchEvent(result, ACTION_WATCH, outcome.getCauses().get(0), result.getDistrictId()));
        } else if (outcome.isReleased()) {
            evaluation.watch.add(watchEvent(result, ACTION_RELEASE, REASON_CLEAN_WINDOWS, null));
        }
        List<RepeatSuppressor.Decision> decisions = suppressor.apply(state.getAlerts(), outcome.getCauses(),
                outcome.getConditionsMet(), result.getWindowEnd());
        for (RepeatSuppressor.Decision decision : decisions) {
            detail.getSuppression().add(decision.toMap());
            if (RepeatSuppressor.OPENED.equals(decision.getDecision())) {
                evaluation.alerts.add(alert(result, outcome, decision.getCause()));
            } else if (RepeatSuppressor.REPEAT.equals(decision.getDecision())) {
                detail.setSuppressed(true);
            }
        }
        return evaluation;
    }

    private static ZoneWatchEvent watchEvent(ZoneWindowResult result, String action, String reason,
                                             String districtId) {
        ZoneWatchEvent event = new ZoneWatchEvent();
        event.setZoneId(result.getZoneId());
        event.setDistrictId(districtId);
        event.setAction(action);
        event.setReason(reason);
        event.setCloseReason(null);
        event.setIncidentId(null);
        event.setAt(result.getWindowEnd());
        event.setSource(SOURCE_JOB);
        return event;
    }

    private ZoneAlert alert(ZoneWindowResult result, AnomalyRule.Outcome outcome, String cause) {
        RuleSettings settings = rule.settings();
        ZoneAlert alert = new ZoneAlert();
        alert.setAlertId(ZoneAlert.alertId(result.getZoneId(), result.getWindowEnd(), cause));
        alert.setZoneId(result.getZoneId());
        alert.setDistrictId(result.getDistrictId());
        alert.setCause(cause);
        alert.setWindowStart(result.getWindowStart());
        alert.setWindowEnd(result.getWindowEnd());
        alert.setZoneMean(result.getZoneMean());
        alert.setBaselineMean(result.getBaselineMean());
        alert.setDropPct(result.getDropPct());
        alert.setFlowRisePct(result.getFlowRisePct());
        alert.setDeviationPct(outcome.getMetrics().largestDeviation());
        if (AnomalyRule.SENSOR_DEVIATION.equals(cause)) {
            alert.setThreshold(settings.getSensorDeviationPct());
        } else {
            alert.setThreshold(outcome.isPressureBranch() ? settings.getDropPct() : settings.getFlowRisePct());
        }
        alert.setSensorsUsable(result.getSensorsUsable());
        alert.setSensorsTotal(result.getSensorsTotal());
        alert.setSensorsDropped(outcome.getMetrics().sensorsDropped(settings.getSensorDropPct()));
        alert.setRuleVersion(settings.getVersion());
        alert.setLevel(result.getLevel());
        alert.setAt(result.getWindowEnd());
        return alert;
    }

    /** The provenance documents of the window, by its level (none at NONE). */
    protected List<ProvenanceDocument> documents(ZoneWindowAccumulator window, ZoneWindowResult result,
                                                 ZoneState state) {
        return window.getStrategy().documents(window, result, ruleDetail(window, result, state));
    }

    /** What the rule adds to the documents (contract 7.2, 7.3); empty when {@link #evaluate} did not run the rule. */
    protected ProvenanceDocuments.RuleDetail ruleDetail(ZoneWindowAccumulator window, ZoneWindowResult result,
                                                        ZoneState state) {
        ProvenanceDocuments.RuleDetail d = detail == null ? new ProvenanceDocuments.RuleDetail() : detail;
        detail = null;
        return d;
    }

    private ValueStateDescriptor<ZoneState> descriptor() {
        if (stateDescriptor == null) {
            stateDescriptor = new ValueStateDescriptor<>("zone-state", ZoneState.class);
        }
        return stateDescriptor;
    }

    private ZoneWindowResult result(ZoneWindowAccumulator window, TimeWindow timeWindow) {
        ZoneWindowResult result = new ZoneWindowResult();
        result.setZoneId(window.getZoneId());
        result.setDistrictId(window.getDistrictId());
        result.setRunId(runId);
        result.setLevel(window.getLevel().name());
        result.setWindowStart(timeWindow.getStart());
        result.setWindowEnd(timeWindow.getEnd());
        result.setZoneMean(window.zoneMean());
        result.setInletFlow(window.inletFlow());
        result.setSensorsUsable(window.sensorsUsable());
        result.setSensorsTotal(window.sensorsTotal());
        for (DeviceWindowStats stats : window.getDevices().values()) {
            ZoneWindowResult.Device device = new ZoneWindowResult.Device();
            device.setDeviceId(stats.getDeviceId());
            device.setKind(stats.getKind());
            device.setAvg(stats.avg());
            device.setMin(stats.minOrNull());
            device.setMax(stats.maxOrNull());
            device.setCount(stats.getReadingCount());
            Map<String, Integer> flags = device.getFlags();
            flags.put("range", stats.getRangeCount());
            result.getDevices().add(device);
        }
        return result;
    }
}
