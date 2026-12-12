package org.romanmoravskyi.phd.usecases.water.rule;

import lombok.Getter;
import org.apache.flink.api.java.utils.ParameterTool;

import java.io.Serializable;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The settings of the anomaly rule of a zone, the keys {@code water.rule.*} of contract 9.1. A key that is not
 * given takes the value of the contract.
 */
@Getter
public final class RuleSettings implements Serializable {

    private static final long serialVersionUID = 1L;

    public static final String PREFIX = "water.rule.";

    /** The zone pressure is below its baseline by at least this many percent. */
    private final double dropPct;
    /** A sensor counts as dropped when it is below its own baseline by at least this many percent. */
    private final double sensorDropPct;
    /** So many sensors must have dropped together with the zone. */
    private final int minSensorsDropped;
    /** The inlet flow is above its baseline by at least this many percent. */
    private final double flowRisePct;
    /** A usable pressure sensor is off the median of the zone by at least this many percent. */
    private final double sensorDeviationPct;
    /** Windows in a row that confirm {@code SENSOR_DEVIATION}. */
    private final int consecutiveWindows;
    /** Clean windows in a row that end a cause: the baseline thaws and the zone is released. */
    private final int cleanWindows;
    /** The baseline is the mean of at most so many previous windows. */
    private final int baselineWindows;
    /** The drop condition needs at least so many previous windows in the baseline. */
    private final int baselineMinWindows;
    private final int version;

    public RuleSettings(double dropPct, double sensorDropPct, int minSensorsDropped, double flowRisePct,
                        double sensorDeviationPct, int consecutiveWindows, int cleanWindows, int baselineWindows,
                        int baselineMinWindows, int version) {
        this.dropPct = dropPct;
        this.sensorDropPct = sensorDropPct;
        this.minSensorsDropped = minSensorsDropped;
        this.flowRisePct = flowRisePct;
        this.sensorDeviationPct = sensorDeviationPct;
        this.consecutiveWindows = consecutiveWindows;
        this.cleanWindows = cleanWindows;
        this.baselineWindows = baselineWindows;
        this.baselineMinWindows = baselineMinWindows;
        this.version = version;
    }

    /** The values of contract 9.1. */
    public static RuleSettings defaults() {
        return new RuleSettings(15, 8, 3, 30, 20, 2, 3, 5, 2, 1);
    }

    /** The keys {@code water.rule.*}, each falling back to its contract value. */
    public static RuleSettings from(ParameterTool params) {
        RuleSettings d = defaults();
        return new RuleSettings(
                params.getDouble(PREFIX + "dropPct", d.dropPct),
                params.getDouble(PREFIX + "sensorDropPct", d.sensorDropPct),
                params.getInt(PREFIX + "minSensorsDropped", d.minSensorsDropped),
                params.getDouble(PREFIX + "flowRisePct", d.flowRisePct),
                params.getDouble(PREFIX + "sensorDeviationPct", d.sensorDeviationPct),
                params.getInt(PREFIX + "consecutiveWindows", d.consecutiveWindows),
                params.getInt(PREFIX + "cleanWindows", d.cleanWindows),
                params.getInt(PREFIX + "baselineWindows", d.baselineWindows),
                params.getInt(PREFIX + "baselineMinWindows", d.baselineMinWindows),
                params.getInt(PREFIX + "version", d.version));
    }

    /** The thresholds as the zone document lists them ({@code rule.thresholds}, contract 7.2). */
    public Map<String, Object> thresholds() {
        Map<String, Object> t = new LinkedHashMap<>();
        t.put("dropPct", dropPct);
        t.put("sensorDropPct", sensorDropPct);
        t.put("minSensorsDropped", minSensorsDropped);
        t.put("flowRisePct", flowRisePct);
        t.put("sensorDeviationPct", sensorDeviationPct);
        t.put("consecutiveWindows", consecutiveWindows);
        t.put("cleanWindows", cleanWindows);
        t.put("baselineWindows", baselineWindows);
        t.put("baselineMinWindows", baselineMinWindows);
        return t;
    }
}
