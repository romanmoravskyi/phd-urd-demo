package org.romanmoravskyi.phd.usecases.water.rule;

import lombok.Getter;
import lombok.Setter;
import org.romanmoravskyi.phd.usecases.water.window.DeviceWindowStats;
import org.romanmoravskyi.phd.usecases.water.window.ZoneWindowAccumulator;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * The derived values of one zone window (stage 8 of the use case): the baselines over the previous windows, the
 * drop of the zone pressure and of each sensor, the rise of the inlet flow, the median of the usable pressure
 * sensors and the deviation of each from it. Percentages are signed as named: a drop is positive when the value
 * fell, a rise positive when it rose, a deviation negative below the median.
 */
@Getter
public final class ZoneMetrics implements Serializable {

    private static final long serialVersionUID = 1L;

    private Double zoneMean;
    private Double inletFlow;
    private Double baselineMean;
    private Double baselineFlow;
    /** Previous windows behind {@link #baselineMean}. */
    private int baselineWindows;
    private Double dropPct;
    private Double flowRisePct;
    private Double median;
    /** Every usable pressure sensor with a baseline and its drop, by device. */
    private final Map<String, Double> sensorDrops = new TreeMap<>();
    /** Every usable pressure sensor and its deviation from the median, by device. */
    private final Map<String, Double> deviations = new TreeMap<>();

    private ZoneMetrics() {
    }

    /** The values of one window against the baseline windows (oldest first). */
    public static ZoneMetrics compute(ZoneWindowAccumulator window, List<Snapshot> baseline) {
        ZoneMetrics m = new ZoneMetrics();
        Snapshot now = Snapshot.of(window);
        m.zoneMean = now.getZoneMean();
        m.inletFlow = now.getInletFlow();

        double sum = 0;
        int n = 0;
        double flowSum = 0;
        int flowN = 0;
        for (Snapshot s : baseline) {
            if (s.getZoneMean() != null) {
                sum += s.getZoneMean();
                n++;
            }
            if (s.getInletFlow() != null) {
                flowSum += s.getInletFlow();
                flowN++;
            }
        }
        m.baselineWindows = n;
        m.baselineMean = n == 0 ? null : sum / n;
        m.baselineFlow = flowN == 0 ? null : flowSum / flowN;
        m.dropPct = drop(m.zoneMean, m.baselineMean);
        m.flowRisePct = m.inletFlow == null || m.baselineFlow == null || m.baselineFlow == 0
                ? null : (m.inletFlow - m.baselineFlow) / m.baselineFlow * 100;

        for (Map.Entry<String, Double> sensor : now.getSensors().entrySet()) {
            double sSum = 0;
            int sN = 0;
            for (Snapshot s : baseline) {
                Double v = s.getSensors().get(sensor.getKey());
                if (v != null) {
                    sSum += v;
                    sN++;
                }
            }
            if (sN > 0) {
                m.sensorDrops.put(sensor.getKey(), drop(sensor.getValue(), sSum / sN));
            }
        }

        List<Double> values = new ArrayList<>(now.getSensors().values());
        values.sort(Double::compare);
        if (!values.isEmpty()) {
            int mid = values.size() / 2;
            m.median = values.size() % 2 == 1 ? values.get(mid) : (values.get(mid - 1) + values.get(mid)) / 2;
            for (Map.Entry<String, Double> sensor : now.getSensors().entrySet()) {
                m.deviations.put(sensor.getKey(),
                        m.median == 0 ? 0.0 : (sensor.getValue() - m.median) / m.median * 100);
            }
        }
        return m;
    }

    private static Double drop(Double value, Double baseline) {
        return value == null || baseline == null || baseline == 0 ? null : (baseline - value) / baseline * 100;
    }

    /** The sensors that dropped by at least {@code thresholdPct}, as {@code [{deviceId, dropPct}]}. */
    public List<Map<String, Object>> sensorsDropped(double thresholdPct) {
        List<Map<String, Object>> list = new ArrayList<>();
        for (Map.Entry<String, Double> e : sensorDrops.entrySet()) {
            if (e.getValue() >= thresholdPct) {
                Map<String, Object> m = new LinkedHashMap<>();
                m.put("deviceId", e.getKey());
                m.put("dropPct", e.getValue());
                list.add(m);
            }
        }
        return list;
    }

    /** Every deviation, as {@code [{deviceId, pct}]}. */
    public List<Map<String, Object>> deviationList() {
        List<Map<String, Object>> list = new ArrayList<>();
        for (Map.Entry<String, Double> e : deviations.entrySet()) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("deviceId", e.getKey());
            m.put("pct", e.getValue());
            list.add(m);
        }
        return list;
    }

    /** The deviation of the largest size, signed; {@code null} without usable sensors. */
    public Double largestDeviation() {
        Double largest = null;
        for (Double d : deviations.values()) {
            if (largest == null || Math.abs(d) > Math.abs(largest)) {
                largest = d;
            }
        }
        return largest;
    }

    /** What one window leaves in the baseline: the zone mean, the inlet flow and the mean of each usable sensor. */
    @Getter
    @Setter
    public static class Snapshot implements Serializable {

        private static final long serialVersionUID = 1L;

        private Double zoneMean;
        private Double inletFlow;
        private Map<String, Double> sensors = new TreeMap<>();

        public Snapshot() {
        }

        public static Snapshot of(ZoneWindowAccumulator window) {
            Snapshot s = new Snapshot();
            s.zoneMean = window.zoneMean();
            s.inletFlow = window.inletFlow();
            for (DeviceWindowStats d : window.getDevices().values()) {
                if (ZoneWindowAccumulator.KIND_PRESSURE.equals(d.getKind()) && d.getUsedCount() > 0) {
                    s.sensors.put(d.getDeviceId(), d.avg());
                }
            }
            return s;
        }
    }
}
