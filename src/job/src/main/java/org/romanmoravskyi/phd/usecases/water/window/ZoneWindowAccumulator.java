package org.romanmoravskyi.phd.usecases.water.window;

import lombok.Getter;
import org.romanmoravskyi.phd.usecases.water.level.WaterLevel;
import org.romanmoravskyi.phd.usecases.water.model.WaterReading;
import org.romanmoravskyi.phd.usecases.water.provenance.WaterProvenanceStrategy;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * State of one zone window. The level, the episode key and number, the incident and the change number are those
 * of the first reading of the window; later readings, even with other stamps, change none of them. The strategy
 * of the level is chosen on that first reading and never again.
 *
 * <p>The mean of the zone is the mean of the averages of its pressure sensors; a sensor with no usable reading
 * in the window stays out of it and is listed as excluded.
 */
@Getter
public class ZoneWindowAccumulator implements Serializable {

    private static final long serialVersionUID = 1L;

    public static final String KIND_PRESSURE = "pressure";
    public static final String KIND_FLOW = "flow";

    private WaterLevel level;
    private String zoneId;
    private String districtId;
    private String episodeKey;
    private int episodeSeq;
    private String incidentId;
    private long changeSeq;
    /** Chosen by the factory on the first reading; {@code null} before it. */
    private WaterProvenanceStrategy strategy;
    /** All readings of the zone in the window. */
    private int tupleCount;
    private Map<String, DeviceWindowStats> devices = new TreeMap<>();

    public ZoneWindowAccumulator() {
    }

    void add(WaterReading reading, ZoneWindowAggregate.StrategyFactory factory) {
        if (tupleCount == 0) {
            if (reading.getLevel() == null) {
                throw new IllegalStateException("Reading " + reading.getUid() + " reached the window without a level");
            }
            level = reading.getLevel();
            zoneId = reading.getZoneId();
            districtId = reading.getDistrictId();
            episodeKey = reading.getEpisodeKey();
            episodeSeq = reading.getEpisodeSeq();
            incidentId = reading.getIncidentId();
            changeSeq = reading.getChangeSeq();
            strategy = factory.forLevel(level);
        }
        tupleCount++;
        devices.computeIfAbsent(reading.getDeviceId(), id -> new DeviceWindowStats())
                .add(reading, level == WaterLevel.DETAILED);
    }

    private List<DeviceWindowStats> pressureSensors() {
        List<DeviceWindowStats> list = new ArrayList<>();
        for (DeviceWindowStats d : devices.values()) {
            if (KIND_PRESSURE.equals(d.getKind())) {
                list.add(d);
            }
        }
        return list;
    }

    /** Pressure sensors seen in the window. */
    public int sensorsTotal() {
        return pressureSensors().size();
    }

    /** Pressure sensors with at least one usable reading. */
    public int sensorsUsable() {
        return included().size();
    }

    /** Device ids of the sensors that are in the zone mean. */
    public List<String> included() {
        List<String> ids = new ArrayList<>();
        for (DeviceWindowStats d : pressureSensors()) {
            if (d.getUsedCount() > 0) {
                ids.add(d.getDeviceId());
            }
        }
        return ids;
    }

    /** Pressure sensors that are out of the zone mean, with the reason. */
    public Map<String, String> excluded() {
        Map<String, String> out = new TreeMap<>();
        for (DeviceWindowStats d : pressureSensors()) {
            if (d.getUsedCount() == 0) {
                out.put(d.getDeviceId(), d.getExcludedReason() == null ? WaterReading.EXCLUDED_RANGE : d.getExcludedReason());
            }
        }
        return out;
    }

    /** Mean pressure of the zone over its usable sensors; {@code null} when none is usable. */
    public Double zoneMean() {
        double sum = 0;
        int n = 0;
        for (DeviceWindowStats d : pressureSensors()) {
            if (d.getUsedCount() > 0) {
                sum += d.avg();
                n++;
            }
        }
        return n == 0 ? null : sum / n;
    }

    /** Flow at the inlet: the sum of the averages of the usable flow devices; {@code null} when none is usable. */
    public Double inletFlow() {
        double sum = 0;
        boolean any = false;
        for (DeviceWindowStats d : devices.values()) {
            if (KIND_FLOW.equals(d.getKind()) && d.getUsedCount() > 0) {
                sum += d.avg();
                any = true;
            }
        }
        return any ? sum : null;
    }
}
