package org.romanmoravskyi.phd.usecases.water.window;

import lombok.Getter;
import lombok.Setter;
import org.romanmoravskyi.phd.usecases.water.model.WaterReading;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * What one device contributed to one zone window: the count of its readings, the average, minimum and maximum
 * over the usable ones, the count of readings flagged out of range, the registry versions that stood behind the
 * readings and, when the window is kept at the detailed level, the readings themselves. The accumulator that
 * owns it decides whether the readings are kept.
 */
@Getter
@Setter
public class DeviceWindowStats implements Serializable {

    private static final long serialVersionUID = 1L;

    private String deviceId;
    private String typeId;
    private String kind;
    private String unit;
    /** All readings of the device in the window, usable or not. */
    private int readingCount;
    /** Readings that count towards the average, minimum and maximum. */
    private int usedCount;
    /** Readings flagged {@code UNUSABLE} for the reason {@code RANGE}. */
    private int rangeCount;
    private double sum;
    private double min = Double.POSITIVE_INFINITY;
    private double max = Double.NEGATIVE_INFINITY;
    /** Reason of the last reading left out of the average. */
    private String excludedReason;
    /** Registry versions seen in the window, by version number. */
    private Map<Integer, RegistryStamp> registryVersions = new TreeMap<>();
    /** The readings in arrival order; empty unless the window keeps them. */
    private List<WaterReading> readings = new ArrayList<>();

    public DeviceWindowStats() {
    }

    void add(WaterReading reading, boolean keepReading) {
        if (deviceId == null) {
            deviceId = reading.getDeviceId();
            typeId = reading.getTypeId();
            kind = reading.getKind();
            unit = reading.getUnit();
        }
        readingCount++;
        if (WaterReading.FLAG_OK.equals(reading.getFlag())) {
            usedCount++;
            double v = reading.getValue();
            sum += v;
            min = Math.min(min, v);
            max = Math.max(max, v);
        } else {
            excludedReason = reading.getExcludedReason();
            if (WaterReading.EXCLUDED_RANGE.equals(reading.getExcludedReason())) {
                rangeCount++;
            }
        }
        registryVersions.putIfAbsent(reading.getRegistryVersion(), new RegistryStamp(reading));
        if (keepReading) {
            readings.add(reading);
        }
    }

    /** Average of the usable readings; {@code null} when there are none. */
    public Double avg() {
        return usedCount == 0 ? null : sum / usedCount;
    }

    /** Minimum of the usable readings; {@code null} when there are none. */
    public Double minOrNull() {
        return usedCount == 0 ? null : min;
    }

    /** Maximum of the usable readings; {@code null} when there are none. */
    public Double maxOrNull() {
        return usedCount == 0 ? null : max;
    }

    /** The registry row behind a reading: the fields the document of a device lists per version. */
    @Getter
    @Setter
    public static class RegistryStamp implements Serializable {

        private static final long serialVersionUID = 1L;

        private int version;
        private long validFrom;
        private String sectionId;
        private String serialNumber;
        private double calibrationOffset;

        public RegistryStamp() {
        }

        RegistryStamp(WaterReading reading) {
            this.version = reading.getRegistryVersion();
            this.validFrom = reading.getRegistryValidFrom();
            this.sectionId = reading.getSectionId();
            this.serialNumber = reading.getSerialNumber();
            this.calibrationOffset = reading.getCalibrationOffset();
        }
    }
}
