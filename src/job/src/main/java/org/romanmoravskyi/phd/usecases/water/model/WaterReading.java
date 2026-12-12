package org.romanmoravskyi.phd.usecases.water.model;

import lombok.Getter;
import lombok.Setter;
import org.romanmoravskyi.phd.usecases.water.level.WaterLevel;
import org.romanmoravskyi.phd.usecases.water.level.ZoneStamped;

import java.io.Serializable;

/**
 * One reading of a device through the water pipeline. It implements {@link ZoneStamped} so the level stamp can
 * fill in the level and the episode, and it does not implement {@code UrdTuple}: the water strategies work on
 * this class directly. The fields fill in along the stages: the decoder sets the first group, the registry join
 * the second, the preparation the third, the level stamp the last.
 */
@Getter
@Setter
public class WaterReading implements ZoneStamped, Serializable {

    private static final long serialVersionUID = 1L;

    /** Flag codes (contract 5.5, stage 1). */
    public static final String FLAG_OK = "OK";
    public static final String FLAG_UNUSABLE = "UNUSABLE";
    /** Exclusion reason (contract 5.5, stage 1). */
    public static final String EXCLUDED_RANGE = "RANGE";

    // decoder
    private long uid;
    private String deviceId;
    /** {@code deviceId/packTimestamp}. */
    private String packId;
    private int packIndex;
    private long timestamp;
    private long receivedAt;
    private String kind;
    private double rawValue;
    private String rawUnit;

    // registry join
    private String typeId;
    private String districtId;
    private String zoneId;
    private String sectionId;
    private String serialNumber;
    private int registryVersion;
    private long registryValidFrom;
    private double calibrationOffset;
    private String unit;
    private double factor;
    private double min;
    private double max;

    // preparation
    private double convertedValue;
    private double value;
    private String flag;
    private String excludedReason;

    // level stamp
    private WaterLevel level;
    private String episodeKey;
    private int episodeSeq;
    private String incidentId;
    private long changeSeq;

    public WaterReading() {
    }
}
