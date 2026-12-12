package org.romanmoravskyi.phd.usecases.water.level;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;

import java.io.Serializable;
import java.util.LinkedHashMap;
import java.util.Map;

/** Snapshot of the zone levels for the stamp. Levels are level codes, never ordinals. */
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonInclude(JsonInclude.Include.ALWAYS)
public class ZoneLevelPlan implements Serializable {

    private static final long serialVersionUID = 1L;

    private long changeSeq;
    private String ceiling;
    private String defaultLevel;
    private Map<String, ZoneLevel> zones = new LinkedHashMap<>();

    public ZoneLevelPlan() {
    }

    public long getChangeSeq() {
        return changeSeq;
    }

    public void setChangeSeq(long changeSeq) {
        this.changeSeq = changeSeq;
    }

    public String getCeiling() {
        return ceiling;
    }

    public void setCeiling(String ceiling) {
        this.ceiling = ceiling;
    }

    public String getDefaultLevel() {
        return defaultLevel;
    }

    public void setDefaultLevel(String defaultLevel) {
        this.defaultLevel = defaultLevel;
    }

    public Map<String, ZoneLevel> getZones() {
        return zones;
    }

    public void setZones(Map<String, ZoneLevel> zones) {
        this.zones = zones;
    }
}
