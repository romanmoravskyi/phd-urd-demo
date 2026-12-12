package org.romanmoravskyi.phd.usecases.water.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * The alert of a zone, the message of the topic {@code output.zone-alert} (contract 3.4). One alert per zone and
 * cause while the cause stays open; it carries no incident, which only the zone book knows.
 */
@Getter
@Setter
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonInclude(JsonInclude.Include.ALWAYS)
public class ZoneAlert implements Serializable {

    private static final long serialVersionUID = 1L;

    /** {@code al-z017-<windowEnd>-<cause>}. */
    private String alertId;
    private String zoneId;
    private String districtId;
    private String cause;
    private long windowStart;
    private long windowEnd;
    private Double zoneMean;
    private Double baselineMean;
    private Double dropPct;
    private Double flowRisePct;
    /** The deviation of the largest size from the median of the zone, signed. */
    private Double deviationPct;
    /** The threshold of the condition that raised the cause, in percent. */
    private Double threshold;
    private int sensorsUsable;
    private int sensorsTotal;
    /** {@code [{deviceId, dropPct}]}, as in the zone document of contract 7.2. */
    private List<Map<String, Object>> sensorsDropped = new ArrayList<>();
    private int ruleVersion;
    private String level;
    private long at;

    public ZoneAlert() {
    }

    public static String alertId(String zoneId, long windowEnd, String cause) {
        return "al-z" + zoneId + "-" + windowEnd + "-" + cause;
    }
}
