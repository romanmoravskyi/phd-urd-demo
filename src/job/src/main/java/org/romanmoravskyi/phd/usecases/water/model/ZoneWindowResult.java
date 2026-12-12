package org.romanmoravskyi.phd.usecases.water.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Result of one zone window at any level: the document of the index {@code zone-windows.aggregated} (contract
 * 7.5). The fields are exactly those of the contract. The rule fields ({@code baselineMean}, {@code dropPct},
 * {@code flowRisePct}, {@code causes}, {@code conditionsMet}) stay empty until the rule fills them.
 */
@Getter
@Setter
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonInclude(JsonInclude.Include.ALWAYS)
public class ZoneWindowResult implements Serializable {

    private static final long serialVersionUID = 1L;

    private String zoneId;
    private String districtId;
    private String runId;
    private String level;
    private long windowStart;
    private long windowEnd;
    private Double zoneMean;
    private Double inletFlow;
    private int sensorsUsable;
    private int sensorsTotal;
    private Double baselineMean;
    private Double dropPct;
    private Double flowRisePct;
    private List<String> causes = new ArrayList<>();
    private List<String> conditionsMet = new ArrayList<>();
    private List<Device> devices = new ArrayList<>();

    public ZoneWindowResult() {
    }

    /** The {@code _id} of the document: {@code {runId}-{zoneId}-{windowEnd}}. */
    public String id() {
        return runId + "-" + zoneId + "-" + windowEnd;
    }

    /** One device in the window. {@code count} is all readings; {@code avg}, {@code min}, {@code max} are over the usable ones. */
    @Getter
    @Setter
    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.ALWAYS)
    public static class Device implements Serializable {

        private static final long serialVersionUID = 1L;

        private String deviceId;
        private String kind;
        private Double avg;
        private Double min;
        private Double max;
        private int count;
        private Map<String, Integer> flags = new LinkedHashMap<>();

        public Device() {
        }
    }
}
