package org.romanmoravskyi.phd.usecases.water.episode;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

/**
 * Document of the {@code water-incidents} index (contract 7.7), {@code _id} = {@code incidentId}. The sealing
 * step rewrites it on every zone book event. An episode with no documents is not listed in {@link #episodes}.
 */
@Getter
@Setter
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonInclude(JsonInclude.Include.ALWAYS)
@JsonPropertyOrder({"incidentId", "zoneId", "districtId", "incidentSeq", "status", "cause", "openedAt", "closedAt",
        "closedBy", "closeReason", "deferred", "episodes", "updatedAt", "changeSeq"})
public class IncidentRecord implements Serializable {

    private static final long serialVersionUID = 1L;

    public static final String STATUS_OPEN = "OPEN";
    public static final String STATUS_CLOSED = "CLOSED";

    private String incidentId;
    private String zoneId;
    private String districtId;
    private int incidentSeq;
    private String status;
    private String cause;
    private Long openedAt;
    private Long closedAt;
    /** {@code CLEAN_WINDOWS}, {@code MANUAL_CLOSE} or {@code RESTART}; never {@code CEILING}. */
    private String closedBy;
    private String closeReason;
    /** {@code null}, {@code CEILING} or {@code LIMIT}. */
    private String deferred;
    private List<Episode> episodes = new ArrayList<>();
    private long updatedAt;
    private long changeSeq;

    public IncidentRecord() {
    }

    /** The listed episode with this key, or {@code null}. */
    public Episode episode(String episodeKey) {
        for (Episode e : episodes) {
            if (e.getEpisodeKey() != null && e.getEpisodeKey().equals(episodeKey)) {
                return e;
            }
        }
        return null;
    }

    /** One episode of the incident. */
    @Getter
    @Setter
    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.ALWAYS)
    @JsonPropertyOrder({"episodeKey", "episodeSeq", "index", "startedAt", "endedAt", "closedBy", "closedByLevel"})
    public static class Episode implements Serializable {

        private static final long serialVersionUID = 1L;

        private String episodeKey;
        private int episodeSeq;
        private String index;
        private Long startedAt;
        private Long endedAt;
        private String closedBy;
        private String closedByLevel;

        public Episode() {
        }
    }
}
