package org.romanmoravskyi.phd.usecases.water.level;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import java.io.Serializable;

/** Record of the topic output.zone-level. */
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonInclude(JsonInclude.Include.ALWAYS)
public class ZoneLevelChange implements Serializable {

    private static final long serialVersionUID = 1L;

    private String runId;
    private long changeSeq;
    private long at;
    private String kind;
    private String zoneId;
    private String from;
    private String to;
    private String reason;
    private String ceiling;
    private Integer episodeSeq;
    private String episodeKey;
    private String incidentId;
    private String closeReason;

    public ZoneLevelChange() {
    }

    public String getRunId() {
        return runId;
    }

    public void setRunId(String runId) {
        this.runId = runId;
    }

    public long getChangeSeq() {
        return changeSeq;
    }

    public void setChangeSeq(long changeSeq) {
        this.changeSeq = changeSeq;
    }

    public long getAt() {
        return at;
    }

    public void setAt(long at) {
        this.at = at;
    }

    public String getKind() {
        return kind;
    }

    public void setKind(String kind) {
        this.kind = kind;
    }

    public String getZoneId() {
        return zoneId;
    }

    public void setZoneId(String zoneId) {
        this.zoneId = zoneId;
    }

    public String getFrom() {
        return from;
    }

    public void setFrom(String from) {
        this.from = from;
    }

    public String getTo() {
        return to;
    }

    public void setTo(String to) {
        this.to = to;
    }

    public String getReason() {
        return reason;
    }

    public void setReason(String reason) {
        this.reason = reason;
    }

    public String getCeiling() {
        return ceiling;
    }

    public void setCeiling(String ceiling) {
        this.ceiling = ceiling;
    }

    public Integer getEpisodeSeq() {
        return episodeSeq;
    }

    public void setEpisodeSeq(Integer episodeSeq) {
        this.episodeSeq = episodeSeq;
    }

    public String getEpisodeKey() {
        return episodeKey;
    }

    public void setEpisodeKey(String episodeKey) {
        this.episodeKey = episodeKey;
    }

    public String getIncidentId() {
        return incidentId;
    }

    public void setIncidentId(String incidentId) {
        this.incidentId = incidentId;
    }

    public String getCloseReason() {
        return closeReason;
    }

    public void setCloseReason(String closeReason) {
        this.closeReason = closeReason;
    }
}
