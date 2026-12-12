package org.romanmoravskyi.phd.usecases.water.level;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import java.io.Serializable;

/** Side output of the zone book for the episode sealer. */
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonInclude(JsonInclude.Include.ALWAYS)
public class ZoneBookEvent implements Serializable {

    private static final long serialVersionUID = 1L;

    private String kind;
    private String zoneId;
    private String districtId;
    private String episodeKey;
    private Integer episodeSeq;
    private String incidentId;
    private Integer incidentSeq;
    private String cause;
    private String closedBy;
    private String closedByLevel;
    private String closeReason;
    private String deferred;
    private long changeSeq;
    private long at;

    public ZoneBookEvent() {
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

    public String getDistrictId() {
        return districtId;
    }

    public void setDistrictId(String districtId) {
        this.districtId = districtId;
    }

    public String getEpisodeKey() {
        return episodeKey;
    }

    public void setEpisodeKey(String episodeKey) {
        this.episodeKey = episodeKey;
    }

    public Integer getEpisodeSeq() {
        return episodeSeq;
    }

    public void setEpisodeSeq(Integer episodeSeq) {
        this.episodeSeq = episodeSeq;
    }

    public String getIncidentId() {
        return incidentId;
    }

    public void setIncidentId(String incidentId) {
        this.incidentId = incidentId;
    }

    public Integer getIncidentSeq() {
        return incidentSeq;
    }

    public void setIncidentSeq(Integer incidentSeq) {
        this.incidentSeq = incidentSeq;
    }

    public String getCause() {
        return cause;
    }

    public void setCause(String cause) {
        this.cause = cause;
    }

    public String getClosedBy() {
        return closedBy;
    }

    public void setClosedBy(String closedBy) {
        this.closedBy = closedBy;
    }

    public String getClosedByLevel() {
        return closedByLevel;
    }

    public void setClosedByLevel(String closedByLevel) {
        this.closedByLevel = closedByLevel;
    }

    public String getCloseReason() {
        return closeReason;
    }

    public void setCloseReason(String closeReason) {
        this.closeReason = closeReason;
    }

    public String getDeferred() {
        return deferred;
    }

    public void setDeferred(String deferred) {
        this.deferred = deferred;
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
}
