package org.romanmoravskyi.phd.usecases.water.level;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import java.io.Serializable;

/** Level of one zone under watch inside a plan. Level is a level code, never an ordinal. */
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonInclude(JsonInclude.Include.ALWAYS)
public class ZoneLevel implements Serializable {

    private static final long serialVersionUID = 1L;

    private String level;
    private int episodeSeq;
    private String episodeKey;
    private String incidentId;

    public ZoneLevel() {
    }

    public String getLevel() {
        return level;
    }

    public void setLevel(String level) {
        this.level = level;
    }

    public int getEpisodeSeq() {
        return episodeSeq;
    }

    public void setEpisodeSeq(int episodeSeq) {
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
}
