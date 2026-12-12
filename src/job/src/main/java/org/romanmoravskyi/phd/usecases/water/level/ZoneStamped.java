package org.romanmoravskyi.phd.usecases.water.level;

/** A record that the level stamp fills in before it is keyed by zone. */
public interface ZoneStamped {

    String getZoneId();

    void setLevel(WaterLevel level);

    void setEpisodeKey(String episodeKey);

    void setEpisodeSeq(int episodeSeq);

    void setIncidentId(String incidentId);

    void setChangeSeq(long changeSeq);
}
