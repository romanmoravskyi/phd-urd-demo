package org.romanmoravskyi.phd.usecases.water.level;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Operator state of the zone book. Holds only strings, numbers and a flag; levels are level codes, never
 * ordinals, so a level added to {@link WaterLevel} does not break a restore.
 */
public class ZoneLevelBookState implements Serializable {

    private static final long serialVersionUID = 1L;

    private String ceiling;
    private long changeSeq;
    private boolean started;
    private List<WatchedZone> watched = new ArrayList<>();
    private Map<String, Integer> lastEpisodeSeqByZone = new HashMap<>();
    private Map<String, Integer> lastIncidentSeqByZone = new HashMap<>();

    public ZoneLevelBookState() {
    }

    public String getCeiling() {
        return ceiling;
    }

    public void setCeiling(String ceiling) {
        this.ceiling = ceiling;
    }

    public long getChangeSeq() {
        return changeSeq;
    }

    public void setChangeSeq(long changeSeq) {
        this.changeSeq = changeSeq;
    }

    public boolean isStarted() {
        return started;
    }

    public void setStarted(boolean started) {
        this.started = started;
    }

    /** Zones under watch in the order they were taken; the first maxDetailed of them hold the slots. */
    public List<WatchedZone> getWatched() {
        return watched;
    }

    public void setWatched(List<WatchedZone> watched) {
        this.watched = watched;
    }

    public Map<String, Integer> getLastEpisodeSeqByZone() {
        return lastEpisodeSeqByZone;
    }

    public void setLastEpisodeSeqByZone(Map<String, Integer> lastEpisodeSeqByZone) {
        this.lastEpisodeSeqByZone = lastEpisodeSeqByZone;
    }

    public Map<String, Integer> getLastIncidentSeqByZone() {
        return lastIncidentSeqByZone;
    }

    public void setLastIncidentSeqByZone(Map<String, Integer> lastIncidentSeqByZone) {
        this.lastIncidentSeqByZone = lastIncidentSeqByZone;
    }

    /** One zone under watch with its open incident and, on DETAILED, its open episode. */
    public static class WatchedZone implements Serializable {

        private static final long serialVersionUID = 1L;

        private String zoneId;
        private String districtId;
        private String cause;
        private String incidentId;
        private int incidentSeq;
        private String level;
        private int episodeSeq;
        private String deferred;

        public WatchedZone() {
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

        public String getCause() {
            return cause;
        }

        public void setCause(String cause) {
            this.cause = cause;
        }

        public String getIncidentId() {
            return incidentId;
        }

        public void setIncidentId(String incidentId) {
            this.incidentId = incidentId;
        }

        public int getIncidentSeq() {
            return incidentSeq;
        }

        public void setIncidentSeq(int incidentSeq) {
            this.incidentSeq = incidentSeq;
        }

        public String getLevel() {
            return level;
        }

        public void setLevel(String level) {
            this.level = level;
        }

        /** Number of the open episode, or 0 when the zone has none. */
        public int getEpisodeSeq() {
            return episodeSeq;
        }

        public void setEpisodeSeq(int episodeSeq) {
            this.episodeSeq = episodeSeq;
        }

        /** {@code null}, {@code CEILING} or {@code LIMIT}. */
        public String getDeferred() {
            return deferred;
        }

        public void setDeferred(String deferred) {
            this.deferred = deferred;
        }

        WatchedZone copy() {
            WatchedZone c = new WatchedZone();
            c.zoneId = zoneId;
            c.districtId = districtId;
            c.cause = cause;
            c.incidentId = incidentId;
            c.incidentSeq = incidentSeq;
            c.level = level;
            c.episodeSeq = episodeSeq;
            c.deferred = deferred;
            return c;
        }
    }

    ZoneLevelBookState copy() {
        ZoneLevelBookState c = new ZoneLevelBookState();
        c.ceiling = ceiling;
        c.changeSeq = changeSeq;
        c.started = started;
        c.watched = new ArrayList<>();
        if (watched != null) {
            for (WatchedZone z : watched) {
                c.watched.add(z.copy());
            }
        }
        c.lastEpisodeSeqByZone = lastEpisodeSeqByZone == null ? new HashMap<>() : new HashMap<>(lastEpisodeSeqByZone);
        c.lastIncidentSeqByZone = lastIncidentSeqByZone == null ? new HashMap<>() : new HashMap<>(lastIncidentSeqByZone);
        return c;
    }
}
