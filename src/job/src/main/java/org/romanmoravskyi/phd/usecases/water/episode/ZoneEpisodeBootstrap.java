package org.romanmoravskyi.phd.usecases.water.episode;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.java.utils.ParameterTool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Start of a new submission without restored state (the demo cancels without a savepoint). Derived from
 * {@code EpisodeSealer.startWithoutRestoredState} of the episode-seal job. The job calls
 * {@link #startFresh} before the graph is built, so before this submission writes anything:
 *
 * <ul>
 *   <li>every detailed zone episode index without the write block gets {@code _meta} (contract 6.3) with
 *       {@code closedBy} = {@code RESTART} (an existing {@code closedBy} stays), the write block, the merge to one
 *       segment, {@code _meta} with {@code sealedAt} and a {@code restart-seal} record;</li>
 *   <li>an index with the write block and without {@code _meta.sealedAt} (a failure between the block and
 *       {@code sealedAt}) gets the merge and {@code sealedAt}; its {@code _meta.closedBy} stays;</li>
 *   <li>every open incident becomes {@code CLOSED} with {@code closedBy} = {@code RESTART}; its open episode gets
 *       {@code endedAt};</li>
 *   <li>it returns the last episode and incident numbers per zone for {@code ZoneLevelGraph.attach}.</li>
 * </ul>
 *
 * <p>The {@code RESTART} record says nothing about completeness: the documents of the earlier submission in
 * flight at its cancel may be missing.
 */
public final class ZoneEpisodeBootstrap {

    private static final Logger LOG = LoggerFactory.getLogger(ZoneEpisodeBootstrap.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** {@code closedBy} of an index or incident closed because a new submission started (contract 5.3). */
    public static final String CLOSED_BY_RESTART = "RESTART";
    static final String LOG_RESTART_SEAL = "restart-seal";
    static final String LOG_INCIDENT_WRITE = "incident-write";

    private ZoneEpisodeBootstrap() {
    }

    /** The last numbers per zone found in the store. */
    public static final class LastNumbers implements Serializable {

        private static final long serialVersionUID = 1L;

        private final Map<String, Integer> episodeSeqByZone;
        private final Map<String, Integer> incidentSeqByZone;

        LastNumbers(Map<String, Integer> episodeSeqByZone, Map<String, Integer> incidentSeqByZone) {
            this.episodeSeqByZone = Collections.unmodifiableMap(new TreeMap<>(episodeSeqByZone));
            this.incidentSeqByZone = Collections.unmodifiableMap(new TreeMap<>(incidentSeqByZone));
        }

        /** {@code lastEpisodeSeqByZone} of {@code ZoneLevelGraph.attach}. */
        public Map<String, Integer> getEpisodeSeqByZone() {
            return episodeSeqByZone;
        }

        /** {@code lastIncidentSeqByZone} of {@code ZoneLevelGraph.attach}. */
        public Map<String, Integer> getIncidentSeqByZone() {
            return incidentSeqByZone;
        }
    }

    public static LastNumbers startFresh(ZoneEpisodeStore store, ParameterTool params) throws Exception {
        String runId = params.get("run.id");
        String prefix = params.get("episode.seal.index.prefix", EpisodeKeys.DETAILED_PREFIX);
        store.open();
        store.refresh();
        long now = System.currentTimeMillis();

        List<IncidentRecord> open = store.openIncidents();
        List<String> unblocked = store.unblockedEpisodeIndices();
        List<String> blockedUnsealed = store.blockedUnsealedEpisodeIndices();

        for (String index : unblocked) {
            EpisodeKeys.Parsed p = EpisodeKeys.parseKey(index.substring(prefix.length()));
            Map<String, Object> existing = store.meta(index);
            String closedBy = existingOr(existing, "closedBy", CLOSED_BY_RESTART);
            IncidentRecord incident = incidentOf(open, p.getEpisodeKey());
            IncidentRecord.Episode episode = incident == null ? null : incident.episode(p.getEpisodeKey());
            String incidentId = incident != null ? incident.getIncidentId() : existingOr(existing, "incidentId", null);
            Long startedAt = episode != null ? episode.getStartedAt() : longOf(existing, "startedAt");
            Long endedAt = episode != null && episode.getEndedAt() != null ? episode.getEndedAt() : Long.valueOf(now);
            long storeCount = store.countIndex(index);
            Map<String, Object> meta = indexMeta(p.getZoneId(), p.getEpisodeSeq(), p.getEpisodeKey(), incidentId,
                    startedAt, endedAt, store.windowBounds(index), closedBy,
                    existingOr(existing, "closedByLevel", null), existingOr(existing, "closeReason", null),
                    null, storeCount);
            store.putMeta(index, meta);
            store.blockWrites(index);
            store.forceMerge(index);
            store.putMeta(index, withSealedAt(meta, System.currentTimeMillis()));
            log(store, runId, LOG_RESTART_SEAL, p, incidentId, closedBy, null, storeCount, index);
        }

        for (String index : blockedUnsealed) {
            EpisodeKeys.Parsed p = EpisodeKeys.parseKey(index.substring(prefix.length()));
            Map<String, Object> existing = store.meta(index);
            Map<String, Object> meta = existing == null ? new LinkedHashMap<>() : new LinkedHashMap<>(existing);
            store.forceMerge(index);
            store.putMeta(index, withSealedAt(meta, System.currentTimeMillis()));
            log(store, runId, LOG_RESTART_SEAL, p, (String) meta.get("incidentId"), (String) meta.get("closedBy"),
                    null, null, index);
        }

        for (IncidentRecord incident : open) {
            incident.setStatus(IncidentRecord.STATUS_CLOSED);
            incident.setClosedBy(CLOSED_BY_RESTART);
            incident.setClosedAt(now);
            incident.setUpdatedAt(now);
            for (IncidentRecord.Episode e : incident.getEpisodes()) {
                if (e.getEndedAt() == null) {
                    e.setEndedAt(now);
                    e.setClosedBy(CLOSED_BY_RESTART);
                }
            }
            store.putIncident(incident);
            Map<String, Object> doc = record(runId, LOG_INCIDENT_WRITE, null, incident.getZoneId(),
                    incident.getIncidentId(), CLOSED_BY_RESTART, null, null);
            doc.put("status", incident.getStatus());
            emit(store, runId + "-" + LOG_INCIDENT_WRITE + "-" + incident.getIncidentId() + "-restart", doc);
        }

        LastNumbers last = new LastNumbers(store.maxEpisodeSeqByZone(), store.maxIncidentSeqByZone());
        LOG.info("ZoneEpisodeBootstrap: closed {} open and {} blocked unsealed indices, {} incidents; last episodes {},"
                        + " last incidents {}", unblocked.size(), blockedUnsealed.size(), open.size(),
                last.getEpisodeSeqByZone(), last.getIncidentSeqByZone());
        return last;
    }

    /** The {@code _meta} of contract 6.3 without {@code sealedAt}, in the contract order. */
    static Map<String, Object> indexMeta(String zoneId, int episodeSeq, String episodeKey, String incidentId,
                                         Long startedAt, Long endedAt, long[] bounds, String closedBy,
                                         String closedByLevel, String closeReason, Long jobCount, Long storeCount) {
        Map<String, Object> meta = new LinkedHashMap<>();
        meta.put("zoneId", zoneId);
        meta.put("episodeSeq", episodeSeq);
        meta.put("episodeKey", episodeKey);
        meta.put("incidentId", incidentId);
        meta.put("startedAt", startedAt);
        meta.put("endedAt", endedAt);
        meta.put("firstWindowStart", bounds == null ? null : bounds[0]);
        meta.put("lastWindowEnd", bounds == null ? null : bounds[1]);
        meta.put("closedBy", closedBy);
        meta.put("closedByLevel", closedByLevel);
        meta.put("closeReason", closeReason);
        meta.put("jobCount", jobCount);
        meta.put("storeCount", storeCount);
        return meta;
    }

    /** A copy of the {@code _meta} with {@code sealedAt}, written after the merge returned. */
    static Map<String, Object> withSealedAt(Map<String, Object> meta, long sealedAt) {
        Map<String, Object> out = new LinkedHashMap<>(meta);
        out.put("sealedAt", sealedAt);
        return out;
    }

    /** A seal log record with the fields of contract 5.7. */
    static Map<String, Object> record(String runId, String type, String episodeKey, String zoneId, String incidentId,
                                      String closedBy, Long jobCount, Long storeCount) {
        Map<String, Object> doc = new LinkedHashMap<>();
        doc.put("type", type);
        doc.put("runId", runId);
        doc.put("episodeKey", episodeKey);
        doc.put("zoneId", zoneId);
        doc.put("incidentId", incidentId);
        doc.put("closedBy", closedBy);
        doc.put("jobCount", jobCount);
        doc.put("storeCount", storeCount);
        doc.put("at", System.currentTimeMillis());
        return doc;
    }

    private static void log(ZoneEpisodeStore store, String runId, String type, EpisodeKeys.Parsed p,
                            String incidentId, String closedBy, Long jobCount, Long storeCount, String index) {
        Map<String, Object> doc = record(runId, type, p.getEpisodeKey(), p.getZoneId(), incidentId, closedBy,
                jobCount, storeCount);
        doc.put("index", index);
        emit(store, runId + "-" + type + "-" + p.getEpisodeKey(), doc);
    }

    static void emit(ZoneEpisodeStore store, String id, Map<String, Object> doc) {
        try {
            LOG.info("EPISODE-SEAL {}", MAPPER.writeValueAsString(doc));
        } catch (Exception e) {
            LOG.info("EPISODE-SEAL {}", doc);
        }
        store.log(id, doc);
    }

    private static IncidentRecord incidentOf(List<IncidentRecord> incidents, String episodeKey) {
        for (IncidentRecord i : incidents) {
            if (i.episode(episodeKey) != null) {
                return i;
            }
        }
        return null;
    }

    private static String existingOr(Map<String, Object> meta, String field, String fallback) {
        Object v = meta == null ? null : meta.get(field);
        return v == null ? fallback : v.toString();
    }

    private static Long longOf(Map<String, Object> meta, String field) {
        Object v = meta == null ? null : meta.get(field);
        return v instanceof Number n ? n.longValue() : null;
    }
}
