package org.romanmoravskyi.phd.usecases.water.episode;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Store in memory for the operator tests. Static maps keyed by an instance id, because the Flink test harness
 * serializes the operator and with it the store.
 */
class InMemoryZoneEpisodeStore implements ZoneEpisodeStore {

    private static final long serialVersionUID = 1L;
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Map<String, Data> ALL = new ConcurrentHashMap<>();

    /** Everything one store holds. */
    static final class Data {
        final Map<String, Long> counts = new TreeMap<>();
        final Map<String, long[]> bounds = new TreeMap<>();
        final Map<String, Map<String, Object>> meta = new TreeMap<>();
        final Set<String> blocked = new HashSet<>();
        final Map<String, String> incidents = new TreeMap<>();
        final Map<String, Integer> tombstoneEpisodes = new TreeMap<>();
        final List<String> calls = new CopyOnWriteArrayList<>();
        final List<Map<String, Object>> log = new CopyOnWriteArrayList<>();
        final List<Map<String, Object>> metaWrites = new CopyOnWriteArrayList<>();
        /** Fail the next call whose name starts with this, once. */
        String failNext;
    }

    private final String id;

    InMemoryZoneEpisodeStore(String id) {
        this.id = id;
        ALL.put(id, new Data());
    }

    Data data() {
        return ALL.get(id);
    }

    void putIndex(String index, long count) {
        data().counts.put(index, count);
        data().bounds.put(index, new long[]{60_000L, 180_000L});
    }

    void putIncidentDoc(IncidentRecord r) throws Exception {
        data().incidents.put(r.getIncidentId(), MAPPER.writeValueAsString(r));
    }

    IncidentRecord incident(String incidentId) throws Exception {
        String json = data().incidents.get(incidentId);
        return json == null ? null : MAPPER.readValue(json, IncidentRecord.class);
    }

    List<String> calls() {
        return data().calls;
    }

    List<Map<String, Object>> log() {
        return data().log;
    }

    List<String> logTypes() {
        List<String> out = new ArrayList<>();
        for (Map<String, Object> d : data().log) {
            out.add((String) d.get("type"));
        }
        return out;
    }

    private void call(String what) throws Exception {
        Data d = data();
        d.calls.add(what);
        if (d.failNext != null && what.startsWith(d.failNext)) {
            d.failNext = null;
            throw new java.io.IOException("injected failure: " + what);
        }
    }

    @Override
    public void refresh() throws Exception {
        call("refresh");
    }

    @Override
    public long countIndex(String index) throws Exception {
        call("count " + index);
        return data().counts.getOrDefault(index, 0L);
    }

    @Override
    public long[] windowBounds(String index) throws Exception {
        call("bounds " + index);
        return data().bounds.get(index);
    }

    @Override
    public Map<String, Object> meta(String index) throws Exception {
        call("meta " + index);
        Map<String, Object> m = data().meta.get(index);
        return m == null ? null : new LinkedHashMap<>(m);
    }

    @Override
    public void putMeta(String index, Map<String, Object> meta) throws Exception {
        call("putMeta " + index + (meta.containsKey("sealedAt") ? " sealedAt" : ""));
        data().meta.put(index, new LinkedHashMap<>(meta));
        data().metaWrites.add(new LinkedHashMap<>(meta));
    }

    @Override
    public void blockWrites(String index) throws Exception {
        call("block " + index);
        data().blocked.add(index);
    }

    @Override
    public void forceMerge(String index) throws Exception {
        call("merge " + index);
    }

    @Override
    public List<String> unblockedEpisodeIndices() throws Exception {
        call("unblocked");
        List<String> out = new ArrayList<>();
        for (String index : data().counts.keySet()) {
            if (index.startsWith(EpisodeKeys.DETAILED_PREFIX) && !data().blocked.contains(index)) {
                out.add(index);
            }
        }
        return out;
    }

    @Override
    public List<String> blockedUnsealedEpisodeIndices() throws Exception {
        call("blockedUnsealed");
        List<String> out = new ArrayList<>();
        for (String index : data().counts.keySet()) {
            Map<String, Object> m = data().meta.get(index);
            if (index.startsWith(EpisodeKeys.DETAILED_PREFIX) && data().blocked.contains(index) && (m == null || m.get("sealedAt") == null)) {
                out.add(index);
            }
        }
        return out;
    }

    @Override
    public Map<String, Integer> maxEpisodeSeqByZone() throws Exception {
        call("maxEpisodeSeqByZone");
        Map<String, Integer> out = new TreeMap<>();
        for (String index : data().counts.keySet()) {
            EpisodeKeys.Parsed p = EpisodeKeys.parseIndex(index);
            if (p != null) {
                out.merge(p.getZoneId(), p.getEpisodeSeq(), Math::max);
            }
        }
        for (Map.Entry<String, Integer> e : data().tombstoneEpisodes.entrySet()) {
            out.merge(e.getKey(), e.getValue(), Math::max);
        }
        for (String id : data().incidents.keySet()) {
            for (IncidentRecord.Episode e : incident(id).getEpisodes()) {
                EpisodeKeys.Parsed p = EpisodeKeys.parseKey(e.getEpisodeKey());
                out.merge(p.getZoneId(), p.getEpisodeSeq(), Math::max);
            }
        }
        return out;
    }

    @Override
    public Map<String, Integer> maxIncidentSeqByZone() throws Exception {
        call("maxIncidentSeqByZone");
        Map<String, Integer> out = new TreeMap<>();
        for (String id : data().incidents.keySet()) {
            IncidentRecord r = incident(id);
            out.merge(r.getZoneId(), r.getIncidentSeq(), Math::max);
        }
        return out;
    }

    @Override
    public void putIncident(IncidentRecord incident) throws Exception {
        call("putIncident " + incident.getIncidentId());
        putIncidentDoc(incident);
    }

    @Override
    public List<IncidentRecord> openIncidents() throws Exception {
        call("openIncidents");
        List<IncidentRecord> out = new ArrayList<>();
        for (String id : data().incidents.keySet()) {
            IncidentRecord r = incident(id);
            if (IncidentRecord.STATUS_OPEN.equals(r.getStatus())) {
                out.add(r);
            }
        }
        return out;
    }

    @Override
    public void log(String logId, Map<String, Object> document) {
        data().log.add(new LinkedHashMap<>(document));
    }
}
