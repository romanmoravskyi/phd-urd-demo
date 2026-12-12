package org.romanmoravskyi.phd.usecases.water.episode;

import org.apache.flink.api.java.utils.ParameterTool;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Start of a new submission: RESTART closing of indices and incidents, last numbers. */
class ZoneEpisodeBootstrapTest {

    private static final ParameterTool PARAMS = ParameterTool.fromMap(Map.of("run.id", "run2"));
    private static final String IDX1 = "provenance-detailed-ep-z017-0001";

    private static IncidentRecord openIncident(String zoneId, int seq, int episodeSeq) {
        IncidentRecord r = new IncidentRecord();
        r.setIncidentId(String.format("inc-z%s-%04d", zoneId, seq));
        r.setZoneId(zoneId);
        r.setIncidentSeq(seq);
        r.setStatus(IncidentRecord.STATUS_OPEN);
        r.setOpenedAt(1_000L);
        IncidentRecord.Episode e = new IncidentRecord.Episode();
        e.setEpisodeKey(EpisodeKeys.key(zoneId, episodeSeq));
        e.setEpisodeSeq(episodeSeq);
        e.setIndex(EpisodeKeys.detailedIndex(e.getEpisodeKey()));
        e.setStartedAt(2_000L);
        r.getEpisodes().add(e);
        return r;
    }

    @Test
    void unsealedIndexGetsRestartBlockMergeAndSealedAt() throws Exception {
        var store = new InMemoryZoneEpisodeStore("boot-1");
        store.putIndex(IDX1, 9);
        store.putIncidentDoc(openIncident("017", 1, 1));

        ZoneEpisodeBootstrap.startFresh(store, PARAMS);

        List<String> calls = store.calls();
        int meta = calls.indexOf("putMeta " + IDX1);
        int block = calls.indexOf("block " + IDX1);
        int merge = calls.indexOf("merge " + IDX1);
        int sealed = calls.indexOf("putMeta " + IDX1 + " sealedAt");
        assertTrue(meta >= 0 && meta < block && block < merge && merge < sealed, calls.toString());

        Map<String, Object> m = store.data().meta.get(IDX1);
        assertEquals("RESTART", m.get("closedBy"));
        assertEquals("017", m.get("zoneId"));
        assertEquals(1, m.get("episodeSeq"));
        assertEquals("z017-0001", m.get("episodeKey"));
        assertEquals("inc-z017-0001", m.get("incidentId"));
        assertEquals(2_000L, m.get("startedAt"));
        assertNotNull(m.get("endedAt"));
        assertEquals(60_000L, m.get("firstWindowStart"));
        assertEquals(180_000L, m.get("lastWindowEnd"));
        assertEquals(9L, m.get("storeCount"));
        assertNotNull(m.get("sealedAt"));
        assertEquals(List.of("zoneId", "episodeSeq", "episodeKey", "incidentId", "startedAt", "endedAt",
                "firstWindowStart", "lastWindowEnd", "closedBy", "closedByLevel", "closeReason", "jobCount",
                "storeCount", "sealedAt"), List.copyOf(m.keySet()));
        assertTrue(store.logTypes().contains("restart-seal"));
        assertEquals("z017-0001", store.log().get(store.logTypes().indexOf("restart-seal")).get("episodeKey"));
    }

    @Test
    void existingClosedByStays() throws Exception {
        var store = new InMemoryZoneEpisodeStore("boot-2");
        store.putIndex(IDX1, 3);
        store.data().meta.put(IDX1, new java.util.LinkedHashMap<>(Map.of("closedBy", "CEILING", "closedByLevel", "SUMMARY")));

        ZoneEpisodeBootstrap.startFresh(store, PARAMS);

        Map<String, Object> m = store.data().meta.get(IDX1);
        assertEquals("CEILING", m.get("closedBy"));
        assertEquals("SUMMARY", m.get("closedByLevel"));
        assertNotNull(m.get("sealedAt"));
        assertTrue(store.data().blocked.contains(IDX1));
    }

    @Test
    void blockedIndexWithoutSealedAtGetsMergeAndSealedAtOnly() throws Exception {
        var store = new InMemoryZoneEpisodeStore("boot-3");
        store.putIndex(IDX1, 9);
        store.data().blocked.add(IDX1);
        store.data().meta.put(IDX1, new java.util.LinkedHashMap<>(Map.of("closedBy", "MANUAL_CLOSE", "closeReason", "BURST")));

        ZoneEpisodeBootstrap.startFresh(store, PARAMS);

        List<String> calls = store.calls();
        assertTrue(!calls.contains("block " + IDX1), "no second block");
        assertTrue(calls.indexOf("merge " + IDX1) < calls.indexOf("putMeta " + IDX1 + " sealedAt"));
        assertTrue(!calls.contains("putMeta " + IDX1), "no _meta without sealedAt");
        Map<String, Object> m = store.data().meta.get(IDX1);
        assertEquals("MANUAL_CLOSE", m.get("closedBy"));
        assertEquals("BURST", m.get("closeReason"));
        assertNotNull(m.get("sealedAt"));
    }

    @Test
    void sealedIndexIsLeftAlone() throws Exception {
        var store = new InMemoryZoneEpisodeStore("boot-4");
        store.putIndex(IDX1, 9);
        store.data().blocked.add(IDX1);
        store.data().meta.put(IDX1, new java.util.LinkedHashMap<>(Map.of("closedBy", "CLEAN_WINDOWS", "sealedAt", 5L)));

        ZoneEpisodeBootstrap.startFresh(store, PARAMS);

        assertTrue(store.calls().stream().noneMatch(c -> c.endsWith(IDX1) && !c.startsWith("count")), store.calls().toString());
        assertEquals(5L, store.data().meta.get(IDX1).get("sealedAt"));
    }

    @Test
    void openIncidentIsClosedWithRestartAndItsEpisodeEnds() throws Exception {
        var store = new InMemoryZoneEpisodeStore("boot-5");
        store.putIndex(IDX1, 9);
        IncidentRecord r = openIncident("017", 1, 1);
        IncidentRecord.Episode ended = new IncidentRecord.Episode();
        ended.setEpisodeKey("z017-0000");
        ended.setEndedAt(1_500L);
        ended.setClosedBy("CEILING");
        r.getEpisodes().add(0, ended);
        store.putIncidentDoc(r);

        ZoneEpisodeBootstrap.startFresh(store, PARAMS);

        IncidentRecord back = store.incident("inc-z017-0001");
        assertEquals("CLOSED", back.getStatus());
        assertEquals("RESTART", back.getClosedBy());
        assertNotNull(back.getClosedAt());
        assertEquals(1_500L, back.getEpisodes().get(0).getEndedAt());
        assertEquals("CEILING", back.getEpisodes().get(0).getClosedBy());
        assertNotNull(back.getEpisodes().get(1).getEndedAt());
        assertEquals("RESTART", back.getEpisodes().get(1).getClosedBy());
        assertTrue(store.logTypes().contains("incident-write"));
    }

    @Test
    void lastNumbersComeFromNamesDeletionRecordsAndIncidents() throws Exception {
        var store = new InMemoryZoneEpisodeStore("boot-6");
        store.putIndex("provenance-detailed-ep-z017-0002", 1);
        store.putIndex("provenance-aged-summary-ep-z031-0003", 1);
        store.data().blocked.add("provenance-aged-summary-ep-z031-0003");
        store.data().tombstoneEpisodes.put("017", 4);
        store.putIncidentDoc(openIncident("044", 7, 5));

        ZoneEpisodeBootstrap.LastNumbers last = ZoneEpisodeBootstrap.startFresh(store, PARAMS);

        assertEquals(Map.of("017", 4, "031", 3, "044", 5), last.getEpisodeSeqByZone());
        assertEquals(Map.of("044", 7), last.getIncidentSeqByZone());
    }

    @Test
    void emptyStoreGivesEmptyMaps() throws Exception {
        var store = new InMemoryZoneEpisodeStore("boot-7");
        ZoneEpisodeBootstrap.LastNumbers last = ZoneEpisodeBootstrap.startFresh(store, PARAMS);
        assertTrue(last.getEpisodeSeqByZone().isEmpty());
        assertTrue(last.getIncidentSeqByZone().isEmpty());
        assertNull(store.data().failNext);
        assertTrue(store.log().isEmpty());
    }
}
