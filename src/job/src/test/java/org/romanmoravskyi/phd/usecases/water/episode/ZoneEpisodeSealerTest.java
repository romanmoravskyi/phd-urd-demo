package org.romanmoravskyi.phd.usecases.water.episode;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.TwoInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;
import org.romanmoravskyi.phd.usecases.water.level.ZoneBookEvent;
import org.romanmoravskyi.phd.usecases.water.level.ZoneLevelBook;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The zone episode sealer: condition per episode key, _meta, block, merge, sealedAt, incident documents. */
class ZoneEpisodeSealerTest {

    private static final long MIN = 60_000L;
    private static final String K17 = "z017-0001";
    private static final String K31 = "z031-0001";
    private static final String I17 = "provenance-detailed-ep-z017-0001";
    private static final String I31 = "provenance-detailed-ep-z031-0001";

    private static ParameterTool params() {
        return ParameterTool.fromMap(Map.of("run.id", "run1", "processing.windows.size.seconds", "60"));
    }

    private static TwoInputStreamOperatorTestHarness<ZoneEpisodeReport, ZoneBookEvent, Void> harness(
            InMemoryZoneEpisodeStore store) throws Exception {
        var h = new TwoInputStreamOperatorTestHarness<>(new ZoneEpisodeSealer(params(), store));
        h.setup();
        return h;
    }

    private static ZoneEpisodeReport report(int subtask, int n, long signal, long windowEnd, Object... keyCounts) {
        HashMap<String, Long> counts = new HashMap<>();
        for (int i = 0; i < keyCounts.length; i += 2) {
            counts.put((String) keyCounts[i], ((Number) keyCounts[i + 1]).longValue());
        }
        return new ZoneEpisodeReport(subtask, n, signal, windowEnd, windowEnd, counts);
    }

    private static ZoneBookEvent event(String kind, String zoneId, int seq, long changeSeq, long at) {
        ZoneBookEvent e = new ZoneBookEvent();
        e.setKind(kind);
        e.setZoneId(zoneId);
        e.setDistrictId("02");
        e.setIncidentId(ZoneLevelBook.incidentId(zoneId, seq));
        e.setIncidentSeq(seq);
        e.setChangeSeq(changeSeq);
        e.setAt(at);
        if (kind.startsWith("EPISODE")) {
            e.setEpisodeSeq(seq);
            e.setEpisodeKey(EpisodeKeys.key(zoneId, seq));
        }
        return e;
    }

    /** Incident and episode of a zone opened at change 1, the episode ended at {@code endSeq} by clean windows. */
    private static void openAndEnd(TwoInputStreamOperatorTestHarness<ZoneEpisodeReport, ZoneBookEvent, Void> h,
                                   String zoneId, long endSeq) throws Exception {
        ZoneBookEvent opened = event(ZoneLevelBook.EVENT_INCIDENT_OPENED, zoneId, 1, 1, 1_000L);
        opened.setCause("PRESSURE_DROP");
        h.processElement2(new StreamRecord<>(opened));
        h.processElement2(new StreamRecord<>(event(ZoneLevelBook.EVENT_EPISODE_OPENED, zoneId, 1, 1, 1_000L)));
        ZoneBookEvent ended = event(ZoneLevelBook.EVENT_EPISODE_ENDED, zoneId, 1, endSeq, 50_000L);
        ended.setClosedBy("CLEAN_WINDOWS");
        h.processElement2(new StreamRecord<>(ended));
    }

    /** Snapshot at the current time, complete it, and let the seal timer run. */
    private static void checkpoint(TwoInputStreamOperatorTestHarness<ZoneEpisodeReport, ZoneBookEvent, Void> h, long id)
            throws Exception {
        h.snapshot(id, h.getProcessingTime());
        h.notifyOfCompletedCheckpoint(id);
        h.setProcessingTime(h.getProcessingTime() + 1);
    }

    private static List<String> sealCalls(InMemoryZoneEpisodeStore store, String index) {
        return store.calls().stream()
                .filter(c -> c.endsWith(index) || c.endsWith(index + " sealedAt"))
                .filter(c -> !c.startsWith("count") && !c.startsWith("bounds"))
                .collect(Collectors.toList());
    }

    @Test
    void twoKeysEndedByOneChangeSealInOnePassWithMetaThenBlockMergeSealedAt() throws Exception {
        var store = new InMemoryZoneEpisodeStore("seal-1");
        store.putIndex(I17, 9);
        store.putIndex(I31, 18);
        var h = harness(store);
        h.open();
        h.setProcessingTime(10_000L);
        openAndEnd(h, "017", 5);
        openAndEnd(h, "031", 5);
        h.setProcessingTime(MIN);
        h.processElement1(new StreamRecord<>(report(0, 2, 5, MIN, K17, 4, K31, 18)));
        h.processElement1(new StreamRecord<>(report(1, 2, 5, MIN, K17, 5)));
        h.setProcessingTime(MIN + 3_000L);
        checkpoint(h, 1);

        for (String index : List.of(I17, I31)) {
            assertEquals(List.of("putMeta " + index, "block " + index, "merge " + index, "putMeta " + index + " sealedAt"),
                    sealCalls(store, index));
        }
        Map<String, Object> m = store.data().meta.get(I17);
        assertEquals(List.of("zoneId", "episodeSeq", "episodeKey", "incidentId", "startedAt", "endedAt",
                "firstWindowStart", "lastWindowEnd", "closedBy", "closedByLevel", "closeReason", "jobCount",
                "storeCount", "sealedAt"), List.copyOf(m.keySet()));
        assertEquals("017", m.get("zoneId"));
        assertEquals(1, m.get("episodeSeq"));
        assertEquals(K17, m.get("episodeKey"));
        assertEquals("inc-z017-0001", m.get("incidentId"));
        assertEquals(1_000L, m.get("startedAt"));
        assertEquals(50_000L, m.get("endedAt"));
        assertEquals(60_000L, m.get("firstWindowStart"));
        assertEquals(180_000L, m.get("lastWindowEnd"));
        assertEquals("CLEAN_WINDOWS", m.get("closedBy"));
        assertEquals(9L, m.get("jobCount"));
        assertEquals(9L, m.get("storeCount"));
        assertNotNull(m.get("sealedAt"));
        assertFalse(store.data().metaWrites.get(0).containsKey("sealedAt"), "first _meta without sealedAt");
        assertEquals(2, store.logTypes().stream().filter("seal"::equals).count());
        h.close();
    }

    @Test
    void waitsForTheReportOfEverySubtask() throws Exception {
        var store = new InMemoryZoneEpisodeStore("seal-2");
        store.putIndex(I17, 9);
        var h = harness(store);
        h.open();
        openAndEnd(h, "017", 5);
        h.setProcessingTime(MIN);
        h.processElement1(new StreamRecord<>(report(0, 2, 5, MIN, K17, 9)));
        h.setProcessingTime(MIN + 3_000L);
        checkpoint(h, 1);
        assertTrue(sealCalls(store, I17).isEmpty());
        assertEquals(ZoneEpisodeSealer.COLLECTING, sealer(h).state().tracks.get(K17).status);

        h.processElement1(new StreamRecord<>(report(1, 2, 5, MIN, K17, 0)));
        checkpoint(h, 2);
        assertEquals(4, sealCalls(store, I17).size());
        h.close();
    }

    @Test
    void reportBelowTheEndIsNotCounted() throws Exception {
        var store = new InMemoryZoneEpisodeStore("seal-3");
        store.putIndex(I17, 9);
        var h = harness(store);
        h.open();
        openAndEnd(h, "017", 5);
        h.setProcessingTime(MIN);
        h.processElement1(new StreamRecord<>(report(0, 1, 4, MIN, K17, 6)));
        h.setProcessingTime(MIN + 3_000L);
        checkpoint(h, 1);
        assertEquals(ZoneEpisodeSealer.COLLECTING, sealer(h).state().tracks.get(K17).status);

        h.setProcessingTime(2 * MIN);
        h.processElement1(new StreamRecord<>(report(0, 1, 6, 2 * MIN, K17, 9)));
        assertEquals(9L, sealer(h).state().tracks.get(K17).jobCount);
        h.setProcessingTime(2 * MIN + 3_000L);
        checkpoint(h, 2);
        assertEquals(ZoneEpisodeSealer.SEALED, sealer(h).state().tracks.get(K17).status);
        h.close();
    }

    @Test
    void countShortWaitsAndRetriesAfterTheNextCheckpoint() throws Exception {
        var store = new InMemoryZoneEpisodeStore("seal-4");
        store.putIndex(I17, 7);
        var h = harness(store);
        h.open();
        openAndEnd(h, "017", 5);
        h.setProcessingTime(MIN);
        h.processElement1(new StreamRecord<>(report(0, 1, 5, MIN, K17, 9)));
        h.setProcessingTime(MIN + 3_000L);
        checkpoint(h, 1);
        assertEquals(List.of("count-short"), store.logTypes().stream().filter(t -> !t.equals("incident-write")).toList());
        assertEquals(7L, store.log().stream().filter(d -> "count-short".equals(d.get("type"))).findFirst().get().get("storeCount"));
        assertTrue(sealCalls(store, I17).isEmpty());

        store.putIndex(I17, 9);
        h.setProcessingTime(MIN + 10_000L);
        checkpoint(h, 2);
        assertEquals(4, sealCalls(store, I17).size());
        assertTrue(store.logTypes().contains("seal"));
        h.close();
    }

    @Test
    void missingIndexIsCountShortWithoutAnException() throws Exception {
        var store = new InMemoryZoneEpisodeStore("seal-5");
        var h = harness(store);
        h.open();
        openAndEnd(h, "017", 5);
        h.setProcessingTime(MIN);
        h.processElement1(new StreamRecord<>(report(0, 1, 5, MIN, K17, 9)));
        h.setProcessingTime(MIN + 3_000L);
        checkpoint(h, 1);
        assertTrue(store.logTypes().contains("count-short"));
        assertEquals(ZoneEpisodeSealer.WAIT, sealer(h).state().tracks.get(K17).status);
        h.close();
    }

    @Test
    void zeroJobCountIsEmptyAndLeavesTheIncident() throws Exception {
        var store = new InMemoryZoneEpisodeStore("seal-6");
        var h = harness(store);
        h.open();
        openAndEnd(h, "017", 5);
        assertEquals(1, store.incident("inc-z017-0001").getEpisodes().size());
        h.setProcessingTime(MIN);
        h.processElement1(new StreamRecord<>(report(0, 1, 5, MIN)));
        assertTrue(store.logTypes().contains("empty"));
        assertTrue(store.incident("inc-z017-0001").getEpisodes().isEmpty());
        h.setProcessingTime(MIN + 3_000L);
        checkpoint(h, 1);
        assertTrue(store.calls().stream().noneMatch(c -> c.contains(I17)), store.calls().toString());
        h.close();
    }

    @Test
    void differentCountAfterTheEpisodeCompletedFails() throws Exception {
        var store = new InMemoryZoneEpisodeStore("seal-7");
        store.putIndex(I17, 9);
        var h = harness(store);
        h.open();
        openAndEnd(h, "017", 5);
        h.setProcessingTime(MIN);
        h.processElement1(new StreamRecord<>(report(0, 1, 5, MIN, K17, 9)));
        h.setProcessingTime(MIN + 3_000L);
        checkpoint(h, 1);
        // the same final count again is fine
        h.processElement1(new StreamRecord<>(report(0, 1, 7, 2 * MIN, K17, 9)));
        assertThrows(IllegalStateException.class,
                () -> h.processElement1(new StreamRecord<>(report(0, 1, 8, 3 * MIN, K17, 10))));
        assertTrue(store.logTypes().contains("assert-fail"));
    }

    @Test
    void everyBookEventRewritesTheIncidentDocument() throws Exception {
        var store = new InMemoryZoneEpisodeStore("seal-8");
        var h = harness(store);
        h.open();
        ZoneBookEvent opened = event(ZoneLevelBook.EVENT_INCIDENT_OPENED, "031", 2, 1, 1_000L);
        opened.setCause("SENSOR_DEVIATION");
        h.processElement2(new StreamRecord<>(opened));
        IncidentRecord r = store.incident("inc-z031-0002");
        assertEquals("OPEN", r.getStatus());
        assertEquals("02", r.getDistrictId());
        assertEquals("SENSOR_DEVIATION", r.getCause());
        assertEquals(2, r.getIncidentSeq());
        assertEquals(1_000L, r.getOpenedAt());

        ZoneBookEvent deferred = event(ZoneLevelBook.EVENT_INCIDENT_DEFERRED, "031", 2, 2, 2_000L);
        deferred.setDeferred("CEILING");
        h.processElement2(new StreamRecord<>(deferred));
        assertEquals("CEILING", store.incident("inc-z031-0002").getDeferred());

        ZoneBookEvent undeferred = event(ZoneLevelBook.EVENT_INCIDENT_DEFERRED, "031", 2, 3, 3_000L);
        h.processElement2(new StreamRecord<>(undeferred));
        h.processElement2(new StreamRecord<>(event(ZoneLevelBook.EVENT_EPISODE_OPENED, "031", 2, 3, 3_000L)));
        r = store.incident("inc-z031-0002");
        assertNull(r.getDeferred());
        assertEquals("provenance-detailed-ep-z031-0002", r.getEpisodes().get(0).getIndex());
        assertEquals(3_000L, r.getEpisodes().get(0).getStartedAt());
        assertNull(r.getEpisodes().get(0).getEndedAt());

        ZoneBookEvent ended = event(ZoneLevelBook.EVENT_EPISODE_ENDED, "031", 2, 4, 4_000L);
        ended.setClosedBy("CEILING");
        ended.setClosedByLevel("SUMMARY");
        h.processElement2(new StreamRecord<>(ended));
        r = store.incident("inc-z031-0002");
        assertEquals(4_000L, r.getEpisodes().get(0).getEndedAt());
        assertEquals("CEILING", r.getEpisodes().get(0).getClosedBy());
        assertEquals("SUMMARY", r.getEpisodes().get(0).getClosedByLevel());
        assertEquals("OPEN", r.getStatus());
        assertNull(r.getClosedBy());

        ZoneBookEvent closed = event(ZoneLevelBook.EVENT_INCIDENT_CLOSED, "031", 2, 5, 5_000L);
        closed.setClosedBy("MANUAL_CLOSE");
        closed.setCloseReason("SENSOR_FAULT");
        h.processElement2(new StreamRecord<>(closed));
        r = store.incident("inc-z031-0002");
        assertEquals("CLOSED", r.getStatus());
        assertEquals(5_000L, r.getClosedAt());
        assertEquals("MANUAL_CLOSE", r.getClosedBy());
        assertEquals("SENSOR_FAULT", r.getCloseReason());
        assertEquals(5_000L, r.getUpdatedAt());
        assertEquals(5L, r.getChangeSeq());
        assertEquals(6, store.calls().stream().filter(c -> c.startsWith("putIncident")).count());
        assertEquals(6, store.logTypes().stream().filter("incident-write"::equals).count());
        h.close();
    }

    @Test
    void failedIncidentWriteFailsTheTask() throws Exception {
        var store = new InMemoryZoneEpisodeStore("seal-9");
        var h = harness(store);
        h.open();
        store.data().failNext = "putIncident";
        assertThrows(Exception.class, () -> h.processElement2(new StreamRecord<>(
                event(ZoneLevelBook.EVENT_INCIDENT_OPENED, "017", 1, 1, 1_000L))));
    }

    @Test
    void snapshotAndRestoreWhileWaitingGiveTheSameSeal() throws Exception {
        var store = new InMemoryZoneEpisodeStore("seal-10");
        store.putIndex(I17, 9);
        var h = harness(store);
        h.open();
        openAndEnd(h, "017", 5);
        h.setProcessingTime(MIN);
        h.processElement1(new StreamRecord<>(report(0, 2, 5, MIN, K17, 4)));
        OperatorSubtaskState snapshot = h.snapshot(1L, MIN);
        h.close();

        var r = harness(store);
        r.initializeState(snapshot);
        r.setProcessingTime(MIN + 1_000L);
        r.open();
        r.processElement1(new StreamRecord<>(report(1, 2, 5, MIN, K17, 5)));
        r.setProcessingTime(MIN + 3_000L);
        checkpoint(r, 2);
        assertEquals(List.of("putMeta " + I17, "block " + I17, "merge " + I17, "putMeta " + I17 + " sealedAt"),
                sealCalls(store, I17));
        assertEquals(9L, store.data().meta.get(I17).get("jobCount"));
        r.close();
    }

    @Test
    void restoreWithAGatedEpisodeReplaysTheSeal() throws Exception {
        var store = new InMemoryZoneEpisodeStore("seal-11");
        store.putIndex(I17, 9);
        var h = harness(store);
        h.open();
        openAndEnd(h, "017", 5);
        h.setProcessingTime(MIN);
        h.processElement1(new StreamRecord<>(report(0, 1, 5, MIN, K17, 9)));
        h.setProcessingTime(MIN + 3_000L);
        h.snapshot(1L, h.getProcessingTime());
        h.notifyOfCompletedCheckpoint(1L);         // READY, the seal timer not yet run
        OperatorSubtaskState snapshot = h.snapshot(2L, h.getProcessingTime());
        h.close();

        store.data().calls.clear();
        var r = harness(store);
        r.initializeState(snapshot);
        r.setProcessingTime(MIN + 4_000L);
        r.open();
        r.setProcessingTime(MIN + 4_001L);
        assertEquals(4, sealCalls(store, I17).size(), store.calls().toString());
        r.close();
    }

    private static ZoneEpisodeSealer sealer(TwoInputStreamOperatorTestHarness<ZoneEpisodeReport, ZoneBookEvent, Void> h) {
        return (ZoneEpisodeSealer) h.getOperator();
    }
}
