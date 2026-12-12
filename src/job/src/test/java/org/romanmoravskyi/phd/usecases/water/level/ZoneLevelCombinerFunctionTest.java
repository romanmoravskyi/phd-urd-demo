package org.romanmoravskyi.phd.usecases.water.level;

import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.operators.co.CoProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.TwoInputStreamOperatorTestHarness;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.ProvenanceControlMessage;
import org.testng.annotations.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

public class ZoneLevelCombinerFunctionTest {

    private static final String RUN = "run-1";

    private static ZoneLevelCombinerFunction function(Map<String, Integer> episodes, Map<String, Integer> incidents) {
        return new ZoneLevelCombinerFunction(
                new ZoneLevelSettings(5, "control.zone-watch", "output.zone-level"), RUN, episodes, incidents);
    }

    private static TwoInputStreamOperatorTestHarness<ProvenanceControlMessage, ZoneWatchEvent, ZoneLevelPlan> harness(
            Map<String, Integer> episodes, Map<String, Integer> incidents) throws Exception {
        return new TwoInputStreamOperatorTestHarness<>(new CoProcessOperator<>(function(episodes, incidents)), 1, 1, 0);
    }

    private static TwoInputStreamOperatorTestHarness<ProvenanceControlMessage, ZoneWatchEvent, ZoneLevelPlan> open()
            throws Exception {
        var h = harness(Map.of(), Map.of());
        h.setup();
        h.open();
        return h;
    }

    private static StreamRecord<ProvenanceControlMessage> ceiling(ProvenanceLevel level) {
        return new StreamRecord<>(new ProvenanceControlMessage(level));
    }

    private static ZoneWatchEvent watchEvent(String zone) {
        ZoneWatchEvent e = new ZoneWatchEvent();
        e.setZoneId(zone);
        e.setDistrictId("02");
        e.setAction("WATCH");
        e.setReason("PRESSURE_DROP");
        e.setAt(100L);
        e.setSource("job");
        return e;
    }

    private static ZoneWatchEvent release(String zone, String action, String reason) {
        ZoneWatchEvent e = new ZoneWatchEvent();
        e.setZoneId(zone);
        e.setAction(action);
        e.setReason(reason);
        e.setAt(200L);
        e.setSource("job");
        return e;
    }

    private static List<ZoneLevelPlan> plans(
            TwoInputStreamOperatorTestHarness<ProvenanceControlMessage, ZoneWatchEvent, ZoneLevelPlan> h) {
        List<ZoneLevelPlan> out = new ArrayList<>();
        for (Object o : h.getOutput()) {
            if (o instanceof StreamRecord) {
                @SuppressWarnings("unchecked")
                StreamRecord<ZoneLevelPlan> r = (StreamRecord<ZoneLevelPlan>) o;
                out.add(r.getValue());
            }
        }
        return out;
    }

    private static List<ZoneLevelChange> journal(
            TwoInputStreamOperatorTestHarness<ProvenanceControlMessage, ZoneWatchEvent, ZoneLevelPlan> h) {
        var queue = h.getSideOutput(ZoneLevelCombinerFunction.JOURNAL);
        return queue == null ? List.of()
                : queue.stream().map(StreamRecord::getValue).collect(Collectors.toList());
    }

    private static List<ZoneBookEvent> events(
            TwoInputStreamOperatorTestHarness<ProvenanceControlMessage, ZoneWatchEvent, ZoneLevelPlan> h) {
        var queue = h.getSideOutput(ZoneLevelCombinerFunction.BOOK_EVENTS);
        return queue == null ? List.of()
                : queue.stream().map(StreamRecord::getValue).collect(Collectors.toList());
    }

    @Test
    public void everyInputGivesAPlanAndHeartbeatKeepsChangeSeq() throws Exception {
        var h = open();
        h.processElement1(ceiling(ProvenanceLevel.DETAILED));
        h.processElement2(new StreamRecord<>(watchEvent("017")));
        h.processElement1(ceiling(ProvenanceLevel.DETAILED));
        h.processElement1(ceiling(ProvenanceLevel.DETAILED));

        List<ZoneLevelPlan> p = plans(h);
        assertEquals(p.size(), 4);
        assertEquals(p.get(0).getChangeSeq(), 0L);
        assertEquals(p.get(1).getChangeSeq(), 1L);
        assertEquals(p.get(1).getZones().get("017").getLevel(), "DETAILED");
        assertEquals(p.get(1).getZones().get("017").getEpisodeKey(), "z017-0001");
        assertEquals(p.get(2).getChangeSeq(), 1L);
        assertEquals(p.get(3).getChangeSeq(), 1L);
        h.close();
    }

    @Test
    public void sideOutputsFollowTheOrderOfTheBook() throws Exception {
        var h = open();
        h.processElement2(new StreamRecord<>(watchEvent("017")));
        h.processElement1(ceiling(ProvenanceLevel.SUMMARY));

        // first input: START, then the zone goes up; second: ceiling change, the zone comes down, the request is deferred
        List<String> kinds = journal(h).stream().map(ZoneLevelChange::getKind).collect(Collectors.toList());
        assertEquals(kinds, List.of("START", "ZONE", "CEILING", "ZONE", "ZONE"));
        List<String> reasons = journal(h).stream().map(ZoneLevelChange::getReason).collect(Collectors.toList());
        assertEquals(reasons, List.of("START", "ANOMALY", "CEILING_DOWN", "CEILING_DOWN", "DEFERRED_CEILING"));
        assertEquals(journal(h).get(0).getRunId(), RUN);

        List<String> bookKinds = events(h).stream().map(ZoneBookEvent::getKind).collect(Collectors.toList());
        assertEquals(bookKinds, List.of("INCIDENT_OPENED", "EPISODE_OPENED", "EPISODE_ENDED", "INCIDENT_DEFERRED"));
        long newSeq = plans(h).get(1).getChangeSeq();
        assertEquals(events(h).get(2).getChangeSeq(), newSeq);
        h.close();
    }

    @Test
    public void snapshotAndRestoreGiveTheSameNextPlan() throws Exception {
        var h = open();
        h.processElement2(new StreamRecord<>(watchEvent("017")));
        h.processElement2(new StreamRecord<>(watchEvent("031")));
        h.processElement1(ceiling(ProvenanceLevel.SUMMARY));
        OperatorSubtaskState snapshot = h.snapshot(1L, 1L);

        var restored = harness(Map.of(), Map.of());
        restored.setup();
        restored.initializeState(snapshot);
        restored.open();

        ZoneWatchEvent clean = release("017", "RELEASE", "CLEAN_WINDOWS");
        h.processElement2(new StreamRecord<>(clean));
        restored.processElement2(new StreamRecord<>(clean));
        h.processElement1(ceiling(ProvenanceLevel.DETAILED));
        restored.processElement1(ceiling(ProvenanceLevel.DETAILED));

        List<ZoneLevelPlan> original = plans(h);
        List<ZoneLevelPlan> after = plans(restored);
        assertEquals(after.size(), 2);
        for (int i = 0; i < 2; i++) {
            ZoneLevelPlan a = original.get(original.size() - 2 + i);
            ZoneLevelPlan b = after.get(i);
            assertEquals(b.getChangeSeq(), a.getChangeSeq());
            assertEquals(b.getCeiling(), a.getCeiling());
            assertEquals(b.getDefaultLevel(), a.getDefaultLevel());
            assertEquals(b.getZones().keySet(), a.getZones().keySet());
            for (String zone : a.getZones().keySet()) {
                assertEquals(b.getZones().get(zone).getLevel(), a.getZones().get(zone).getLevel());
                assertEquals(b.getZones().get(zone).getEpisodeKey(), a.getZones().get(zone).getEpisodeKey());
                assertEquals(b.getZones().get(zone).getIncidentId(), a.getZones().get(zone).getIncidentId());
            }
        }
        assertTrue(journal(restored).stream().noneMatch(c -> "START".equals(c.getKind())),
                "restored started book writes no second START");
        assertEquals(journal(restored).stream().map(ZoneLevelChange::getReason).collect(Collectors.toList()),
                journal(h).stream().skip(journal(h).size() - journal(restored).size())
                        .map(ZoneLevelChange::getReason).collect(Collectors.toList()));
        h.close();
        restored.close();
    }

    @Test
    public void unknownActionIsSkippedWithoutException() throws Exception {
        var h = open();
        h.processElement1(ceiling(ProvenanceLevel.DETAILED));
        h.processElement2(new StreamRecord<>(release("017", "PAUSE", "X")));
        h.processElement2(new StreamRecord<>(release("", "WATCH", "PRESSURE_DROP")));
        h.processElement2(new StreamRecord<>(release("017", "WATCH", null)));

        List<ZoneLevelPlan> p = plans(h);
        assertEquals(p.size(), 4);
        for (ZoneLevelPlan plan : p) {
            assertEquals(plan.getChangeSeq(), 0L);
            assertTrue(plan.getZones().isEmpty());
        }
        assertEquals(events(h).size(), 0);
        h.close();
    }

    @Test
    public void seededMapsContinueTheNumbers() throws Exception {
        var h = harness(Map.of("017", 3), Map.of("017", 2));
        h.setup();
        h.open();
        h.processElement2(new StreamRecord<>(watchEvent("017")));
        ZoneLevelPlan plan = plans(h).get(0);
        assertNotNull(plan.getZones().get("017"));
        assertEquals(plan.getZones().get("017").getEpisodeKey(), "z017-0004");
        assertEquals(plan.getZones().get("017").getIncidentId(), "inc-z017-0003");
        h.close();
    }
}
