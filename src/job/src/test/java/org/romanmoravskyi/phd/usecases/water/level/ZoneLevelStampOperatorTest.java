package org.romanmoravskyi.phd.usecases.water.level;

import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.streaming.util.TwoInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The zone level stamp: levels by zone, the change number as the drain signal. */
class ZoneLevelStampOperatorTest {

    /** A test record that the stamp fills in. */
    static final class Reading implements ZoneStamped, Serializable {
        private static final long serialVersionUID = 1L;
        final String zoneId;
        WaterLevel level;
        String episodeKey;
        int episodeSeq = -1;
        String incidentId;
        long changeSeq = -1;

        Reading(String zoneId) {
            this.zoneId = zoneId;
        }

        @Override
        public String getZoneId() {
            return zoneId;
        }

        @Override
        public void setLevel(WaterLevel level) {
            this.level = level;
        }

        @Override
        public void setEpisodeKey(String episodeKey) {
            this.episodeKey = episodeKey;
        }

        @Override
        public void setEpisodeSeq(int episodeSeq) {
            this.episodeSeq = episodeSeq;
        }

        @Override
        public void setIncidentId(String incidentId) {
            this.incidentId = incidentId;
        }

        @Override
        public void setChangeSeq(long changeSeq) {
            this.changeSeq = changeSeq;
        }
    }

    private static TwoInputStreamOperatorTestHarness<Reading, ZoneLevelPlan, Reading> harness() throws Exception {
        return new TwoInputStreamOperatorTestHarness<>(new ZoneLevelStampOperator<>(), 8, 2, 0);
    }

    private static ZoneLevelPlan plan(long changeSeq, WaterLevel ceiling, String... detailedZones) {
        ZoneLevelPlan plan = new ZoneLevelPlan();
        plan.setChangeSeq(changeSeq);
        plan.setCeiling(ceiling.name());
        plan.setDefaultLevel(WaterLevels.SET.lower(ceiling, WaterLevel.CONTEXT).name());
        for (String zoneId : detailedZones) {
            ZoneLevel zone = new ZoneLevel();
            zone.setLevel(ceiling.name());
            if (ceiling == WaterLevel.DETAILED) {
                zone.setEpisodeSeq(1);
                zone.setEpisodeKey(ZoneLevelBook.episodeKey(zoneId, 1));
            }
            zone.setIncidentId(ZoneLevelBook.incidentId(zoneId, 1));
            plan.getZones().put(zoneId, zone);
        }
        return plan;
    }

    @Test
    void beforeTheFirstPlanEveryZoneIsContextWithChangeZero() throws Exception {
        var h = harness();
        h.setup();
        h.open();
        h.processElement1(new StreamRecord<>(new Reading("017")));
        Reading r = value(h.getOutput().poll());
        assertEquals(WaterLevel.CONTEXT, r.level);
        assertNull(r.episodeKey);
        assertEquals(0, r.episodeSeq);
        assertNull(r.incidentId);
        assertEquals(0L, r.changeSeq);
        h.close();
    }

    @Test
    void zoneUnderWatchIsDetailedOthersContext() throws Exception {
        var h = harness();
        h.setup();
        h.open();
        h.processElement2(new StreamRecord<>(plan(1, WaterLevel.DETAILED, "017")));
        h.processElement1(new StreamRecord<>(new Reading("017")));
        h.processElement1(new StreamRecord<>(new Reading("031")));

        List<Object> out = new ArrayList<>(h.getOutput());
        assertEquals(3, out.size());
        assertEquals(new Watermark(1), out.get(0));
        Reading detailed = value(out.get(1));
        assertEquals(WaterLevel.DETAILED, detailed.level);
        assertEquals("z017-0001", detailed.episodeKey);
        assertEquals(1, detailed.episodeSeq);
        assertEquals("inc-z017-0001", detailed.incidentId);
        assertEquals(1L, detailed.changeSeq);
        Reading other = value(out.get(2));
        assertEquals(WaterLevel.CONTEXT, other.level);
        assertNull(other.episodeKey);
        assertEquals(0, other.episodeSeq);
        assertNull(other.incidentId);
        assertEquals(1L, other.changeSeq);
        h.close();
    }

    @Test
    void ceilingSummaryMakesEveryReadingSummary() throws Exception {
        var h = harness();
        h.setup();
        h.open();
        h.processElement2(new StreamRecord<>(plan(1, WaterLevel.DETAILED, "017")));
        h.processElement2(new StreamRecord<>(plan(2, WaterLevel.SUMMARY, "017")));
        h.processElement1(new StreamRecord<>(new Reading("017")));
        h.processElement1(new StreamRecord<>(new Reading("031")));

        List<Object> out = new ArrayList<>(h.getOutput());
        assertEquals(List.of(new Watermark(1), new Watermark(2)), out.subList(0, 2));
        Reading watched = value(out.get(2));
        Reading other = value(out.get(3));
        assertEquals(WaterLevel.SUMMARY, watched.level);
        assertNull(watched.episodeKey);
        assertEquals(0, watched.episodeSeq);
        assertEquals("inc-z017-0001", watched.incidentId);
        assertEquals(WaterLevel.SUMMARY, other.level);
        assertEquals(2L, other.changeSeq);
        h.close();
    }

    @Test
    void everyPlanSignalsAndHeartbeatResends() throws Exception {
        var h = harness();
        h.setup();
        h.open();
        // No readings on this subtask: the broadcast plans alone produce the drain signals.
        h.processElement2(new StreamRecord<>(plan(0, WaterLevel.DETAILED)));
        h.processElement2(new StreamRecord<>(plan(1, WaterLevel.DETAILED, "017")));
        h.processElement2(new StreamRecord<>(plan(1, WaterLevel.DETAILED, "017")));
        List<Object> out = new ArrayList<>(h.getOutput());
        assertEquals(List.of(new Watermark(0), new Watermark(1), new Watermark(1)), out);
        h.close();
    }

    @Test
    void upstreamWatermarksAndIdleStatusAreSwallowed() throws Exception {
        var h = harness();
        h.setup();
        h.open();
        h.processWatermark1(new Watermark(1000));
        h.processWatermark2(new Watermark(1000));
        h.processWatermarkStatus1(WatermarkStatus.IDLE);
        h.processWatermarkStatus2(WatermarkStatus.IDLE);
        assertTrue(h.getOutput().isEmpty(), "nothing but the operator's own signal may leave it: " + h.getOutput());
        h.close();
    }

    @Test
    void restoreFromBroadcastStateGivesTheSameStamp() throws Exception {
        var h = harness();
        h.setup();
        h.open();
        h.processElement2(new StreamRecord<>(plan(3, WaterLevel.DETAILED, "017")));
        OperatorSubtaskState snapshot = h.snapshot(1L, 1L);
        h.close();

        var r = harness();
        r.setup();
        r.initializeState(snapshot);
        r.open();
        r.processElement1(new StreamRecord<>(new Reading("017")));
        r.processElement2(new StreamRecord<>(plan(3, WaterLevel.DETAILED, "017")));   // heartbeat after restore
        List<Object> out = new ArrayList<>(r.getOutput());
        Reading v = value(out.get(0));
        assertEquals(WaterLevel.DETAILED, v.level);
        assertEquals("z017-0001", v.episodeKey);
        assertEquals(3L, v.changeSeq);
        assertEquals(new Watermark(3), out.get(1));
        r.close();
    }

    @SuppressWarnings("unchecked")
    private static Reading value(Object o) {
        assertInstanceOf(StreamRecord.class, o);
        return ((StreamRecord<Reading>) o).getValue();
    }
}
