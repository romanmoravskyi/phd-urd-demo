package org.romanmoravskyi.phd.usecases.water.episode;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.StorageDocument;
import org.romanmoravskyi.phd.usecases.water.provenance.ProvenanceDocument;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The zone episode router: target by episode key, counts, one report per release, the drain assertion, restore. */
class ZoneEpisodeRouterTest {

    private static final long MIN = 60_000L;

    static ParameterTool params() {
        return ParameterTool.fromMap(Map.of("processing.windows.size.seconds", "60"));
    }

    private static OneInputStreamOperatorTestHarness<ProvenanceDocument, StorageDocument> harness() throws Exception {
        // subtask 0 of 2
        return new OneInputStreamOperatorTestHarness<>(new ZoneEpisodeRouter(params()), 8, 2, 0);
    }

    static ProvenanceDocument doc(String level, String zoneId, String episodeKey, long changeSeq, long windowEnd,
                                  String deviceId) {
        ProvenanceDocument d = new ProvenanceDocument();
        d.setLevel(level);
        d.setZoneId(zoneId);
        d.setEpisodeKey(episodeKey);
        d.setChangeSeq(changeSeq);
        d.setWindowStart(windowEnd - MIN);
        d.setWindowEnd(windowEnd);
        d.setDeviceId(deviceId);
        d.setDocKind(deviceId == null ? ProvenanceDocument.KIND_ZONE : ProvenanceDocument.KIND_DEVICE);
        d.setDocId("run1-" + (episodeKey == null ? "x-" + zoneId : episodeKey) + "-"
                + (deviceId == null ? "zone" : deviceId) + "-" + windowEnd);
        d.getSource().put("zoneId", zoneId);
        d.getSource().put("level", level);
        return d;
    }

    static ProvenanceDocument detailed(String zoneId, int episodeSeq, long changeSeq, long windowEnd, String device) {
        return doc("DETAILED", zoneId, EpisodeKeys.key(zoneId, episodeSeq), changeSeq, windowEnd, device);
    }

    private static List<ZoneEpisodeReport> reports(OneInputStreamOperatorTestHarness<ProvenanceDocument, StorageDocument> h) {
        var side = h.getSideOutput(ZoneEpisodeRouter.REPORTS);
        return side == null ? List.of() : side.stream().map(StreamRecord::getValue).collect(Collectors.toList());
    }

    @Test
    void detailedGoesToTheEpisodeIndexWithItsDocIdAndCounts() throws Exception {
        var h = harness();
        h.setup();
        h.open();
        h.processElement(new StreamRecord<>(detailed("017", 1, 1, MIN, "P-017-0")));
        h.processElement(new StreamRecord<>(detailed("017", 1, 1, MIN, null)));
        List<StorageDocument> out = h.extractOutputValues();
        assertEquals(2, out.size());
        assertEquals("provenance-detailed-ep-z017-0001", out.get(0).getTargetAlias());
        assertEquals("run1-z017-0001-P-017-0-60000", out.get(0).getDocId());
        assertEquals("017", out.get(0).getSource().get("zoneId"));
        assertEquals(2L, ((ZoneEpisodeRouter) h.getOperator()).state().counts.get("z017-0001"));
        h.close();
    }

    @Test
    void contextAndSummaryGoToTheSummaryAliasAndNoneWritesNothing() throws Exception {
        var h = harness();
        h.setup();
        h.open();
        h.processElement(new StreamRecord<>(doc("CONTEXT", "031", null, 0, MIN, null)));
        h.processElement(new StreamRecord<>(doc("SUMMARY", "044", null, 0, MIN, null)));
        h.processElement(new StreamRecord<>(doc("NONE", "045", null, 0, MIN, null)));
        List<StorageDocument> out = h.extractOutputValues();
        assertEquals(2, out.size());
        assertEquals("provenance-summary-write", out.get(0).getTargetAlias());
        assertEquals("run1-x-031-zone-60000", out.get(0).getDocId());
        assertEquals("provenance-summary-write", out.get(1).getTargetAlias());
        assertTrue(((ZoneEpisodeRouter) h.getOperator()).state().counts.isEmpty());
        h.close();
    }

    @Test
    void signalAndWindowEndGiveOneReportWithEveryKey() throws Exception {
        var h = harness();
        h.setup();
        h.open();
        h.setProcessingTime(10_000L);
        h.processElement(new StreamRecord<>(detailed("017", 1, 1, MIN, "P-017-0")));
        h.processElement(new StreamRecord<>(detailed("031", 1, 2, MIN, "P-031-0")));
        h.processElement(new StreamRecord<>(doc("CONTEXT", "044", null, 2, MIN, null)));
        h.setProcessingTime(30_000L);
        h.processWatermark(new Watermark(3));
        h.setProcessingTime(MIN - 1);
        assertTrue(reports(h).isEmpty(), "no report before the window end");
        // the window open at the signal fires at E - 1, before the release at E
        h.processElement(new StreamRecord<>(detailed("017", 1, 2, MIN, null)));
        h.setProcessingTime(MIN);
        List<ZoneEpisodeReport> r = reports(h);
        assertEquals(1, r.size());
        ZoneEpisodeReport report = r.get(0);
        assertEquals(3L, report.signal);
        assertEquals(MIN, report.windowEnd);
        assertEquals(0, report.subtask);
        assertEquals(2, report.numSubtasks);
        assertEquals(Map.of("z017-0001", 2L, "z031-0001", 1L), report.counts);
        assertFalse(report.counts.containsKey("z044-0001"), "a zone without detailed documents has no key");
        h.close();
    }

    @Test
    void secondSignalInTheSameWindowGivesNoSecondReportUntilItsEnd() throws Exception {
        var h = harness();
        h.setup();
        h.open();
        h.setProcessingTime(10_000L);
        h.processWatermark(new Watermark(1));
        h.setProcessingTime(40_000L);
        h.processWatermark(new Watermark(2));
        h.setProcessingTime(MIN);
        List<ZoneEpisodeReport> r = reports(h);
        assertEquals(1, r.size());
        assertEquals(2L, r.get(0).signal);
        assertTrue(r.get(0).counts.isEmpty());

        h.setProcessingTime(70_000L);
        h.processElement(new StreamRecord<>(detailed("017", 1, 2, 2 * MIN, "P-017-0")));
        h.processWatermark(new Watermark(4));
        h.setProcessingTime(2 * MIN - 1);
        assertEquals(1, reports(h).size());
        h.setProcessingTime(2 * MIN);
        r = reports(h);
        assertEquals(2, r.size());
        assertEquals(4L, r.get(1).signal);
        assertEquals(2 * MIN, r.get(1).windowEnd);
        assertEquals(Map.of("z017-0001", 1L), r.get(1).counts);
        h.close();
    }

    @Test
    void repeatedOrLowerSignalIsIgnored() throws Exception {
        var h = harness();
        h.setup();
        h.open();
        h.setProcessingTime(10_000L);
        h.processWatermark(new Watermark(2));
        h.setProcessingTime(MIN);
        h.setProcessingTime(70_000L);
        h.processWatermark(new Watermark(2));
        h.processWatermark(new Watermark(1));
        h.setProcessingTime(3 * MIN);
        assertEquals(1, reports(h).size());
        h.close();
    }

    @Test
    void documentBelowTheReleasedSignalFailsTheTask() throws Exception {
        var h = harness();
        h.setup();
        h.open();
        h.setProcessingTime(10_000L);
        h.processWatermark(new Watermark(3));
        h.setProcessingTime(MIN);
        // changeSeq 3 is not below the signal: allowed
        h.processElement(new StreamRecord<>(detailed("017", 2, 3, 2 * MIN, "P-017-0")));
        assertThrows(IllegalStateException.class,
                () -> h.processElement(new StreamRecord<>(detailed("017", 1, 2, 2 * MIN, "P-017-1"))));
        assertEquals(1, reports(h).size(), "the router emits no assert-fail record");
    }

    @Test
    void snapshotAndRestoreReArmTheRelease() throws Exception {
        var h = harness();
        h.setup();
        h.open();
        h.setProcessingTime(10_000L);
        h.processElement(new StreamRecord<>(detailed("017", 1, 1, MIN, "P-017-0")));
        h.setProcessingTime(30_000L);
        h.processWatermark(new Watermark(2));
        OperatorSubtaskState snapshot = h.snapshot(1L, 30_000L);
        h.close();

        var r = harness();
        r.setup();
        r.initializeState(snapshot);
        r.setProcessingTime(75_000L);                            // restored after the old window end
        r.open();
        r.setProcessingTime(2 * MIN - 1);
        assertTrue(reports(r).isEmpty());
        // the re-fired window delivers its documents before the re-armed release
        r.processElement(new StreamRecord<>(detailed("017", 1, 1, MIN, "P-017-1")));
        r.setProcessingTime(2 * MIN);
        List<ZoneEpisodeReport> s = reports(r);
        assertEquals(1, s.size());
        assertEquals(2L, s.get(0).signal);
        assertEquals(2 * MIN, s.get(0).windowEnd);
        assertEquals(2L, s.get(0).count("z017-0001"));           // 1 before the checkpoint + 1 after restore
        // the re-sent signal after restore does not give a second report
        r.processWatermark(new Watermark(2));
        r.setProcessingTime(3 * MIN);
        assertEquals(1, reports(r).size());
        r.close();
    }
}
