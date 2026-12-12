package org.romanmoravskyi.phd.usecases.water.provenance;

import lombok.Getter;
import lombok.Setter;
import org.romanmoravskyi.phd.usecases.water.level.WaterLevel;
import org.romanmoravskyi.phd.usecases.water.model.WaterReading;
import org.romanmoravskyi.phd.usecases.water.model.ZoneWindowResult;
import org.romanmoravskyi.phd.usecases.water.window.DeviceWindowStats;
import org.romanmoravskyi.phd.usecases.water.window.ZoneWindowAccumulator;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

/**
 * Builds the documents of contract 7.1 to 7.4 from a window accumulator and the result of the window. The
 * fields of every document are always present, so the field set equals the contract; a value that is not
 * known (the rule detail before the rule exists, no usable reading) is {@code null} or an empty list.
 */
public final class ProvenanceDocuments {

    /** Value of {@code provenance.readings[].checks.range} for a reading inside and outside the range of its kind. */
    public static final String CHECK_PASS = "PASS";
    public static final String CHECK_FAIL = "FAIL";

    private ProvenanceDocuments() {
    }

    /**
     * What the rule knows about the window and the window result does not carry: the rule fields of the zone
     * document of contract 7.2, the rule version and the suppression flag of 7.3. The rule fills it in; empty,
     * it gives the right fields with no values.
     */
    @Getter
    @Setter
    public static class RuleDetail implements Serializable {

        private static final long serialVersionUID = 1L;

        private Double baselineFlow;
        private Integer baselineWindows;
        private Boolean baselineFrozen;
        private Double median;
        /** {@code [{deviceId, dropPct}]}. */
        private List<Map<String, Object>> sensorsDropped = new ArrayList<>();
        /** {@code [{deviceId, pct}]}. */
        private List<Map<String, Object>> deviations = new ArrayList<>();
        private Integer ruleVersion;
        private Map<String, Object> thresholds = new LinkedHashMap<>();
        /** Consecutive windows by cause code. */
        private Map<String, Integer> consecutive = new LinkedHashMap<>();
        /** {@code [{cause, decision: OPENED | REPEAT | CLEARED, openSince, repeatCount}]}. */
        private List<Map<String, Object>> suppression = new ArrayList<>();
        /** The window had a cause and its alert was held back as a repeat (contract 7.3). */
        private boolean suppressed;

        public RuleDetail() {
        }
    }

    // ---- ids (contract 7.1 to 7.4) ----

    public static String deviceDocId(String runId, String episodeKey, String deviceId, long windowEnd) {
        return runId + "-" + episodeKey + "-" + deviceId + "-" + windowEnd;
    }

    public static String zoneDocId(String runId, String episodeKey, long windowEnd) {
        return runId + "-" + episodeKey + "-zone-" + windowEnd;
    }

    public static String contextDocId(String runId, String zoneId, long windowEnd) {
        return runId + "-ctx-" + zoneId + "-" + windowEnd;
    }

    public static String summaryDocId(String runId, String zoneId, long windowEnd) {
        return runId + "-sum-" + zoneId + "-" + windowEnd;
    }

    // ---- DETAILED ----

    /** Device documents in device order, then the zone document (contract 7.1, 7.2). */
    public static List<ProvenanceDocument> detailed(ZoneWindowAccumulator window, ZoneWindowResult result,
                                                    RuleDetail rule) {
        List<ProvenanceDocument> docs = new ArrayList<>();
        List<String> deviceDocIds = new ArrayList<>();
        for (DeviceWindowStats stats : window.getDevices().values()) {
            ProvenanceDocument doc = device(window, result, stats);
            deviceDocIds.add(doc.getDocId());
            docs.add(doc);
        }
        docs.add(zone(window, result, rule, deviceDocIds));
        return docs;
    }

    private static ProvenanceDocument device(ZoneWindowAccumulator window, ZoneWindowResult result,
                                             DeviceWindowStats stats) {
        ProvenanceDocument doc = head(window, result, ProvenanceDocument.KIND_DEVICE, WaterLevel.DETAILED,
                deviceDocId(result.getRunId(), window.getEpisodeKey(), stats.getDeviceId(), result.getWindowEnd()));
        doc.setDeviceId(stats.getDeviceId());
        Map<String, Object> s = doc.getSource();
        s.put("docKind", ProvenanceDocument.KIND_DEVICE);
        s.put("level", WaterLevel.DETAILED.name());
        s.put("runId", result.getRunId());
        s.put("zoneId", window.getZoneId());
        s.put("districtId", window.getDistrictId());
        s.put("episodeKey", window.getEpisodeKey());
        s.put("incidentId", window.getIncidentId());
        s.put("deviceId", stats.getDeviceId());
        s.put("typeId", stats.getTypeId());
        s.put("kind", stats.getKind());
        s.put("unit", stats.getUnit());
        s.put("episodeSeq", window.getEpisodeSeq());
        s.put("readingCount", stats.getReadingCount());
        s.put("usedCount", stats.getUsedCount());
        s.put("changeSeq", window.getChangeSeq());
        s.put("windowStart", result.getWindowStart());
        s.put("windowEnd", result.getWindowEnd());
        s.put("avg", stats.avg());
        s.put("min", stats.minOrNull());
        s.put("max", stats.maxOrNull());
        List<Map<String, Object>> versions = new ArrayList<>();
        for (DeviceWindowStats.RegistryStamp stamp : stats.getRegistryVersions().values()) {
            Map<String, Object> v = new LinkedHashMap<>();
            v.put("version", stamp.getVersion());
            v.put("validFrom", stamp.getValidFrom());
            v.put("sectionId", stamp.getSectionId());
            v.put("serialNumber", stamp.getSerialNumber());
            v.put("calibrationOffset", stamp.getCalibrationOffset());
            versions.add(v);
        }
        s.put("registryVersions", versions);
        List<Map<String, Object>> readings = new ArrayList<>();
        for (WaterReading r : stats.getReadings()) {
            readings.add(reading(r));
        }
        Map<String, Object> provenance = new LinkedHashMap<>();
        provenance.put("readings", readings);
        s.put("provenance", provenance);
        return doc;
    }

    private static Map<String, Object> reading(WaterReading r) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("uid", r.getUid());
        m.put("packId", r.getPackId());
        m.put("packIndex", r.getPackIndex());
        m.put("timestamp", r.getTimestamp());
        m.put("receivedAt", r.getReceivedAt());
        m.put("rawValue", r.getRawValue());
        m.put("rawUnit", r.getRawUnit());
        m.put("factor", r.getFactor());
        m.put("convertedValue", r.getConvertedValue());
        m.put("calibrationOffset", r.getCalibrationOffset());
        m.put("value", r.getValue());
        m.put("registryVersion", r.getRegistryVersion());
        m.put("registryValidFrom", r.getRegistryValidFrom());
        m.put("sectionId", r.getSectionId());
        Map<String, Object> checks = new LinkedHashMap<>();
        checks.put("range", WaterReading.EXCLUDED_RANGE.equals(r.getExcludedReason()) ? CHECK_FAIL : CHECK_PASS);
        m.put("checks", checks);
        m.put("flag", r.getFlag());
        m.put("inZoneMean", ZoneWindowAccumulator.KIND_PRESSURE.equals(r.getKind())
                && WaterReading.FLAG_OK.equals(r.getFlag()));
        m.put("excludedReason", r.getExcludedReason());
        return m;
    }

    private static ProvenanceDocument zone(ZoneWindowAccumulator window, ZoneWindowResult result, RuleDetail rule,
                                           List<String> deviceDocIds) {
        ProvenanceDocument doc = head(window, result, ProvenanceDocument.KIND_ZONE, WaterLevel.DETAILED,
                zoneDocId(result.getRunId(), window.getEpisodeKey(), result.getWindowEnd()));
        Map<String, Object> s = doc.getSource();
        s.put("docKind", ProvenanceDocument.KIND_ZONE);
        s.put("level", WaterLevel.DETAILED.name());
        s.put("runId", result.getRunId());
        s.put("zoneId", window.getZoneId());
        s.put("districtId", window.getDistrictId());
        s.put("episodeKey", window.getEpisodeKey());
        s.put("incidentId", window.getIncidentId());
        s.put("episodeSeq", window.getEpisodeSeq());
        s.put("changeSeq", window.getChangeSeq());
        s.put("windowStart", result.getWindowStart());
        s.put("windowEnd", result.getWindowEnd());
        s.put("deviceDocIds", deviceDocIds);
        s.put("readingCount", window.getTupleCount());
        s.put("registryVersions", registryVersions(window));

        Map<String, Object> w = windowFields(result);
        w.put("included", window.included());
        List<Map<String, Object>> excluded = new ArrayList<>();
        for (Map.Entry<String, String> e : window.excluded().entrySet()) {
            Map<String, Object> x = new LinkedHashMap<>();
            x.put("deviceId", e.getKey());
            x.put("reason", e.getValue());
            excluded.add(x);
        }
        w.put("excluded", excluded);
        s.put("window", w);

        Map<String, Object> metrics = new LinkedHashMap<>();
        metrics.put("baselineMean", result.getBaselineMean());
        metrics.put("baselineFlow", rule.getBaselineFlow());
        metrics.put("baselineWindows", rule.getBaselineWindows());
        metrics.put("baselineFrozen", rule.getBaselineFrozen());
        metrics.put("dropPct", result.getDropPct());
        metrics.put("flowRisePct", result.getFlowRisePct());
        metrics.put("median", rule.getMedian());
        metrics.put("sensorsDropped", rule.getSensorsDropped());
        metrics.put("deviations", rule.getDeviations());
        s.put("metrics", metrics);

        Map<String, Object> r = new LinkedHashMap<>();
        r.put("ruleVersion", rule.getRuleVersion());
        r.put("thresholds", rule.getThresholds());
        r.put("conditionsMet", result.getConditionsMet());
        r.put("consecutive", rule.getConsecutive());
        r.put("causes", result.getCauses());
        s.put("rule", r);
        s.put("suppression", rule.getSuppression());
        return doc;
    }

    // ---- CONTEXT, SUMMARY ----

    /** The document of the zone at the context level (contract 7.3). */
    public static ProvenanceDocument context(ZoneWindowAccumulator window, ZoneWindowResult result, RuleDetail rule) {
        ProvenanceDocument doc = head(window, result, ProvenanceDocument.KIND_ZONE, WaterLevel.CONTEXT,
                contextDocId(result.getRunId(), window.getZoneId(), result.getWindowEnd()));
        Map<String, Object> s = doc.getSource();
        s.put("docKind", ProvenanceDocument.KIND_ZONE);
        s.put("level", WaterLevel.CONTEXT.name());
        s.put("runId", result.getRunId());
        s.put("zoneId", window.getZoneId());
        s.put("districtId", window.getDistrictId());
        s.put("changeSeq", window.getChangeSeq());
        s.put("windowStart", result.getWindowStart());
        s.put("windowEnd", result.getWindowEnd());
        s.put("tupleCount", window.getTupleCount());
        List<Map<String, Object>> devices = new ArrayList<>();
        int range = 0;
        for (DeviceWindowStats d : window.getDevices().values()) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("deviceId", d.getDeviceId());
            m.put("readingCount", d.getReadingCount());
            m.put("avg", d.avg());
            devices.add(m);
            range += d.getRangeCount();
        }
        s.put("devices", devices);
        s.put("registryVersions", registryVersions(window));
        Map<String, Object> flagCounts = new LinkedHashMap<>();
        flagCounts.put("range", range);
        s.put("flagCounts", flagCounts);
        s.put("window", windowFields(result));
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("ruleVersion", rule.getRuleVersion());
        r.put("causes", result.getCauses());
        s.put("rule", r);
        s.put("suppressed", rule.isSuppressed());
        return doc;
    }

    /** The document of the zone at the summary level (contract 7.4). */
    public static ProvenanceDocument summary(ZoneWindowAccumulator window, ZoneWindowResult result) {
        ProvenanceDocument doc = head(window, result, ProvenanceDocument.KIND_ZONE, WaterLevel.SUMMARY,
                summaryDocId(result.getRunId(), window.getZoneId(), result.getWindowEnd()));
        Map<String, Object> s = doc.getSource();
        s.put("docKind", ProvenanceDocument.KIND_ZONE);
        s.put("level", WaterLevel.SUMMARY.name());
        s.put("runId", result.getRunId());
        s.put("zoneId", window.getZoneId());
        s.put("districtId", window.getDistrictId());
        s.put("changeSeq", window.getChangeSeq());
        s.put("windowStart", result.getWindowStart());
        s.put("windowEnd", result.getWindowEnd());
        s.put("tupleCount", window.getTupleCount());
        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("zoneMean", result.getZoneMean());
        summary.put("inletFlow", result.getInletFlow());
        s.put("summary", summary);
        return doc;
    }

    // ---- shared ----

    private static ProvenanceDocument head(ZoneWindowAccumulator window, ZoneWindowResult result, String docKind,
                                           WaterLevel level, String docId) {
        ProvenanceDocument doc = new ProvenanceDocument();
        doc.setLevel(level.name());
        doc.setDocKind(docKind);
        doc.setDocId(docId);
        doc.setZoneId(window.getZoneId());
        doc.setEpisodeKey(window.getEpisodeKey());
        doc.setEpisodeSeq(window.getEpisodeSeq());
        doc.setIncidentId(window.getIncidentId());
        doc.setChangeSeq(window.getChangeSeq());
        doc.setWindowStart(result.getWindowStart());
        doc.setWindowEnd(result.getWindowEnd());
        return doc;
    }

    private static Map<String, Object> windowFields(ZoneWindowResult result) {
        Map<String, Object> w = new LinkedHashMap<>();
        w.put("zoneMean", result.getZoneMean());
        w.put("inletFlow", result.getInletFlow());
        w.put("sensorsUsable", result.getSensorsUsable());
        w.put("sensorsTotal", result.getSensorsTotal());
        return w;
    }

    /** Every registry version seen by any device in the window, ascending. */
    private static List<Integer> registryVersions(ZoneWindowAccumulator window) {
        TreeSet<Integer> versions = new TreeSet<>();
        for (DeviceWindowStats d : window.getDevices().values()) {
            versions.addAll(d.getRegistryVersions().keySet());
        }
        return new ArrayList<>(versions);
    }
}
