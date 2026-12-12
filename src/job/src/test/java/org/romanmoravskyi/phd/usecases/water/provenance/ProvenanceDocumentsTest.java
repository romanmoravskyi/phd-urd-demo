package org.romanmoravskyi.phd.usecases.water.provenance;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.romanmoravskyi.phd.usecases.water.level.WaterLevel;
import org.romanmoravskyi.phd.usecases.water.model.WaterReading;
import org.romanmoravskyi.phd.usecases.water.model.ZoneWindowResult;
import org.romanmoravskyi.phd.usecases.water.rule.AnomalyRule;
import org.romanmoravskyi.phd.usecases.water.rule.RuleSettings;
import org.romanmoravskyi.phd.usecases.water.window.ZoneWindowAccumulator;
import org.romanmoravskyi.phd.usecases.water.window.ZoneWindowAggregate;
import org.testng.annotations.Test;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

/**
 * The documents of contract 7.1 to 7.4. The field sets are written out here from the contract and also compared
 * with the reference files in {@code src/test/resources/water}. Run with {@code -Dprov.golden.out=<dir>} to
 * write the reference files from the current output.
 */
public class ProvenanceDocumentsTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final long START = 60_000L;
    private static final long END = 120_000L;
    private static final String RUN = "run-7";

    private static final Set<String> DEVICE_KEYS = keys("docKind", "level", "runId", "zoneId", "districtId",
            "episodeKey", "incidentId", "deviceId", "typeId", "kind", "unit", "episodeSeq", "readingCount",
            "usedCount", "changeSeq", "windowStart", "windowEnd", "avg", "min", "max", "registryVersions",
            "provenance");
    private static final Set<String> VERSION_KEYS = keys("version", "validFrom", "sectionId", "serialNumber",
            "calibrationOffset");
    private static final Set<String> READING_KEYS = keys("uid", "packId", "packIndex", "timestamp", "receivedAt",
            "rawValue", "rawUnit", "factor", "convertedValue", "calibrationOffset", "value", "registryVersion",
            "registryValidFrom", "sectionId", "checks", "flag", "inZoneMean", "excludedReason");
    private static final Set<String> ZONE_KEYS = keys("docKind", "level", "runId", "zoneId", "districtId",
            "episodeKey", "incidentId", "episodeSeq", "changeSeq", "windowStart", "windowEnd", "deviceDocIds",
            "readingCount", "registryVersions", "window", "metrics", "rule", "suppression");
    private static final Set<String> ZONE_WINDOW_KEYS = keys("zoneMean", "inletFlow", "sensorsUsable",
            "sensorsTotal", "included", "excluded");
    private static final Set<String> METRICS_KEYS = keys("baselineMean", "baselineFlow", "baselineWindows",
            "baselineFrozen", "dropPct", "flowRisePct", "median", "sensorsDropped", "deviations");
    private static final Set<String> RULE_KEYS = keys("ruleVersion", "thresholds", "conditionsMet", "consecutive",
            "causes");
    private static final Set<String> CONTEXT_KEYS = keys("docKind", "level", "runId", "zoneId", "districtId",
            "changeSeq", "windowStart", "windowEnd", "tupleCount", "devices", "registryVersions", "flagCounts",
            "window", "rule", "suppressed");
    private static final Set<String> CONTEXT_WINDOW_KEYS = keys("zoneMean", "inletFlow", "sensorsUsable",
            "sensorsTotal");
    private static final Set<String> CONTEXT_RULE_KEYS = keys("ruleVersion", "causes");
    private static final Set<String> SUMMARY_KEYS = keys("docKind", "level", "runId", "zoneId", "districtId",
            "changeSeq", "windowStart", "windowEnd", "tupleCount", "summary");

    private static Set<String> keys(String... names) {
        return new TreeSet<>(Arrays.asList(names));
    }

    private static Set<String> fieldsOf(JsonNode node) {
        Set<String> names = new TreeSet<>();
        for (Iterator<String> it = node.fieldNames(); it.hasNext(); ) {
            names.add(it.next());
        }
        return names;
    }

    // ---- fixture ----

    private static WaterReading reading(String deviceId, String kind, int n, double value, int version) {
        WaterReading r = new WaterReading();
        long ts = START + 1_000L + 2_000L * n;
        boolean pressure = "pressure".equals(kind);
        r.setUid(ts * 1024 + deviceId.hashCode() % 1000);
        r.setDeviceId(deviceId);
        r.setPackId(deviceId + "/" + (START + 1_000L));
        r.setPackIndex(n);
        r.setTimestamp(ts);
        r.setReceivedAt(ts + 40);
        r.setKind(kind);
        r.setRawValue(pressure ? value * 100_000 : value / 3.6);
        r.setRawUnit(pressure ? "Pa" : "l/s");
        r.setTypeId(pressure ? "PT-NET" : "FM-IN");
        r.setDistrictId("02");
        r.setZoneId("017");
        r.setSectionId("017-1");
        r.setSerialNumber("SN-" + deviceId);
        r.setRegistryVersion(version);
        r.setRegistryValidFrom(version == 41 ? 1_000L : 90_000L);
        r.setCalibrationOffset(version == 41 ? 0.0 : 0.03);
        r.setUnit(pressure ? "bar" : "m3/h");
        r.setFactor(pressure ? 0.00001 : 3.6);
        r.setMin(pressure ? 0 : 0);
        r.setMax(pressure ? 10 : 600);
        r.setConvertedValue(value);
        r.setValue(value + r.getCalibrationOffset());
        r.setFlag(WaterReading.FLAG_OK);
        r.setLevel(WaterLevel.DETAILED);
        r.setEpisodeKey("z017-0003");
        r.setEpisodeSeq(3);
        r.setIncidentId("inc-z017-0001");
        r.setChangeSeq(7);
        return r;
    }

    /** A zone window: seven pressure sensors and the inlet flow, {@code perDevice} readings each. Sensor 2 changes registry version halfway; sensor 5 gives one out-of-range reading and sensor 6 only out-of-range readings. */
    private static ZoneWindowAccumulator window(WaterLevel level, int perDevice) {
        ZoneWindowAggregate aggregate = new ZoneWindowAggregate();
        ZoneWindowAccumulator acc = aggregate.createAccumulator();
        for (int n = 0; n < perDevice; n++) {
            for (int d = 0; d < 7; d++) {
                int version = d == 2 && n >= perDevice / 2 ? 42 : 41;
                WaterReading r = reading("P-017-" + d, "pressure", n, 4.0 + 0.1 * d + 0.01 * n, version);
                if ((d == 5 && n == 0) || d == 6) {
                    r.setConvertedValue(99.0);
                    r.setValue(99.0);
                    r.setFlag(WaterReading.FLAG_UNUSABLE);
                    r.setExcludedReason(WaterReading.EXCLUDED_RANGE);
                }
                r.setLevel(level);
                aggregate.add(r, acc);
            }
            WaterReading f = reading("F-017", "flow", n, 120.0 + n, 41);
            f.setLevel(level);
            aggregate.add(f, acc);
        }
        return acc;
    }

    private static ZoneWindowResult result(ZoneWindowAccumulator w) {
        ZoneWindowResult r = new ZoneWindowResult();
        r.setZoneId(w.getZoneId());
        r.setDistrictId(w.getDistrictId());
        r.setRunId(RUN);
        r.setLevel(w.getLevel().name());
        r.setWindowStart(START);
        r.setWindowEnd(END);
        r.setZoneMean(w.zoneMean());
        r.setInletFlow(w.inletFlow());
        r.setSensorsUsable(w.sensorsUsable());
        r.setSensorsTotal(w.sensorsTotal());
        return r;
    }

    private static List<ProvenanceDocument> documents(WaterLevel level, int perDevice) {
        ZoneWindowAccumulator w = window(level, perDevice);
        AnomalyRule rule = new AnomalyRule(RuleSettings.defaults());
        ProvenanceDocuments.RuleDetail detail = rule.detail(rule.evaluate(w, new AnomalyRule.State()));
        return w.getStrategy().documents(w, result(w), detail);
    }

    /** The source as it is written to the index: serialised and read back, so numbers have their JSON types. */
    private static JsonNode source(ProvenanceDocument d) {
        try {
            return JSON.readTree(JSON.writeValueAsString(d.getSource()));
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    // ---- counts and ids ----

    @Test
    public void detailedGivesNineDocumentsForEightDevicesAndTheOtherLevelsOneOrNone() {
        List<ProvenanceDocument> detailed = documents(WaterLevel.DETAILED, 2);
        assertEquals(detailed.size(), 9);
        assertEquals(detailed.stream().filter(d -> "device".equals(d.getDocKind())).count(), 8);
        assertEquals(detailed.stream().filter(d -> "zone".equals(d.getDocKind())).count(), 1);
        assertEquals(documents(WaterLevel.CONTEXT, 2).size(), 1);
        assertEquals(documents(WaterLevel.SUMMARY, 2).size(), 1);
        assertEquals(documents(WaterLevel.NONE, 2).size(), 0);
    }

    @Test
    public void docIdsFollowTheContractAndAreDeterministic() {
        List<ProvenanceDocument> a = documents(WaterLevel.DETAILED, 2);
        List<ProvenanceDocument> b = documents(WaterLevel.DETAILED, 2);
        List<String> ids = new ArrayList<>();
        for (ProvenanceDocument d : a) {
            ids.add(d.getDocId());
        }
        assertEquals(ids, List.of(
                "run-7-z017-0003-F-017-120000", "run-7-z017-0003-P-017-0-120000", "run-7-z017-0003-P-017-1-120000",
                "run-7-z017-0003-P-017-2-120000", "run-7-z017-0003-P-017-3-120000", "run-7-z017-0003-P-017-4-120000",
                "run-7-z017-0003-P-017-5-120000", "run-7-z017-0003-P-017-6-120000", "run-7-z017-0003-zone-120000"));
        for (int i = 0; i < a.size(); i++) {
            assertEquals(a.get(i).getDocId(), b.get(i).getDocId());
            assertEquals(source(a.get(i)), source(b.get(i)));
        }
        assertEquals(documents(WaterLevel.CONTEXT, 2).get(0).getDocId(), "run-7-ctx-017-120000");
        assertEquals(documents(WaterLevel.SUMMARY, 2).get(0).getDocId(), "run-7-sum-017-120000");
    }

    @Test
    public void routingFieldsCarryTheWindowStamp() {
        for (ProvenanceDocument d : documents(WaterLevel.DETAILED, 2)) {
            assertEquals(d.getLevel(), "DETAILED");
            assertEquals(d.getZoneId(), "017");
            assertEquals(d.getEpisodeKey(), "z017-0003");
            assertEquals(d.getEpisodeSeq(), 3);
            assertEquals(d.getIncidentId(), "inc-z017-0001");
            assertEquals(d.getChangeSeq(), 7L);
            assertEquals(d.getWindowStart(), START);
            assertEquals(d.getWindowEnd(), END);
            if ("device".equals(d.getDocKind())) {
                assertEquals(d.getDocId().contains(d.getDeviceId()), true);
            } else {
                assertNull(d.getDeviceId());
            }
        }
        assertEquals(documents(WaterLevel.CONTEXT, 2).get(0).getLevel(), "CONTEXT");
        assertEquals(documents(WaterLevel.SUMMARY, 2).get(0).getLevel(), "SUMMARY");
    }

    // ---- field sets (contract 7.1 to 7.4) ----

    @Test
    public void detailedDocumentsHaveExactlyTheContractFields() {
        List<ProvenanceDocument> docs = documents(WaterLevel.DETAILED, 2);
        for (ProvenanceDocument d : docs.subList(0, 8)) {
            JsonNode s = source(d);
            assertEquals(fieldsOf(s), DEVICE_KEYS);
            assertEquals(fieldsOf(s.get("registryVersions").get(0)), VERSION_KEYS);
            assertEquals(fieldsOf(s.get("provenance")), keys("readings"));
            assertEquals(fieldsOf(s.get("provenance").get("readings").get(0)), READING_KEYS);
            assertEquals(fieldsOf(s.get("provenance").get("readings").get(0).get("checks")), keys("range"));
        }
        JsonNode zone = source(docs.get(8));
        assertEquals(fieldsOf(zone), ZONE_KEYS);
        assertEquals(fieldsOf(zone.get("window")), ZONE_WINDOW_KEYS);
        assertEquals(fieldsOf(zone.get("metrics")), METRICS_KEYS);
        assertEquals(fieldsOf(zone.get("rule")), RULE_KEYS);
        assertEquals(fieldsOf(zone.get("window").get("excluded").get(0)), keys("deviceId", "reason"));
    }

    @Test
    public void contextAndSummaryHaveExactlyTheContractFields() {
        JsonNode context = source(documents(WaterLevel.CONTEXT, 2).get(0));
        assertEquals(fieldsOf(context), CONTEXT_KEYS);
        assertEquals(fieldsOf(context.get("window")), CONTEXT_WINDOW_KEYS);
        assertEquals(fieldsOf(context.get("rule")), CONTEXT_RULE_KEYS);
        assertEquals(fieldsOf(context.get("devices").get(0)), keys("deviceId", "readingCount", "avg"));
        assertEquals(fieldsOf(context.get("flagCounts")), keys("range"));
        assertEquals(fieldsOf(source(documents(WaterLevel.SUMMARY, 2).get(0))), SUMMARY_KEYS);
        assertEquals(fieldsOf(source(documents(WaterLevel.SUMMARY, 2).get(0)).get("summary")),
                keys("zoneMean", "inletFlow"));
    }

    @Test
    public void everyDocumentEqualsItsReferenceFile() throws IOException {
        List<ProvenanceDocument> detailed = documents(WaterLevel.DETAILED, 2);
        JsonNode device = source(detailed.get(3));
        JsonNode zone = source(detailed.get(8));
        JsonNode context = source(documents(WaterLevel.CONTEXT, 2).get(0));
        JsonNode summary = source(documents(WaterLevel.SUMMARY, 2).get(0));
        String out = System.getProperty("prov.golden.out");
        if (out != null) {
            write(out, "provenance-detailed-device.json", device);
            write(out, "provenance-detailed-zone.json", zone);
            write(out, "provenance-context-zone.json", context);
            write(out, "provenance-summary-zone.json", summary);
        }
        assertEquals(device, reference("provenance-detailed-device.json"));
        assertEquals(zone, reference("provenance-detailed-zone.json"));
        assertEquals(context, reference("provenance-context-zone.json"));
        assertEquals(summary, reference("provenance-summary-zone.json"));
    }

    private static JsonNode reference(String name) throws IOException {
        try (InputStream in = ProvenanceDocumentsTest.class.getResourceAsStream("/water/" + name)) {
            return JSON.readTree(in);
        }
    }

    private static void write(String dir, String name, JsonNode node) throws IOException {
        Files.write(Path.of(dir, name),
                (JSON.writerWithDefaultPrettyPrinter().writeValueAsString(node) + "\n").getBytes(StandardCharsets.UTF_8));
    }

    // ---- content ----

    @Test
    public void aWindowWithTwoRegistryVersionsHasBothOnTheDeviceAndOnTheZone() {
        List<ProvenanceDocument> docs = documents(WaterLevel.DETAILED, 4);
        JsonNode device = source(docs.get(3));
        assertEquals(device.get("deviceId").asText(), "P-017-2");
        JsonNode versions = device.get("registryVersions");
        assertEquals(versions.size(), 2);
        assertEquals(versions.get(0).get("version").asInt(), 41);
        assertEquals(versions.get(1).get("version").asInt(), 42);
        assertEquals(versions.get(1).get("calibrationOffset").asDouble(), 0.03, 1e-12);
        JsonNode readings = device.get("provenance").get("readings");
        assertEquals(readings.size(), 4);
        assertEquals(readings.get(0).get("registryVersion").asInt(), 41);
        assertEquals(readings.get(3).get("registryVersion").asInt(), 42);
        assertEquals(source(docs.get(8)).get("registryVersions").toString(), "[41,42]");
        assertEquals(source(documents(WaterLevel.CONTEXT, 4).get(0)).get("registryVersions").toString(), "[41,42]");
    }

    @Test
    public void zoneDocumentListsItsDeviceDocumentsAndTheExcludedSensor() {
        List<ProvenanceDocument> docs = documents(WaterLevel.DETAILED, 2);
        JsonNode zone = source(docs.get(8));
        assertEquals(zone.get("deviceDocIds").size(), 8);
        assertEquals(zone.get("deviceDocIds").get(0).asText(), docs.get(0).getDocId());
        assertEquals(zone.get("readingCount").asInt(), 16);
        assertEquals(zone.get("window").get("sensorsTotal").asInt(), 7);
        assertEquals(zone.get("window").get("sensorsUsable").asInt(), 6);
        assertEquals(zone.get("window").get("excluded").toString(), "[{\"deviceId\":\"P-017-6\",\"reason\":\"RANGE\"}]");
        JsonNode device = source(docs.get(6));
        assertEquals(device.get("deviceId").asText(), "P-017-5");
        assertEquals(device.get("usedCount").asInt(), 1);
        JsonNode first = device.get("provenance").get("readings").get(0);
        assertEquals(first.get("flag").asText(), "UNUSABLE");
        assertEquals(first.get("excludedReason").asText(), "RANGE");
        assertEquals(first.get("checks").get("range").asText(), "FAIL");
        assertEquals(first.get("inZoneMean").asBoolean(), false);
        assertTrue(device.get("provenance").get("readings").get(1).get("inZoneMean").asBoolean());
        assertEquals(source(documents(WaterLevel.CONTEXT, 2).get(0)).get("flagCounts").get("range").asInt(), 3);
    }

    @Test
    public void strategyIsChosenByLevel() {
        for (WaterLevel level : WaterLevel.values()) {
            assertEquals(WaterStrategies.forLevel(level).level(), level);
        }
        assertEquals(window(WaterLevel.SUMMARY, 1).getStrategy().level(), WaterLevel.SUMMARY);
    }

    // ---- size, for the report (not an assertion on the number) ----

    @Test
    public void sizeOfADeviceDocument() throws IOException {
        List<ProvenanceDocument> docs = documents(WaterLevel.DETAILED, 30);
        int device = JSON.writeValueAsBytes(docs.get(1).getSource()).length;
        int zone = JSON.writeValueAsBytes(docs.get(8).getSource()).length;
        int all = 0;
        for (ProvenanceDocument d : docs) {
            all += JSON.writeValueAsBytes(d.getSource()).length;
        }
        System.out.println("PROVENANCE-SIZE device=" + device + " B, zone=" + zone + " B, window=" + all + " B");
        assertTrue(device > 0);
    }
}
