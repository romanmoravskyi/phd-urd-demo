package org.romanmoravskyi.phd.usecases.water.level;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.java.utils.ParameterTool;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.testng.annotations.Test;

import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

public class WaterLevelsTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    public void orderIsDetailedContextSummaryNone() {
        assertEquals(WaterLevels.SET.ordered(), Arrays.asList(WaterLevel.values()));
        assertEquals(WaterLevels.SET.ordered(), List.of(
                WaterLevel.DETAILED, WaterLevel.CONTEXT, WaterLevel.SUMMARY, WaterLevel.NONE));
        assertTrue(WaterLevels.SET.rank(WaterLevel.DETAILED) > WaterLevels.SET.rank(WaterLevel.CONTEXT));
        assertTrue(WaterLevels.SET.rank(WaterLevel.CONTEXT) > WaterLevels.SET.rank(WaterLevel.SUMMARY));
        assertTrue(WaterLevels.SET.rank(WaterLevel.SUMMARY) > WaterLevels.SET.rank(WaterLevel.NONE));
    }

    @Test
    public void fromCeilingMapsByName() {
        assertEquals(WaterLevel.fromCeiling(ProvenanceLevel.DETAILED), WaterLevel.DETAILED);
        assertEquals(WaterLevel.fromCeiling(ProvenanceLevel.SUMMARY), WaterLevel.SUMMARY);
        assertEquals(WaterLevel.fromCeiling(ProvenanceLevel.NONE), WaterLevel.NONE);
    }

    @Test
    public void lowerOfSummaryAndContextIsSummary() {
        assertEquals(WaterLevels.SET.lower(WaterLevel.SUMMARY, WaterLevel.CONTEXT), WaterLevel.SUMMARY);
        assertEquals(WaterLevels.SET.lower(WaterLevel.DETAILED, WaterLevel.CONTEXT), WaterLevel.CONTEXT);
        assertEquals(WaterLevels.SET.lower(WaterLevel.NONE, WaterLevel.CONTEXT), WaterLevel.NONE);
    }

    @Test
    public void watchEventRoundTrip() throws Exception {
        ZoneWatchEvent e = new ZoneWatchEvent();
        e.setZoneId("017");
        e.setDistrictId("02");
        e.setAction("RELEASE");
        e.setReason("MANUAL_CLOSE");
        e.setCloseReason("BURST");
        e.setIncidentId("inc-z017-0001");
        e.setAt(1000L);
        e.setSource("web");
        String json = MAPPER.writeValueAsString(e);
        JsonNode node = MAPPER.readTree(json);
        for (String f : List.of("zoneId", "districtId", "action", "reason", "closeReason", "incidentId", "at", "source")) {
            assertTrue(node.has(f), f);
        }
        ZoneWatchEvent back = MAPPER.readValue(json, ZoneWatchEvent.class);
        assertEquals(back.getCloseReason(), "BURST");
        assertEquals(back.getIncidentId(), "inc-z017-0001");
        assertEquals(back.getAt(), 1000L);
        assertEquals(MAPPER.writeValueAsString(back), json);
    }

    @Test
    public void levelChangeRoundTrip() throws Exception {
        ZoneLevelChange c = new ZoneLevelChange();
        c.setRunId("run-1");
        c.setChangeSeq(7L);
        c.setAt(2000L);
        c.setKind("ZONE");
        c.setZoneId("017");
        c.setFrom("CONTEXT");
        c.setTo("DETAILED");
        c.setReason("ANOMALY");
        c.setCeiling("DETAILED");
        c.setEpisodeSeq(3);
        c.setEpisodeKey("z017-0003");
        c.setIncidentId("inc-z017-0001");
        String json = MAPPER.writeValueAsString(c);
        JsonNode node = MAPPER.readTree(json);
        assertEquals(node.get("episodeSeq").asInt(), 3);
        assertEquals(node.get("incidentId").asText(), "inc-z017-0001");
        assertTrue(node.has("closeReason"));
        ZoneLevelChange back = MAPPER.readValue(json, ZoneLevelChange.class);
        assertEquals(back.getEpisodeSeq(), Integer.valueOf(3));
        assertEquals(back.getFrom(), "CONTEXT");
        assertEquals(MAPPER.writeValueAsString(back), json);
    }

    @Test
    public void bookEventRoundTrip() throws Exception {
        ZoneBookEvent b = new ZoneBookEvent();
        b.setKind("INCIDENT_OPENED");
        b.setZoneId("017");
        b.setDistrictId("02");
        b.setEpisodeKey("z017-0003");
        b.setEpisodeSeq(3);
        b.setIncidentId("inc-z017-0001");
        b.setIncidentSeq(1);
        b.setCause("PRESSURE_DROP");
        b.setClosedBy("CEILING");
        b.setClosedByLevel("SUMMARY");
        b.setCloseReason("COMMS");
        b.setDeferred("LIMIT");
        b.setChangeSeq(9L);
        b.setAt(3000L);
        String json = MAPPER.writeValueAsString(b);
        JsonNode node = MAPPER.readTree(json);
        for (String f : List.of("kind", "zoneId", "districtId", "episodeKey", "episodeSeq", "incidentId", "incidentSeq",
                "cause", "closedBy", "closedByLevel", "closeReason", "deferred", "changeSeq", "at")) {
            assertTrue(node.has(f), f);
        }
        ZoneBookEvent back = MAPPER.readValue(json, ZoneBookEvent.class);
        assertEquals(back.getEpisodeSeq(), Integer.valueOf(3));
        assertEquals(back.getIncidentSeq(), Integer.valueOf(1));
        assertEquals(back.getClosedByLevel(), "SUMMARY");
        assertEquals(MAPPER.writeValueAsString(back), json);
    }

    @Test
    public void planRoundTripKeepsLevelNames() throws Exception {
        ZoneLevel z = new ZoneLevel();
        z.setLevel("DETAILED");
        z.setEpisodeSeq(3);
        z.setEpisodeKey("z017-0003");
        z.setIncidentId("inc-z017-0001");
        ZoneLevelPlan p = new ZoneLevelPlan();
        p.setChangeSeq(4L);
        p.setCeiling("SUMMARY");
        p.setDefaultLevel("SUMMARY");
        p.getZones().put("017", z);
        String json = MAPPER.writeValueAsString(p);
        JsonNode node = MAPPER.readTree(json);
        assertEquals(node.get("ceiling").asText(), "SUMMARY");
        assertEquals(node.get("defaultLevel").asText(), "SUMMARY");
        assertEquals(node.get("zones").get("017").get("level").asText(), "DETAILED");
        assertEquals(node.get("zones").get("017").get("episodeSeq").asInt(), 3);
        ZoneLevelPlan back = MAPPER.readValue(json, ZoneLevelPlan.class);
        Map<String, ZoneLevel> zones = back.getZones();
        assertEquals(zones.get("017").getLevel(), "DETAILED");
        assertEquals(zones.get("017").getIncidentId(), "inc-z017-0001");
        assertEquals(MAPPER.writeValueAsString(back), json);
    }

    @Test
    public void noIntLevelFieldInPlanOrMessages() {
        for (Class<?> c : List.of(ZoneLevelPlan.class, ZoneLevel.class, ZoneLevelChange.class, ZoneBookEvent.class)) {
            for (Field f : c.getDeclaredFields()) {
                if (f.getName().toLowerCase().contains("level") || f.getName().equals("ceiling")
                        || f.getName().equals("from") || f.getName().equals("to")) {
                    assertNotEquals(f.getType(), int.class, c.getSimpleName() + "." + f.getName());
                    assertNotEquals(f.getType(), Integer.class, c.getSimpleName() + "." + f.getName());
                }
            }
        }
    }

    @Test
    public void settingsAcceptBoundsAndDefaults() {
        ZoneLevelSettings d = ZoneLevelSettings.fromParams(ParameterTool.fromMap(Map.of()));
        assertEquals(d.getMaxDetailed(), 5);
        assertEquals(d.getWatchTopic(), "control.zone-watch");
        assertEquals(d.getChangeTopic(), "output.zone-level");
        assertEquals(new ZoneLevelSettings(1, "a", "b").getMaxDetailed(), 1);
        assertEquals(new ZoneLevelSettings(60, "a", "b").getMaxDetailed(), 60);
    }

    @Test
    public void settingsRejectBadLimitAndEmptyTopic() {
        assertThrows(IllegalArgumentException.class, () -> new ZoneLevelSettings(0, "a", "b"));
        assertThrows(IllegalArgumentException.class, () -> new ZoneLevelSettings(61, "a", "b"));
        assertThrows(IllegalArgumentException.class, () -> new ZoneLevelSettings(5, "", "b"));
        assertThrows(IllegalArgumentException.class, () -> new ZoneLevelSettings(5, "a", "  "));
        assertThrows(IllegalArgumentException.class, () -> ZoneLevelSettings.fromParams(
                ParameterTool.fromMap(Map.of("level.zones.maxDetailed", "61"))));
        assertThrows(IllegalArgumentException.class, () -> ZoneLevelSettings.fromParams(
                ParameterTool.fromMap(Map.of("level.watch.topic", ""))));
        assertFalse(WaterLevels.SET.ordered().isEmpty());
    }
}
