package org.romanmoravskyi.phd.usecases.water.level;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.testng.annotations.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

public class ZoneLevelBookTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String RUN = "run-1";

    private static ZoneLevelBook book() {
        return book(5, Map.of(), Map.of());
    }

    private static ZoneLevelBook book(int maxDetailed, Map<String, Integer> episodes, Map<String, Integer> incidents) {
        return new ZoneLevelBook(new ZoneLevelSettings(maxDetailed, "control.zone-watch", "output.zone-level"),
                RUN, episodes, incidents);
    }

    private static ZoneWatchEvent watch(String zone) {
        return watch(zone, "PRESSURE_DROP");
    }

    private static ZoneWatchEvent watch(String zone, String cause) {
        ZoneWatchEvent e = new ZoneWatchEvent();
        e.setZoneId(zone);
        e.setDistrictId("02");
        e.setAction("WATCH");
        e.setReason(cause);
        e.setAt(100L);
        e.setSource("job");
        return e;
    }

    private static ZoneWatchEvent clean(String zone) {
        ZoneWatchEvent e = new ZoneWatchEvent();
        e.setZoneId(zone);
        e.setAction("RELEASE");
        e.setReason("CLEAN_WINDOWS");
        e.setAt(200L);
        e.setSource("job");
        return e;
    }

    private static ZoneWatchEvent manualClose(String zone, String incidentId, String closeReason) {
        ZoneWatchEvent e = new ZoneWatchEvent();
        e.setZoneId(zone);
        e.setAction("RELEASE");
        e.setReason("MANUAL_CLOSE");
        e.setCloseReason(closeReason);
        e.setIncidentId(incidentId);
        e.setAt(300L);
        e.setSource("web");
        return e;
    }

    private static List<String> reasons(ZoneLevelBook.Result r) {
        return r.getChanges().stream().map(ZoneLevelChange::getReason).collect(Collectors.toList());
    }

    private static List<String> kinds(ZoneLevelBook.Result r) {
        return r.getEvents().stream().map(ZoneBookEvent::getKind).collect(Collectors.toList());
    }

    private static ZoneBookEvent eventOf(ZoneLevelBook.Result r, String kind) {
        return r.getEvents().stream().filter(e -> e.getKind().equals(kind)).findFirst().orElseThrow();
    }

    private static ZoneLevelChange changeOf(ZoneLevelBook.Result r, String reason) {
        return r.getChanges().stream().filter(c -> c.getReason().equals(reason)).findFirst().orElseThrow();
    }

    private static String levelOf(ZoneLevelPlan plan, String zone) {
        ZoneLevel z = plan.getZones().get(zone);
        return z == null ? plan.getDefaultLevel() : z.getLevel();
    }

    private static String json(Object o) throws Exception {
        return MAPPER.writeValueAsString(o);
    }

    // Table of section 5 of the use case: three ceilings, a zone under watch and a zone without.

    @Test
    public void levelTableOfThreeCeilings() {
        Object[][] rows = {
                {ProvenanceLevel.DETAILED, "CONTEXT", "DETAILED"},
                {ProvenanceLevel.SUMMARY, "SUMMARY", "SUMMARY"},
                {ProvenanceLevel.NONE, "NONE", "NONE"},
        };
        for (Object[] row : rows) {
            ZoneLevelBook b = book();
            b.onCeiling((ProvenanceLevel) row[0], 1L);
            ZoneLevelPlan plan = b.onWatch(watch("017")).getPlan();
            assertEquals(levelOf(plan, "031"), row[1], "zone without watch at " + row[0]);
            assertEquals(levelOf(plan, "017"), row[2], "zone under watch at " + row[0]);
            assertEquals(plan.getDefaultLevel(), row[1]);
            assertEquals(plan.getCeiling(), ((ProvenanceLevel) row[0]).name());
        }
    }

    @Test
    public void policyIsLowerOfCeilingAndRequest() {
        ZoneLevelPolicy p = new ZoneLevelPolicy();
        assertEquals(p.initial(), WaterLevel.CONTEXT);
        assertEquals(p.next(WaterLevel.CONTEXT, new ZoneLevelPolicy.Input(WaterLevel.DETAILED, true)),
                WaterLevel.DETAILED);
        assertEquals(p.next(WaterLevel.CONTEXT, new ZoneLevelPolicy.Input(WaterLevel.DETAILED, false)),
                WaterLevel.CONTEXT);
        assertEquals(p.next(WaterLevel.DETAILED, new ZoneLevelPolicy.Input(WaterLevel.SUMMARY, true)),
                WaterLevel.SUMMARY);
        assertEquals(p.next(WaterLevel.DETAILED, new ZoneLevelPolicy.Input(WaterLevel.SUMMARY, false)),
                WaterLevel.SUMMARY);
        assertEquals(p.next(WaterLevel.SUMMARY, new ZoneLevelPolicy.Input(WaterLevel.NONE, true)), WaterLevel.NONE);
        assertEquals(p.next(WaterLevel.SUMMARY, new ZoneLevelPolicy.Input(WaterLevel.NONE, false)), WaterLevel.NONE);
    }

    // Scenario 1 and case 2a of stage 1.

    @Test
    public void scenarioOneWatchThenManualClose() {
        ZoneLevelBook b = book();
        ZoneLevelBook.Result w = b.onWatch(watch("017"));
        assertEquals(kinds(w), List.of("INCIDENT_OPENED", "EPISODE_OPENED"));
        assertEquals(eventOf(w, "INCIDENT_OPENED").getIncidentId(), "inc-z017-0001");
        assertEquals(eventOf(w, "INCIDENT_OPENED").getCause(), "PRESSURE_DROP");
        assertEquals(eventOf(w, "EPISODE_OPENED").getEpisodeKey(), "z017-0001");
        assertEquals(eventOf(w, "EPISODE_OPENED").getEpisodeSeq(), Integer.valueOf(1));
        assertEquals(eventOf(w, "EPISODE_OPENED").getIncidentId(), "inc-z017-0001");
        assertEquals(reasons(w), List.of("START", "ANOMALY"));
        ZoneLevelChange up = changeOf(w, "ANOMALY");
        assertEquals(up.getKind(), "ZONE");
        assertEquals(up.getZoneId(), "017");
        assertEquals(up.getFrom(), "CONTEXT");
        assertEquals(up.getTo(), "DETAILED");
        assertEquals(up.getEpisodeKey(), "z017-0001");
        assertEquals(up.getIncidentId(), "inc-z017-0001");
        ZoneLevel z = w.getPlan().getZones().get("017");
        assertEquals(z.getLevel(), "DETAILED");
        assertEquals(z.getEpisodeKey(), "z017-0001");
        assertEquals(z.getEpisodeSeq(), 1);
        assertEquals(z.getIncidentId(), "inc-z017-0001");

        ZoneLevelBook.Result r = b.onWatch(manualClose("017", "inc-z017-0001", "BURST"));
        assertEquals(kinds(r), List.of("EPISODE_ENDED", "INCIDENT_CLOSED"));
        ZoneBookEvent ended = eventOf(r, "EPISODE_ENDED");
        assertEquals(ended.getClosedBy(), "MANUAL_CLOSE");
        assertEquals(ended.getCloseReason(), "BURST");
        assertEquals(ended.getEpisodeKey(), "z017-0001");
        ZoneBookEvent closed = eventOf(r, "INCIDENT_CLOSED");
        assertEquals(closed.getClosedBy(), "MANUAL_CLOSE");
        assertEquals(closed.getCloseReason(), "BURST");
        assertEquals(closed.getIncidentId(), "inc-z017-0001");
        ZoneLevelChange down = changeOf(r, "MANUAL_CLOSE");
        assertEquals(down.getFrom(), "DETAILED");
        assertEquals(down.getTo(), "CONTEXT");
        assertEquals(down.getCloseReason(), "BURST");
        assertEquals(down.getEpisodeKey(), "z017-0001");
        assertTrue(r.getPlan().getZones().isEmpty());
    }

    @Test
    public void watchAfterManualCloseOpensNewIncidentAndEpisode() {
        ZoneLevelBook b = book();
        b.onWatch(watch("017"));
        b.onWatch(manualClose("017", "inc-z017-0001", "COMMS"));
        ZoneLevelBook.Result again = b.onWatch(watch("017"));
        assertEquals(eventOf(again, "INCIDENT_OPENED").getIncidentId(), "inc-z017-0002");
        assertEquals(eventOf(again, "EPISODE_OPENED").getEpisodeKey(), "z017-0002");
        assertEquals(again.getPlan().getZones().get("017").getEpisodeKey(), "z017-0002");
    }

    @Test
    public void cleanWindowsClosesEpisodeAndIncident() {
        ZoneLevelBook b = book();
        b.onWatch(watch("017"));
        ZoneLevelBook.Result r = b.onWatch(clean("017"));
        assertEquals(kinds(r), List.of("EPISODE_ENDED", "INCIDENT_CLOSED"));
        assertEquals(eventOf(r, "EPISODE_ENDED").getClosedBy(), "CLEAN_WINDOWS");
        assertNull(eventOf(r, "INCIDENT_CLOSED").getCloseReason());
        assertEquals(changeOf(r, "CLEAN_WINDOWS").getTo(), "CONTEXT");
    }

    @Test
    public void twoIncidentsOpenAndCloseIndependently() {
        ZoneLevelBook b = book();
        b.onWatch(watch("017"));
        ZoneLevelBook.Result second = b.onWatch(watch("031", "SENSOR_DEVIATION"));
        assertEquals(eventOf(second, "INCIDENT_OPENED").getIncidentId(), "inc-z031-0001");
        assertEquals(eventOf(second, "INCIDENT_OPENED").getCause(), "SENSOR_DEVIATION");
        assertEquals(eventOf(second, "EPISODE_OPENED").getEpisodeKey(), "z031-0001");
        assertEquals(second.getPlan().getZones().keySet(), java.util.Set.of("017", "031"));

        ZoneLevelBook.Result r = b.onWatch(manualClose("031", "inc-z031-0001", "SENSOR_FAULT"));
        for (ZoneBookEvent e : r.getEvents()) {
            assertEquals(e.getZoneId(), "031");
        }
        for (ZoneLevelChange c : r.getChanges()) {
            assertEquals(c.getZoneId(), "031");
        }
        ZoneLevel z017 = r.getPlan().getZones().get("017");
        assertEquals(z017.getLevel(), "DETAILED");
        assertEquals(z017.getEpisodeKey(), "z017-0001");
        assertEquals(z017.getIncidentId(), "inc-z017-0001");
        assertFalse(r.getPlan().getZones().containsKey("031"));

        ZoneLevelBook.Result c017 = b.onWatch(clean("017"));
        assertEquals(eventOf(c017, "INCIDENT_CLOSED").getIncidentId(), "inc-z017-0001");
        assertTrue(c017.getPlan().getZones().isEmpty());
    }

    // Limit of five detailed zones.

    private static ZoneLevelBook fiveDetailed() {
        ZoneLevelBook b = book();
        for (String z : List.of("001", "002", "003", "004", "005")) {
            b.onWatch(watch(z));
        }
        return b;
    }

    @Test
    public void sixthZoneIsDeferredByLimitThenTakesFreedSlot() {
        ZoneLevelBook b = fiveDetailed();
        ZoneLevelBook.Result sixth = b.onWatch(watch("006"));
        assertEquals(kinds(sixth), List.of("INCIDENT_OPENED", "INCIDENT_DEFERRED"));
        assertEquals(eventOf(sixth, "INCIDENT_DEFERRED").getDeferred(), "LIMIT");
        assertEquals(reasons(sixth), List.of("DEFERRED_LIMIT"));
        ZoneLevelChange limit = changeOf(sixth, "DEFERRED_LIMIT");
        assertEquals(limit.getFrom(), "CONTEXT");
        assertEquals(limit.getTo(), "CONTEXT");
        assertEquals(sixth.getPlan().getZones().get("006").getLevel(), "CONTEXT");
        assertNull(sixth.getPlan().getZones().get("006").getEpisodeKey());
        assertEquals(sixth.getPlan().getZones().get("006").getIncidentId(), "inc-z006-0001");

        ZoneLevelBook.Result freed = b.onWatch(clean("003"));
        assertEquals(reasons(freed), List.of("CLEAN_WINDOWS", "SLOT_FREED", "ANOMALY"));
        ZoneLevelChange slot = changeOf(freed, "SLOT_FREED");
        assertEquals(slot.getZoneId(), "006");
        assertEquals(slot.getFrom(), slot.getTo());
        ZoneLevelChange up = changeOf(freed, "ANOMALY");
        assertEquals(up.getZoneId(), "006");
        assertEquals(up.getFrom(), "CONTEXT");
        assertEquals(up.getTo(), "DETAILED");
        assertEquals(kinds(freed), List.of("EPISODE_ENDED", "INCIDENT_CLOSED", "INCIDENT_DEFERRED", "EPISODE_OPENED"));
        ZoneBookEvent ended = freed.getEvents().get(2);
        assertEquals(ended.getZoneId(), "006");
        assertNull(ended.getDeferred());
        assertEquals(freed.getEvents().get(3).getZoneId(), "006");
        assertEquals(freed.getEvents().get(3).getEpisodeKey(), "z006-0001");
        assertEquals(freed.getPlan().getZones().get("006").getLevel(), "DETAILED");
    }

    @Test
    public void freedSlotUnderSummaryCeilingDefersByCeiling() {
        ZoneLevelBook b = fiveDetailed();
        b.onWatch(watch("006"));
        b.onCeiling(ProvenanceLevel.SUMMARY, 5L);
        ZoneLevelBook.Result freed = b.onWatch(clean("003"));
        assertEquals(reasons(freed), List.of("CLEAN_WINDOWS", "SLOT_FREED", "DEFERRED_CEILING"));
        assertEquals(changeOf(freed, "SLOT_FREED").getZoneId(), "006");
        assertEquals(changeOf(freed, "SLOT_FREED").getFrom(), "SUMMARY");
        assertEquals(changeOf(freed, "DEFERRED_CEILING").getZoneId(), "006");
        assertEquals(kinds(freed), List.of("INCIDENT_CLOSED", "INCIDENT_DEFERRED"));
        assertEquals(eventOf(freed, "INCIDENT_DEFERRED").getDeferred(), "CEILING");
        assertEquals(eventOf(freed, "INCIDENT_DEFERRED").getZoneId(), "006");
        assertEquals(freed.getPlan().getZones().get("006").getLevel(), "SUMMARY");

        ZoneLevelBook.Result back = b.onCeiling(ProvenanceLevel.DETAILED, 6L);
        ZoneBookEvent opened006 = back.getEvents().stream()
                .filter(e -> e.getZoneId().equals("006") && e.getKind().equals("EPISODE_OPENED"))
                .findFirst().orElseThrow();
        assertEquals(opened006.getEpisodeKey(), "z006-0001");
    }

    @Test
    public void releaseOfZoneWithoutSlotFreesNothing() {
        ZoneLevelBook b = fiveDetailed();
        b.onWatch(watch("006"));
        b.onWatch(watch("007"));
        ZoneLevelBook.Result r = b.onWatch(clean("006"));
        assertEquals(reasons(r), List.of("CLEAN_WINDOWS"));
        ZoneLevelChange c = changeOf(r, "CLEAN_WINDOWS");
        assertEquals(c.getFrom(), "CONTEXT");
        assertEquals(c.getTo(), "CONTEXT");
        assertEquals(r.getPlan().getZones().get("007").getLevel(), "CONTEXT");
    }

    @Test
    public void watchUnderSummaryCeilingIsDeferredByCeiling() {
        ZoneLevelBook b = book();
        b.onCeiling(ProvenanceLevel.SUMMARY, 1L);
        ZoneLevelBook.Result w = b.onWatch(watch("017"));
        assertEquals(kinds(w), List.of("INCIDENT_OPENED", "INCIDENT_DEFERRED"));
        assertEquals(eventOf(w, "INCIDENT_DEFERRED").getDeferred(), "CEILING");
        assertEquals(reasons(w), List.of("DEFERRED_CEILING"));
        assertEquals(changeOf(w, "DEFERRED_CEILING").getFrom(), "SUMMARY");
        assertEquals(changeOf(w, "DEFERRED_CEILING").getTo(), "SUMMARY");

        ZoneLevelBook.Result up = b.onCeiling(ProvenanceLevel.DETAILED, 2L);
        assertEquals(reasons(up), List.of("CEILING_UP", "CEILING_UP"));
        ZoneLevelChange zone = up.getChanges().get(1);
        assertEquals(zone.getKind(), "ZONE");
        assertEquals(zone.getFrom(), "SUMMARY");
        assertEquals(zone.getTo(), "DETAILED");
        assertEquals(zone.getEpisodeKey(), "z017-0001");
        assertEquals(kinds(up), List.of("INCIDENT_DEFERRED", "EPISODE_OPENED"));
        assertNull(up.getEvents().get(0).getDeferred());
    }

    // Ceiling records and the ceiling during episodes.

    @Test
    public void ceilingRecordCarriesStreamLevelNeverDetailed() {
        ZoneLevelBook b = book();
        ZoneLevelBook.Result first = b.onCeiling(ProvenanceLevel.DETAILED, 1L);
        ZoneLevelBook.Result down = b.onCeiling(ProvenanceLevel.SUMMARY, 2L);
        ZoneLevelChange c = down.getChanges().get(0);
        assertEquals(c.getKind(), "CEILING");
        assertEquals(c.getFrom(), "CONTEXT");
        assertEquals(c.getTo(), "SUMMARY");
        assertEquals(c.getCeiling(), "SUMMARY");
        assertEquals(c.getReason(), "CEILING_DOWN");
        assertNull(c.getZoneId());

        ZoneLevelChange none = b.onCeiling(ProvenanceLevel.NONE, 3L).getChanges().get(0);
        assertEquals(none.getFrom(), "SUMMARY");
        assertEquals(none.getTo(), "NONE");
        ZoneLevelChange up = b.onCeiling(ProvenanceLevel.SUMMARY, 4L).getChanges().get(0);
        assertEquals(up.getFrom(), "NONE");
        assertEquals(up.getTo(), "SUMMARY");
        assertEquals(up.getReason(), "CEILING_UP");
        ZoneLevelChange top = b.onCeiling(ProvenanceLevel.DETAILED, 5L).getChanges().get(0);
        assertEquals(top.getFrom(), "SUMMARY");
        assertEquals(top.getTo(), "CONTEXT");
        assertEquals(top.getCeiling(), "DETAILED");

        for (ZoneLevelChange x : List.of(first.getChanges().get(0), c, none, up, top)) {
            assertNotEquals(x.getFrom(), "DETAILED");
            assertNotEquals(x.getTo(), "DETAILED");
        }
    }

    @Test
    public void zoneReleasedEarlierGetsNoZoneRecordOnCeiling() {
        ZoneLevelBook b = book();
        b.onWatch(watch("017"));
        b.onWatch(clean("017"));
        ZoneLevelBook.Result down = b.onCeiling(ProvenanceLevel.SUMMARY, 5L);
        assertEquals(down.getChanges().size(), 1);
        assertEquals(down.getChanges().get(0).getKind(), "CEILING");
        assertTrue(down.getEvents().isEmpty());
        assertEquals(levelOf(down.getPlan(), "017"), "SUMMARY");
    }

    @Test
    public void incidentOpenedCarriesDistrict() {
        ZoneWatchEvent e = watch("017");
        e.setDistrictId("03");
        ZoneLevelBook.Result r = book().onWatch(e);
        assertEquals(eventOf(r, "INCIDENT_OPENED").getDistrictId(), "03");
        assertEquals(eventOf(r, "INCIDENT_OPENED").getIncidentSeq(), Integer.valueOf(1));
    }

    @Test
    public void summaryCeilingDuringEpisodesEndsThemAndKeepsIncidents() {
        ZoneLevelBook b = book();
        b.onWatch(watch("017"));
        b.onWatch(watch("031"));
        ZoneLevelBook.Result down = b.onCeiling(ProvenanceLevel.SUMMARY, 10L);
        assertEquals(reasons(down), List.of("CEILING_DOWN", "CEILING_DOWN", "DEFERRED_CEILING",
                "CEILING_DOWN", "DEFERRED_CEILING"));
        assertEquals(kinds(down), List.of("EPISODE_ENDED", "INCIDENT_DEFERRED", "EPISODE_ENDED", "INCIDENT_DEFERRED"));
        for (ZoneBookEvent e : down.getEvents()) {
            if (e.getKind().equals("EPISODE_ENDED")) {
                assertEquals(e.getClosedBy(), "CEILING");
                assertEquals(e.getClosedByLevel(), "SUMMARY");
            } else {
                assertEquals(e.getDeferred(), "CEILING");
            }
        }
        assertFalse(kinds(down).contains("INCIDENT_CLOSED"));
        ZoneLevelChange zone = down.getChanges().get(1);
        assertEquals(zone.getZoneId(), "017");
        assertEquals(zone.getFrom(), "DETAILED");
        assertEquals(zone.getTo(), "SUMMARY");
        assertEquals(zone.getEpisodeKey(), "z017-0001");
        ZoneLevel z = down.getPlan().getZones().get("017");
        assertEquals(z.getLevel(), "SUMMARY");
        assertEquals(z.getIncidentId(), "inc-z017-0001");
        assertNull(z.getEpisodeKey());
        assertEquals(z.getEpisodeSeq(), 0);

        ZoneLevelBook.Result none = b.onCeiling(ProvenanceLevel.NONE, 11L);
        assertFalse(reasons(none).contains("DEFERRED_CEILING"));
        assertEquals(reasons(none), List.of("CEILING_DOWN", "CEILING_DOWN", "CEILING_DOWN"));
        assertTrue(none.getEvents().isEmpty());

        ZoneLevelBook.Result up = b.onCeiling(ProvenanceLevel.DETAILED, 12L);
        assertEquals(reasons(up), List.of("CEILING_UP", "CEILING_UP", "CEILING_UP"));
        assertEquals(up.getChanges().get(1).getFrom(), "NONE");
        assertEquals(up.getChanges().get(1).getTo(), "DETAILED");
        assertEquals(kinds(up), List.of("INCIDENT_DEFERRED", "EPISODE_OPENED", "INCIDENT_DEFERRED", "EPISODE_OPENED"));
        assertEquals(up.getEvents().get(1).getEpisodeKey(), "z017-0002");
        assertEquals(up.getEvents().get(1).getIncidentId(), "inc-z017-0001");
        assertEquals(up.getEvents().get(3).getEpisodeKey(), "z031-0002");
        assertNull(up.getEvents().get(0).getDeferred());
    }

    @Test
    public void zoneWithoutSlotFollowsCeilingWithoutDeferredCeiling() {
        ZoneLevelBook b = fiveDetailed();
        b.onWatch(watch("006"));
        ZoneLevelBook.Result down = b.onCeiling(ProvenanceLevel.SUMMARY, 1L);
        List<ZoneLevelChange> z006 = down.getChanges().stream()
                .filter(c -> "006".equals(c.getZoneId())).collect(Collectors.toList());
        assertEquals(z006.size(), 1);
        assertEquals(z006.get(0).getReason(), "CEILING_DOWN");
        assertEquals(z006.get(0).getFrom(), "CONTEXT");
        assertEquals(z006.get(0).getTo(), "SUMMARY");
        assertTrue(down.getEvents().stream().noneMatch(e -> e.getZoneId().equals("006")));
        assertEquals(reasons(down).stream().filter("DEFERRED_CEILING"::equals).count(), 5L);
    }

    // Inputs that change nothing.

    @Test
    public void repeatedWatchAndReleaseOfUnwatchedZoneChangeNothing() {
        ZoneLevelBook b = book();
        b.onWatch(watch("017"));
        long seq = b.plan().getChangeSeq();
        ZoneLevelBook.Result again = b.onWatch(watch("017"));
        assertTrue(again.getChanges().isEmpty());
        assertTrue(again.getEvents().isEmpty());
        assertEquals(again.getPlan().getChangeSeq(), seq);

        ZoneLevelBook.Result other = b.onWatch(clean("031"));
        assertTrue(other.getChanges().isEmpty());
        assertTrue(other.getEvents().isEmpty());
        assertEquals(other.getPlan().getChangeSeq(), seq);
    }

    @Test
    public void manualCloseWithForeignIncidentIsIgnored() throws Exception {
        ZoneLevelBook b = book();
        b.onWatch(watch("017"));
        String before = json(b.plan());
        for (String foreign : new String[]{"inc-z017-0002", "inc-z031-0001", null}) {
            ZoneLevelBook.Result r = b.onWatch(manualClose("017", foreign, "BURST"));
            assertTrue(r.getChanges().isEmpty());
            assertTrue(r.getEvents().isEmpty());
            assertEquals(json(r.getPlan()), before);
        }
    }

    @Test
    public void cleanWindowsAfterManualCloseIsIgnored() {
        ZoneLevelBook b = book();
        b.onWatch(watch("017"));
        b.onWatch(manualClose("017", "inc-z017-0001", "BURST"));
        long seq = b.plan().getChangeSeq();
        ZoneLevelBook.Result r = b.onWatch(clean("017"));
        assertTrue(r.getChanges().isEmpty());
        assertTrue(r.getEvents().isEmpty());
        assertEquals(r.getPlan().getChangeSeq(), seq);
    }

    @Test
    public void malformedMessagesAreSkipped() {
        ZoneLevelBook b = book();
        b.onWatch(watch("017"));
        long seq = b.plan().getChangeSeq();
        ZoneWatchEvent unknown = watch("031");
        unknown.setAction("PAUSE");
        ZoneWatchEvent noZone = watch("");
        ZoneWatchEvent noReason = watch("031");
        noReason.setReason(null);
        ZoneWatchEvent badRelease = clean("017");
        badRelease.setReason("CEILING");
        for (ZoneWatchEvent e : new ZoneWatchEvent[]{unknown, noZone, noReason, badRelease, null}) {
            ZoneLevelBook.Result r = b.onWatch(e);
            assertTrue(r.getChanges().isEmpty());
            assertTrue(r.getEvents().isEmpty());
            assertEquals(r.getPlan().getChangeSeq(), seq);
        }
        ZoneLevelBook.Result nullCeiling = b.onCeiling(null, 1L);
        assertTrue(nullCeiling.getChanges().isEmpty());
        assertEquals(nullCeiling.getPlan().getChangeSeq(), seq);
    }

    @Test
    public void malformedFirstMessageWritesNoStart() {
        ZoneLevelBook b = book();
        ZoneWatchEvent unknown = watch("031");
        unknown.setAction("PAUSE");
        assertTrue(b.onWatch(unknown).getChanges().isEmpty());
        assertEquals(reasons(b.onCeiling(ProvenanceLevel.DETAILED, 1L)), List.of("START"));
    }

    // Seeded counters.

    @Test
    public void seededCountersContinueNumbers() {
        ZoneLevelBook b = book(5, Map.of("017", 3), Map.of("017", 2));
        ZoneLevelBook.Result r = b.onWatch(watch("017"));
        assertEquals(eventOf(r, "EPISODE_OPENED").getEpisodeKey(), "z017-0004");
        assertEquals(eventOf(r, "EPISODE_OPENED").getEpisodeSeq(), Integer.valueOf(4));
        assertEquals(eventOf(r, "INCIDENT_OPENED").getIncidentId(), "inc-z017-0003");
        assertEquals(eventOf(r, "INCIDENT_OPENED").getIncidentSeq(), Integer.valueOf(3));
        ZoneLevelBook.Result other = b.onWatch(watch("031"));
        assertEquals(eventOf(other, "EPISODE_OPENED").getEpisodeKey(), "z031-0001");
    }

    // changeSeq and START.

    @Test
    public void firstInputWritesStart() {
        ZoneLevelBook b = book();
        assertEquals(b.plan().getChangeSeq(), 0L);
        ZoneLevelBook.Result first = b.onCeiling(ProvenanceLevel.DETAILED, 7L);
        assertEquals(first.getChanges().size(), 1);
        ZoneLevelChange start = first.getChanges().get(0);
        assertEquals(start.getKind(), "START");
        assertEquals(start.getReason(), "START");
        assertEquals(start.getChangeSeq(), 0L);
        assertEquals(start.getFrom(), "CONTEXT");
        assertEquals(start.getTo(), "CONTEXT");
        assertEquals(start.getCeiling(), "DETAILED");
        assertEquals(start.getRunId(), RUN);
        assertEquals(start.getAt(), 7L);
        assertEquals(first.getPlan().getChangeSeq(), 0L);
        assertTrue(b.onCeiling(ProvenanceLevel.DETAILED, 8L).getChanges().isEmpty());

        ZoneLevelBook w = book();
        ZoneLevelBook.Result firstWatch = w.onWatch(watch("017"));
        assertEquals(firstWatch.getChanges().get(0).getKind(), "START");
        assertEquals(firstWatch.getChanges().get(0).getChangeSeq(), 0L);
        assertEquals(firstWatch.getPlan().getChangeSeq(), 1L);
    }

    @Test
    public void changeSeqGrowsByOnePerChangingInputOnly() {
        ZoneLevelBook b = book();
        long seq = b.onCeiling(ProvenanceLevel.DETAILED, 1L).getPlan().getChangeSeq();
        Object[] inputs = {
                watch("017"), ProvenanceLevel.DETAILED, watch("031"), watch("017"), ProvenanceLevel.SUMMARY,
                ProvenanceLevel.SUMMARY, clean("031"), ProvenanceLevel.DETAILED,
                manualClose("017", "inc-z017-0001", "BURST"), clean("017"),
        };
        boolean[] changes = {true, false, true, false, true, false, true, true, true, false};
        for (int i = 0; i < inputs.length; i++) {
            ZoneLevelBook.Result r = inputs[i] instanceof ProvenanceLevel
                    ? b.onCeiling((ProvenanceLevel) inputs[i], 10L + i)
                    : b.onWatch((ZoneWatchEvent) inputs[i], 10L + i);
            long expected = changes[i] ? seq + 1 : seq;
            assertEquals(r.getPlan().getChangeSeq(), expected, "input " + i);
            for (ZoneLevelChange c : r.getChanges()) {
                assertEquals(c.getChangeSeq(), expected, "record of input " + i);
                assertEquals(c.getAt(), 10L + i);
            }
            for (ZoneBookEvent e : r.getEvents()) {
                assertEquals(e.getChangeSeq(), expected, "event of input " + i);
                assertEquals(e.getAt(), 10L + i);
            }
            seq = expected;
        }
    }

    @Test
    public void initialPlanIsContextWithChangeSeqZero() throws Exception {
        ZoneLevelPlan p = ZoneLevelBook.initialPlan();
        assertEquals(p.getChangeSeq(), 0L);
        assertEquals(p.getCeiling(), "DETAILED");
        assertEquals(p.getDefaultLevel(), "CONTEXT");
        assertTrue(p.getZones().isEmpty());
        assertEquals(json(book().plan()), json(p));
    }

    // Snapshot and restore.

    @Test
    public void snapshotRestoreGivesSamePlanAndSameNextResults() throws Exception {
        ZoneLevelBook a = book(2, Map.of("017", 1), Map.of());
        a.onWatch(watch("017"));
        a.onWatch(watch("031"));
        a.onWatch(watch("044"));
        a.onCeiling(ProvenanceLevel.SUMMARY, 3L);

        ZoneLevelBookState snap = a.snapshot();
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(snap);
        }
        ZoneLevelBookState copy;
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            copy = (ZoneLevelBookState) in.readObject();
        }
        ZoneLevelBookState viaJson = MAPPER.readValue(json(snap), ZoneLevelBookState.class);

        ZoneLevelBook b = book(2, Map.of(), Map.of());
        b.restore(copy);
        ZoneLevelBook c = book(2, Map.of(), Map.of());
        c.restore(viaJson);
        assertEquals(json(b.plan()), json(a.plan()));
        assertEquals(json(c.plan()), json(a.plan()));

        Object[] next = {
                ProvenanceLevel.DETAILED, clean("017"), watch("017"), ProvenanceLevel.NONE,
                manualClose("031", "inc-z031-0001", "COMMS"),
        };
        for (Object in : next) {
            String ra = json(apply(a, in));
            assertEquals(json(apply(b, in)), ra);
            assertEquals(json(apply(c, in)), ra);
        }

        a.onWatch(watch("099"));
        assertNotEquals(json(snap), json(a.snapshot()), "snapshot is a copy, not a live view");
    }

    private static ZoneLevelBook.Result apply(ZoneLevelBook b, Object in) {
        return in instanceof ProvenanceLevel ? b.onCeiling((ProvenanceLevel) in, 50L) : b.onWatch((ZoneWatchEvent) in, 50L);
    }

    @Test
    public void restoredStartedBookWritesNoSecondStart() {
        ZoneLevelBook a = book();
        a.onCeiling(ProvenanceLevel.DETAILED, 1L);
        ZoneLevelBook b = book();
        b.restore(a.snapshot());
        assertTrue(b.onCeiling(ProvenanceLevel.DETAILED, 2L).getChanges().isEmpty());
    }

    @Test
    public void stateHoldsNoIntLevel() {
        for (Class<?> type : new Class<?>[]{ZoneLevelBookState.class, ZoneLevelBookState.WatchedZone.class}) {
            for (Field f : type.getDeclaredFields()) {
                if (f.getName().toLowerCase().contains("level") || f.getName().equals("ceiling")
                        || f.getName().equals("deferred")) {
                    assertEquals(f.getType(), String.class, type.getSimpleName() + "." + f.getName());
                }
            }
        }
    }
}
