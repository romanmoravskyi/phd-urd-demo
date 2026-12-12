package org.romanmoravskyi.phd.usecases.water.episode;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The JSON of the incident document has exactly the fields of contract 7.7; the report counts missing keys as 0. */
class IncidentRecordJsonTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static List<String> names(JsonNode node) {
        List<String> out = new ArrayList<>();
        node.fieldNames().forEachRemaining(out::add);
        return out;
    }

    @Test
    void fieldNamesAreExactlyContract77() throws Exception {
        IncidentRecord r = new IncidentRecord();
        r.setIncidentId("inc-z017-0001");
        r.setZoneId("017");
        r.setIncidentSeq(1);
        r.setStatus(IncidentRecord.STATUS_OPEN);
        IncidentRecord.Episode e = new IncidentRecord.Episode();
        e.setEpisodeKey("z017-0001");
        e.setEpisodeSeq(1);
        r.getEpisodes().add(e);

        JsonNode json = MAPPER.readTree(MAPPER.writeValueAsString(r));
        assertEquals(List.of("incidentId", "zoneId", "districtId", "incidentSeq", "status", "cause", "openedAt",
                "closedAt", "closedBy", "closeReason", "deferred", "episodes", "updatedAt", "changeSeq"), names(json));
        assertEquals(List.of("episodeKey", "episodeSeq", "index", "startedAt", "endedAt", "closedBy", "closedByLevel"),
                names(json.path("episodes").get(0)));
        assertTrue(json.path("deferred").isNull());
    }

    @Test
    void roundTrips() throws Exception {
        IncidentRecord r = new IncidentRecord();
        r.setIncidentId("inc-z031-0002");
        r.setStatus(IncidentRecord.STATUS_CLOSED);
        r.setClosedAt(5L);
        r.setDeferred("CEILING");
        IncidentRecord back = MAPPER.readValue(MAPPER.writeValueAsString(r), IncidentRecord.class);
        assertEquals("inc-z031-0002", back.getIncidentId());
        assertEquals(5L, back.getClosedAt());
        assertEquals("CEILING", back.getDeferred());
    }

    @Test
    void reportCountsAMissingKeyAsZero() {
        HashMap<String, Long> counts = new HashMap<>(Map.of("z017-0001", 9L));
        ZoneEpisodeReport report = new ZoneEpisodeReport(0, 1, 4L, 60_000L, 60_001L, counts);
        assertEquals(9L, report.count("z017-0001"));
        assertEquals(0L, report.count("z031-0001"));
    }
}
