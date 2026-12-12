package org.romanmoravskyi.phd.usecases.water.episode;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.java.utils.ParameterTool;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Method, path and body of every store call, answered in process. */
class HttpZoneEpisodeStoreTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** One received request. */
    record Call(String method, String uri, String body) {
    }

    private final List<Call> calls = new ArrayList<>();
    /** "METHOD /path" (no query) -> {status, body}. */
    private final Map<String, Object[]> routes = new HashMap<>();
    private HttpZoneEpisodeStore store;

    @BeforeEach
    void start() {
        // The store's one transport call answered in process: the sandbox has no loopback sockets.
        store = new HttpZoneEpisodeStore(ParameterTool.fromMap(Map.of())) {
            @Override
            protected Response send(String method, String path, String jsonBody, long timeoutMs) {
                calls.add(new Call(method, path, jsonBody));
                String plain = path.contains("?") ? path.substring(0, path.indexOf('?')) : path;
                Object[] route = routes.getOrDefault(method + " " + plain, new Object[]{200, "{}"});
                return new Response((Integer) route[0], (String) route[1]);
            }
        };
        // open() is not called: it builds the HTTP client, which the overridden send never uses.
    }

    private void route(String key, int status, String body) {
        routes.put(key, new Object[]{status, body});
    }

    private Call last() {
        return calls.get(calls.size() - 1);
    }

    @Test
    void countRefreshesThenCountsTheIndexByName() throws Exception {
        route("GET /provenance-detailed-ep-z017-0001/_count", 200, "{\"count\":9,\"_shards\":{\"failed\":0}}");
        assertEquals(9L, store.countIndex("provenance-detailed-ep-z017-0001"));
        assertEquals(2, calls.size());
        assertEquals("POST", calls.get(0).method());
        assertEquals("/provenance-detailed-ep-z017-0001/_refresh", calls.get(0).uri());
        assertEquals("GET", calls.get(1).method());
        assertEquals("/provenance-detailed-ep-z017-0001/_count", calls.get(1).uri());
    }

    @Test
    void missingIndexCountsZero() throws Exception {
        route("POST /provenance-detailed-ep-z017-0001/_refresh", 404, "{\"error\":\"index_not_found\"}");
        assertEquals(0L, store.countIndex("provenance-detailed-ep-z017-0001"));
        route("POST /provenance-detailed-ep-z017-0002/_refresh", 200, "{}");
        route("GET /provenance-detailed-ep-z017-0002/_count", 404, "{}");
        assertEquals(0L, store.countIndex("provenance-detailed-ep-z017-0002"));
    }

    @Test
    void serverErrorThrows() {
        route("POST /provenance-detailed-ep-z017-0001/_refresh", 500, "{}");
        assertThrows(IOException.class, () -> store.countIndex("provenance-detailed-ep-z017-0001"));
        route("PUT /provenance-detailed-ep-z017-0001/_settings", 500, "{}");
        assertThrows(IOException.class, () -> store.blockWrites("provenance-detailed-ep-z017-0001"));
        route("POST /water-incidents/_search", 500, "{}");
        assertThrows(IOException.class, () -> store.openIncidents());
    }

    @Test
    void refreshCoversThePrefix() throws Exception {
        store.refresh();
        assertEquals("POST", last().method());
        assertEquals("/provenance-detailed-ep-*/_refresh?ignore_unavailable=true&allow_no_indices=true", last().uri());
    }

    @Test
    void metaBlockAndMerge() throws Exception {
        Map<String, Object> meta = new LinkedHashMap<>();
        meta.put("episodeKey", "z017-0001");
        store.putMeta("provenance-detailed-ep-z017-0001", meta);
        assertEquals("PUT", last().method());
        assertEquals("/provenance-detailed-ep-z017-0001/_mapping", last().uri());
        assertEquals("{\"_meta\":{\"episodeKey\":\"z017-0001\"}}", last().body());

        store.blockWrites("provenance-detailed-ep-z017-0001");
        assertEquals("PUT", last().method());
        assertEquals("/provenance-detailed-ep-z017-0001/_settings", last().uri());
        assertEquals("{\"index.blocks.write\":true}", last().body());

        store.forceMerge("provenance-detailed-ep-z017-0001");
        assertEquals("POST", last().method());
        assertEquals("/provenance-detailed-ep-z017-0001/_forcemerge?max_num_segments=1", last().uri());
    }

    @Test
    void readsMetaAndBounds() throws Exception {
        route("GET /provenance-detailed-ep-z017-0001/_mapping", 200,
                "{\"provenance-detailed-ep-z017-0001\":{\"mappings\":{\"_meta\":{\"closedBy\":\"CEILING\"}}}}");
        assertEquals("CEILING", store.meta("provenance-detailed-ep-z017-0001").get("closedBy"));
        route("GET /provenance-detailed-ep-z017-0002/_mapping", 404, "{}");
        assertNull(store.meta("provenance-detailed-ep-z017-0002"));

        route("POST /provenance-detailed-ep-z017-0001/_search", 200,
                "{\"aggregations\":{\"first\":{\"value\":60000},\"last\":{\"value\":180000}}}");
        long[] b = store.windowBounds("provenance-detailed-ep-z017-0001");
        assertEquals(60_000L, b[0]);
        assertEquals(180_000L, b[1]);
        assertTrue(last().body().contains("\"min\":{\"field\":\"windowStart\"}"));
    }

    @Test
    void listsUnblockedAndBlockedUnsealedIndices() throws Exception {
        route("GET /provenance-detailed-ep-*/_settings", 200, "{"
                + "\"provenance-detailed-ep-z017-0001\":{\"settings\":{\"index\":{\"blocks\":{\"write\":\"true\"}}}},"
                + "\"provenance-detailed-ep-z017-0002\":{\"settings\":{\"index\":{}}},"
                + "\"provenance-detailed-ep-z031-0001\":{\"settings\":{\"index\":{\"blocks\":{\"write\":\"true\"}}}},"
                + "\"provenance-detailed-ep-4\":{\"settings\":{\"index\":{}}}}");
        route("GET /provenance-detailed-ep-*/_mapping", 200, "{"
                + "\"provenance-detailed-ep-z017-0001\":{\"mappings\":{\"_meta\":{\"sealedAt\":5}}},"
                + "\"provenance-detailed-ep-z031-0001\":{\"mappings\":{\"_meta\":{\"closedBy\":\"CEILING\"}}}}");
        assertEquals(List.of("provenance-detailed-ep-z017-0002"), store.unblockedEpisodeIndices());
        assertEquals("/provenance-detailed-ep-*/_settings?ignore_unavailable=true&allow_no_indices=true", last().uri());
        assertEquals(List.of("provenance-detailed-ep-z031-0001"), store.blockedUnsealedEpisodeIndices());
        assertEquals("/provenance-detailed-ep-*/_mapping?ignore_unavailable=true&allow_no_indices=true", last().uri());
    }

    @Test
    void lastNumbersComeFromNamesDeletionRecordsAndIncidents() throws Exception {
        route("GET /_cat/indices/provenance-*", 200, "["
                + "{\"index\":\"provenance-detailed-ep-z017-0002\"},"
                + "{\"index\":\"provenance-aged-aggregate-ep-z031-0004\"},"
                + "{\"index\":\"provenance-detailed-000007\"},"
                + "{\"index\":\"provenance-summary-000001\"}]");
        route("POST /provenance-tombstones/_search", 200,
                "{\"hits\":{\"hits\":[{\"_source\":{\"episodeKey\":\"z017-0005\"}}]}}");
        route("POST /water-incidents/_search", 200, "{\"hits\":{\"hits\":["
                + "{\"_source\":{\"zoneId\":\"044\",\"incidentSeq\":3,\"episodes\":[{\"episodeKey\":\"z044-0006\"}]}},"
                + "{\"_source\":{\"zoneId\":\"017\",\"incidentSeq\":2,\"episodes\":[]}}]}}");
        Map<String, Integer> episodes = store.maxEpisodeSeqByZone();
        assertEquals(Map.of("017", 5, "031", 4, "044", 6), episodes);
        assertTrue(calls.stream().anyMatch(c -> c.uri().equals(
                "/_cat/indices/provenance-*?format=json&h=index&expand_wildcards=all")));

        assertEquals(Map.of("044", 3, "017", 2), store.maxIncidentSeqByZone());
        assertEquals("/water-incidents/_search?ignore_unavailable=true", last().uri());
    }

    @Test
    void emptyStoreGivesEmptyMaps() throws Exception {
        route("GET /_cat/indices/provenance-*", 200, "[]");
        route("POST /provenance-tombstones/_search", 404, "{}");
        route("POST /water-incidents/_search", 404, "{}");
        assertTrue(store.maxEpisodeSeqByZone().isEmpty());
        assertTrue(store.maxIncidentSeqByZone().isEmpty());
        assertTrue(store.openIncidents().isEmpty());
    }

    @Test
    void writesAndReadsIncidents() throws Exception {
        IncidentRecord r = new IncidentRecord();
        r.setIncidentId("inc-z017-0001");
        r.setZoneId("017");
        r.setStatus(IncidentRecord.STATUS_OPEN);
        store.putIncident(r);
        assertEquals("PUT", last().method());
        assertEquals("/water-incidents/_doc/inc-z017-0001?refresh=true", last().uri());
        JsonNode body = MAPPER.readTree(last().body());
        assertEquals("inc-z017-0001", body.path("incidentId").asText());
        assertEquals("OPEN", body.path("status").asText());

        route("POST /water-incidents/_search", 200,
                "{\"hits\":{\"hits\":[{\"_source\":" + MAPPER.writeValueAsString(r) + "}]}}");
        List<IncidentRecord> open = store.openIncidents();
        assertEquals(1, open.size());
        assertEquals("inc-z017-0001", open.get(0).getIncidentId());
        assertEquals("{\"size\":10000,\"query\":{\"term\":{\"status\":\"OPEN\"}}}", last().body());
    }

    @Test
    void logNeverThrows() {
        route("PUT /episode-seal-log/_doc/run1-seal-z017-0001", 500, "{}");
        store.log("run1-seal-z017-0001", Map.of("type", "seal"));
        assertEquals("PUT", last().method());
        assertEquals("/episode-seal-log/_doc/run1-seal-z017-0001", last().uri());
    }
}
