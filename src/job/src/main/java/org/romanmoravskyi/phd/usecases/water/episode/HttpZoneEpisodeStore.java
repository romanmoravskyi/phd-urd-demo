package org.romanmoravskyi.phd.usecases.water.episode;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.java.utils.ParameterTool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Serializable;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * OpenSearch REST implementation of {@link ZoneEpisodeStore}. Derived from {@code HttpEpisodeStore} of the
 * episode-seal job: the client, {@code send}, {@code ok}, {@code log}, {@code windowBounds}, {@code putMeta},
 * the write block and the merge are copied; the count by index name, the incident calls and the scans for the
 * start of a new submission are new.
 *
 * <p>Parameters: {@code lifecycle.opensearch.hostname}/{@code .port} (else {@code sink.opensearch.*}),
 * {@code episode.seal.index.prefix} (default {@code provenance-detailed-ep-}), {@code episode.seal.incidents.index}
 * (default {@code water-incidents}), {@code episode.seal.log.index}, {@code episode.seal.request.timeout.ms},
 * {@code episode.seal.merge.timeout.ms}.
 */
public class HttpZoneEpisodeStore implements ZoneEpisodeStore {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(HttpZoneEpisodeStore.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** Deletion records (contract 7.8), {@code _id} = {@code episodeKey}. */
    public static final String TOMBSTONES_INDEX = "provenance-tombstones";
    private static final int MAX_DOCS = 10_000;

    private final String baseUrl;
    private final String prefix;
    private final String incidentsIndex;
    private final String logIndex;
    private final long requestTimeoutMs;
    private final long mergeTimeoutMs;

    private transient HttpClient http;

    public HttpZoneEpisodeStore(ParameterTool p) {
        // demo: lifecycle.opensearch.* first, so the store calls go to OpenSearch directly and not through the
        // demo: slowed sink path (Toxiproxy); without them the sink keys apply, as copied.
        this.baseUrl = "http://" + p.get("lifecycle.opensearch.hostname", p.get("sink.opensearch.hostname", "localhost"))
                + ":" + p.getInt("lifecycle.opensearch.port", p.getInt("sink.opensearch.port", 9200));
        // demo: an index per zone episode, named by its key; no alias.
        this.prefix = p.get("episode.seal.index.prefix", EpisodeKeys.DETAILED_PREFIX);
        this.incidentsIndex = p.get("episode.seal.incidents.index", "water-incidents");
        this.logIndex = p.get("episode.seal.log.index", "episode-seal-log");
        this.requestTimeoutMs = p.getLong("episode.seal.request.timeout.ms", 10_000L);
        this.mergeTimeoutMs = p.getLong("episode.seal.merge.timeout.ms", 30_000L);
    }

    @Override
    public void open() {
        http = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofMillis(requestTimeoutMs))
                .build();
    }

    @Override
    public void refresh() throws Exception {
        String pattern = prefix + "*";
        ok(send("POST", "/" + pattern + "/_refresh?ignore_unavailable=true&allow_no_indices=true", null, requestTimeoutMs),
                "refresh " + pattern);
    }

    // demo: count of one index by name; a missing index (deleted by the operator or by aging) counts 0.
    @Override
    public long countIndex(String index) throws Exception {
        Response r = send("POST", "/" + index + "/_refresh", null, requestTimeoutMs);
        if (r.status() == 404) {
            return 0L;
        }
        ok(r, "refresh " + index);
        r = send("GET", "/" + index + "/_count", null, requestTimeoutMs);
        if (r.status() == 404) {
            return 0L;
        }
        ok(r, "count " + index);
        JsonNode root = MAPPER.readTree(r.body());
        if (root.path("_shards").path("failed").asInt(0) > 0) {
            throw new IOException("count " + index + ": shard failures: " + root.path("_shards"));
        }
        return root.path("count").asLong();
    }

    @Override
    public long[] windowBounds(String index) throws Exception {
        String body = "{\"size\":0,\"aggs\":{\"first\":{\"min\":{\"field\":\"windowStart\"}},"
                + "\"last\":{\"max\":{\"field\":\"windowEnd\"}}}}";
        Response r = send("POST", "/" + index + "/_search", body, requestTimeoutMs);
        // demo: a missing index has no bounds.
        if (r.status() == 404) {
            return null;
        }
        ok(r, "window bounds " + index);
        JsonNode aggs = MAPPER.readTree(r.body()).path("aggregations");
        JsonNode first = aggs.path("first").path("value");
        JsonNode last = aggs.path("last").path("value");
        if (first.isNull() || first.isMissingNode() || last.isNull() || last.isMissingNode()) {
            return null;
        }
        return new long[]{first.asLong(), last.asLong()};
    }

    @Override
    public Map<String, Object> meta(String index) throws Exception {
        Response r = send("GET", "/" + index + "/_mapping", null, requestTimeoutMs);
        if (r.status() == 404) {
            return null;
        }
        ok(r, "mapping " + index);
        JsonNode meta = MAPPER.readTree(r.body()).path(index).path("mappings").path("_meta");
        if (!meta.isObject()) {
            return null;
        }
        return MAPPER.convertValue(meta, new TypeReference<LinkedHashMap<String, Object>>() {
        });
    }

    @Override
    public void putMeta(String index, Map<String, Object> meta) throws Exception {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("_meta", meta);
        ok(send("PUT", "/" + index + "/_mapping", MAPPER.writeValueAsString(body), requestTimeoutMs), "_meta " + index);
    }

    @Override
    public void blockWrites(String index) throws Exception {
        ok(send("PUT", "/" + index + "/_settings", "{\"index.blocks.write\":true}", requestTimeoutMs),
                "write block " + index);
    }

    @Override
    public void forceMerge(String index) throws Exception {
        try {
            ok(send("POST", "/" + index + "/_forcemerge?max_num_segments=1", null, mergeTimeoutMs), "forcemerge " + index);
        } catch (HttpTimeoutException e) {
            // The merge continues server-side.
            LOG.warn("forcemerge of '{}' not confirmed within {} ms (continues server-side)", index, mergeTimeoutMs);
        }
    }

    @Override
    public List<String> unblockedEpisodeIndices() throws Exception {
        List<String> out = new ArrayList<>();
        for (Map.Entry<String, Boolean> e : writeBlocks().entrySet()) {
            if (!e.getValue()) {
                out.add(e.getKey());
            }
        }
        return out;
    }

    @Override
    public List<String> blockedUnsealedEpisodeIndices() throws Exception {
        List<String> blocked = new ArrayList<>();
        for (Map.Entry<String, Boolean> e : writeBlocks().entrySet()) {
            if (e.getValue()) {
                blocked.add(e.getKey());
            }
        }
        if (blocked.isEmpty()) {
            return blocked;
        }
        String pattern = prefix + "*";
        Response r = send("GET", "/" + pattern + "/_mapping?ignore_unavailable=true&allow_no_indices=true",
                null, requestTimeoutMs);
        ok(r, "mapping " + pattern);
        JsonNode root = MAPPER.readTree(r.body());
        List<String> out = new ArrayList<>();
        for (String index : blocked) {
            JsonNode sealedAt = root.path(index).path("mappings").path("_meta").path("sealedAt");
            if (sealedAt.isMissingNode() || sealedAt.isNull()) {
                out.add(index);
            }
        }
        return out;
    }

    /** Detailed zone episode index -> write block, sorted by name. */
    private Map<String, Boolean> writeBlocks() throws Exception {
        String pattern = prefix + "*";
        Response r = send("GET", "/" + pattern + "/_settings?ignore_unavailable=true&allow_no_indices=true",
                null, requestTimeoutMs);
        ok(r, "settings " + pattern);
        JsonNode root = MAPPER.readTree(r.body());
        Map<String, Boolean> out = new TreeMap<>();
        Iterator<String> names = root.fieldNames();
        while (names.hasNext()) {
            String index = names.next();
            if (!isEpisodeIndex(index)) {
                continue;
            }
            JsonNode block = root.path(index).path("settings").path("index").path("blocks").path("write");
            out.put(index, "true".equalsIgnoreCase(block.asText("false")));
        }
        return out;
    }

    private boolean isEpisodeIndex(String index) {
        return index.startsWith(prefix) && EpisodeKeys.parseKey(index.substring(prefix.length())) != null;
    }

    @Override
    public Map<String, Integer> maxEpisodeSeqByZone() throws Exception {
        Map<String, Integer> out = new TreeMap<>();
        Response r = send("GET", "/_cat/indices/provenance-*?format=json&h=index&expand_wildcards=all",
                null, requestTimeoutMs);
        if (r.status() != 404) {
            ok(r, "list provenance-*");
            for (JsonNode n : MAPPER.readTree(r.body())) {
                String index = n.path("index").asText();
                EpisodeKeys.Parsed p = EpisodeKeys.parseIndex(index);
                if (p == null && isEpisodeIndex(index)) {
                    p = EpisodeKeys.parseKey(index.substring(prefix.length()));
                }
                put(out, p);
            }
        }
        for (JsonNode hit : search(TOMBSTONES_INDEX, "{\"size\":" + MAX_DOCS + ",\"_source\":[\"episodeKey\"]}")) {
            put(out, EpisodeKeys.parseKey(hit.path("_source").path("episodeKey").asText(null)));
        }
        for (JsonNode hit : search(incidentsIndex, "{\"size\":" + MAX_DOCS + ",\"_source\":[\"episodes\"]}")) {
            for (JsonNode e : hit.path("_source").path("episodes")) {
                put(out, EpisodeKeys.parseKey(e.path("episodeKey").asText(null)));
            }
        }
        return out;
    }

    private static void put(Map<String, Integer> out, EpisodeKeys.Parsed p) {
        if (p != null) {
            out.merge(p.getZoneId(), p.getEpisodeSeq(), Math::max);
        }
    }

    @Override
    public Map<String, Integer> maxIncidentSeqByZone() throws Exception {
        Map<String, Integer> out = new TreeMap<>();
        for (JsonNode hit : search(incidentsIndex, "{\"size\":" + MAX_DOCS + ",\"_source\":[\"zoneId\",\"incidentSeq\"]}")) {
            JsonNode s = hit.path("_source");
            String zone = s.path("zoneId").asText(null);
            if (zone != null && s.path("incidentSeq").isNumber()) {
                out.merge(zone, s.path("incidentSeq").asInt(), Math::max);
            }
        }
        return out;
    }

    @Override
    public void putIncident(IncidentRecord incident) throws Exception {
        String id = URLEncoder.encode(incident.getIncidentId(), StandardCharsets.UTF_8);
        ok(send("PUT", "/" + incidentsIndex + "/_doc/" + id + "?refresh=true", MAPPER.writeValueAsString(incident),
                requestTimeoutMs), "incident " + incident.getIncidentId());
    }

    @Override
    public List<IncidentRecord> openIncidents() throws Exception {
        List<IncidentRecord> out = new ArrayList<>();
        String body = "{\"size\":" + MAX_DOCS + ",\"query\":{\"term\":{\"status\":\"" + IncidentRecord.STATUS_OPEN + "\"}}}";
        for (JsonNode hit : search(incidentsIndex, body)) {
            out.add(MAPPER.treeToValue(hit.path("_source"), IncidentRecord.class));
        }
        return out;
    }

    /** Hits of a search; a missing index gives none. */
    private List<JsonNode> search(String index, String body) throws Exception {
        Response r = send("POST", "/" + index + "/_search?ignore_unavailable=true", body, requestTimeoutMs);
        List<JsonNode> out = new ArrayList<>();
        if (r.status() == 404) {
            return out;
        }
        ok(r, "search " + index);
        for (JsonNode hit : MAPPER.readTree(r.body()).path("hits").path("hits")) {
            out.add(hit);
        }
        return out;
    }

    @Override
    public void log(String id, Map<String, Object> document) {
        try {
            String json = MAPPER.writeValueAsString(document);
            Response r = send("PUT", "/" + logIndex + "/_doc/" + URLEncoder.encode(id, StandardCharsets.UTF_8),
                    json, requestTimeoutMs);
            if (r.status() / 100 != 2) {
                LOG.warn("seal log write {} -> HTTP {}: {}", id, r.status(), r.body());
            }
        } catch (Exception e) {
            LOG.warn("seal log write {} failed: {}", id, e.toString());
        }
    }

    /** Status and body of one call. */
    // demo: a plain pair instead of HttpResponse, so tests can answer without a socket.
    public record Response(int status, String body) implements Serializable {
    }

    private static void ok(Response r, String what) throws IOException {
        if (r == null || r.status() / 100 != 2) {
            throw new IOException(what + " -> HTTP " + (r == null ? "n/a" : r.status() + ": " + r.body()));
        }
    }

    // demo: the one call that reaches OpenSearch; tests override it.
    protected Response send(String method, String path, String jsonBody, long timeoutMs) throws Exception {
        if (http == null) {
            open();
        }
        HttpRequest.Builder b = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + path))
                .timeout(Duration.ofMillis(timeoutMs))
                .header("Accept", "application/json");
        if (jsonBody != null) {
            b.header("Content-Type", "application/json")
                    .method(method, HttpRequest.BodyPublishers.ofString(jsonBody, StandardCharsets.UTF_8));
        } else {
            b.method(method, HttpRequest.BodyPublishers.noBody());
        }
        HttpResponse<String> response = http.send(b.build(), HttpResponse.BodyHandlers.ofString());
        return new Response(response.statusCode(), response.body());
    }
}
