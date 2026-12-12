package org.romanmoravskyi.phd.usecases.backpressureprovenance.source;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Reads the saturation of the monitored operator vertices from the Flink JobManager REST API.
 *
 * <p>Single responsibility: HTTP + JSON parsing &rarr; {@link OperatorSaturation}. The control policy
 * (hot/cool counters, level transitions) lives in {@link BackpressureControlSourceReader}; this client
 * only returns numbers.
 *
 * <p>Resolution and read sequence (each poll):
 * <ol>
 *   <li>{@code GET /jobs/overview} &rarr; the RUNNING job whose {@code name} contains the job-name needle
 *       (the {@code job.type}, e.g. {@code backpressure-provenance}); falls back to the sole RUNNING job when
 *       the needle is empty or only one job is running. This prevents pinning a sibling study's job during a
 *       side-by-side run, where every job type shares the same operator names (cached).</li>
 *   <li>{@code GET /jobs/{jid}} &rarr; the probe set (cached), per {@link ProbeScope}:
 *       <ul>
 *         <li>{@link ProbeScope#NON_TERMINAL} (default) &rarr; every vertex that some other node consumes,
 *             derived structurally from the job {@code plan}'s node {@code inputs}, minus the excluded needles.
 *             A terminal vertex has no output network buffers and so reads {@code 0.000} by construction.</li>
 *         <li>{@link ProbeScope#SINGLE} &rarr; the one vertex whose name contains
 *             {@code control.target.operator.name}.</li>
 *       </ul></li>
 *   <li>For <b>each</b> probed vertex: <b>primary:</b> {@code GET /jobs/{jid}/vertices/{vid}/backpressure}
 *       &rarr; {@code max(ratio)} across subtasks (worst subtask drives the decision); Flink 1.19 uses the
 *       hyphenated key {@code backpressure-level}, while the per-subtask {@code ratio}/{@code busyRatio}/
 *       {@code idleRatio} names are as written. <b>Fallback:</b>
 *       {@code GET /jobs/{jid}/vertices/{vid}/subtasks/metrics?get=…&agg=max} &rarr;
 *       {@code saturation = backPressuredTimeMsPerSecond / 1000}.</li>
 *   <li>The reading with the <b>highest</b> saturation wins, and carries the name of the vertex it came from.</li>
 * </ol>
 *
 * <p>{@link #poll()} never throws: on any error it drops its caches and returns {@code null}, and the caller
 * reuses its previous reading. The HTTP calls carry a short request timeout so a slow JobManager cannot stall
 * the poll cycle.
 */
public class FlinkRestMetricsClient {

    private static final Logger LOG = LoggerFactory.getLogger(FlinkRestMetricsClient.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** A vertex in the probe set. */
    public record VertexRef(String id, String name) {}

    private final String baseUrl;            // http://host:port
    private final String targetOperatorName; // SINGLE scope: the vertex to probe
    private final String jobNameNeedle;      // disambiguates our job among RUNNING jobs (e.g. the job.type)
    private final ProbeScope scope;
    private final List<String> excludeNeedles; // NON_TERMINAL scope: vertex names to leave out of the probe set
    private final Duration requestTimeout;
    private final HttpClient http;

    // caches (re-resolved on failure)
    private volatile String jobId;
    private volatile List<VertexRef> probeSet;

    public FlinkRestMetricsClient(String address,
                                  int port,
                                  String targetOperatorName,
                                  String jobNameNeedle,
                                  ProbeScope scope,
                                  List<String> excludeNeedles,
                                  Duration requestTimeout) {
        this.baseUrl = "http://" + address + ":" + port;
        this.targetOperatorName = targetOperatorName;
        this.jobNameNeedle = jobNameNeedle;
        this.scope = scope == null ? ProbeScope.NON_TERMINAL : scope;
        this.excludeNeedles = excludeNeedles == null ? List.of() : List.copyOf(excludeNeedles);
        this.requestTimeout = requestTimeout;
        this.http = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(requestTimeout)
                .build();
    }

    /** Splits a comma-separated config value into name needles (blank entries dropped). */
    public static List<String> parseNeedles(String csv) {
        if (csv == null || csv.isBlank()) {
            return List.of();
        }
        return Arrays.stream(csv.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
    }

    /**
     * @return the highest saturation reading across the probe set, or {@code null} if nothing could be read
     *         this cycle (the caller then reuses its previous reading).
     */
    public OperatorSaturation poll() {
        try {
            String jid = resolveJobId();
            if (jid == null) {
                return null; // job not RUNNING yet -> stay on the safe default
            }

            List<VertexRef> vertices = resolveProbeSet(jid);
            if (vertices.isEmpty()) {
                return null;
            }

            OperatorSaturation worst = null;
            for (VertexRef vertex : vertices) {
                OperatorSaturation reading = readBackpressure(jid, vertex.id());
                if (reading == null) {
                    reading = readMetrics(jid, vertex.id()); // alternative endpoint if backpressure is unavailable
                }
                if (reading == null) {
                    continue;
                }
                reading = reading.withVertexName(vertex.name());
                if (worst == null || reading.saturation() > worst.saturation()) {
                    worst = reading;
                }
            }

            if (worst == null) {
                // vertices resolved but none gave anything usable: drop caches so a restarted/changed job is re-discovered
                jobId = null;
                probeSet = null;
            }
            return worst;
        } catch (Exception e) {
            LOG.debug("Flink REST poll failed, will re-resolve next cycle: {}", e.toString());
            jobId = null;
            probeSet = null;
            return null;
        }
    }

    // --- resolution --------------------------------------------------------------------------------------------

    private String resolveJobId() throws Exception {
        String cached = jobId;
        if (cached != null) {
            return cached;
        }
        String body = get("/jobs/overview");
        if (body == null) {
            return null;
        }
        String resolved = parseRunningJobId(body, jobNameNeedle);
        if (resolved != null) {
            LOG.info("Resolved RUNNING job id {} (needle='{}')", resolved, jobNameNeedle);
        }
        jobId = resolved;
        return resolved;
    }

    private List<VertexRef> resolveProbeSet(String jid) throws Exception {
        List<VertexRef> cached = probeSet;
        if (cached != null && !cached.isEmpty()) {
            return cached;
        }
        String body = get("/jobs/" + jid);
        if (body == null) {
            jobId = null; // job vanished; re-resolve from /jobs/overview next cycle
            return List.of();
        }

        List<VertexRef> resolved = scope == ProbeScope.SINGLE
                ? parseNamedVertex(body, targetOperatorName)
                : parseNonTerminalVertices(body, excludeNeedles);

        if (resolved.isEmpty()) {
            LOG.warn("Probe set empty in job {} (scope={}, target='{}'); will re-resolve next cycle",
                    jid, scope, targetOperatorName);
            jobId = null; // possibly the wrong/stale job was picked; start over
            return List.of();
        }

        LOG.info("Probing {} vertex/vertices (scope={}): {}", resolved.size(), scope,
                resolved.stream().map(VertexRef::name).toList());
        probeSet = resolved;
        return resolved;
    }

    private OperatorSaturation readBackpressure(String jid, String vid) throws Exception {
        String body = get("/jobs/" + jid + "/vertices/" + vid + "/backpressure");
        if (body == null) {
            return null;
        }
        return parseBackpressure(body);
    }

    private OperatorSaturation readMetrics(String jid, String vid) throws Exception {
        String body = get("/jobs/" + jid + "/vertices/" + vid
                + "/subtasks/metrics?get=busyTimeMsPerSecond,backPressuredTimeMsPerSecond,idleTimeMsPerSecond&agg=max");
        if (body == null) {
            return null;
        }
        return parseMetrics(body);
    }

    private String get(String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + path))
                .timeout(requestTimeout)
                .header("Accept", "application/json")
                .GET()
                .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() / 100 != 2) {
            LOG.debug("GET {} -> HTTP {}", path, response.statusCode());
            return null;
        }
        return response.body();
    }

    // --- parsing (package-private + static so it can be unit-tested against captured JSON) -----------------------

    /**
     * Pick our RUNNING job from {@code GET /jobs/overview} (fields {@code jid}, {@code name}, {@code state}).
     * When {@code needle} is set, prefer the RUNNING job whose name contains it (so a sibling study's job is not
     * pinned during a side-by-side run); fall back to the sole RUNNING job when the needle is empty or exactly one
     * job is running; otherwise return {@code null} rather than guess.
     */
    static String parseRunningJobId(String json, String needle) throws Exception {
        JsonNode jobs = MAPPER.readTree(json).path("jobs");
        if (!jobs.isArray()) {
            return null;
        }
        String soleRunningJid = null;
        int runningCount = 0;
        boolean hasNeedle = needle != null && !needle.isEmpty();
        for (JsonNode job : jobs) {
            if (!"RUNNING".equals(job.path("state").asText(""))) {
                continue;
            }
            String jid = job.path("jid").asText(null);
            if (jid == null) {
                continue;
            }
            runningCount++;
            soleRunningJid = jid;
            if (hasNeedle && job.path("name").asText("").contains(needle)) {
                return jid; // exact match -> our job
            }
        }
        if (runningCount == 0) {
            return null; // nothing RUNNING yet
        }
        if (!hasNeedle || runningCount == 1) {
            return soleRunningJid; // unambiguous (or no needle to disambiguate with)
        }
        return null; // multiple RUNNING jobs and none matched the needle -> do not guess
    }

    /** SINGLE scope: the one vertex whose name contains {@code needle}, as a (possibly empty) probe set. */
    static List<VertexRef> parseNamedVertex(String json, String needle) throws Exception {
        JsonNode vertices = MAPPER.readTree(json).path("vertices");
        if (vertices.isArray()) {
            for (JsonNode vertex : vertices) {
                String name = vertex.path("name").asText("");
                String id = vertex.path("id").asText(null);
                if (id != null && name.contains(needle)) {
                    return List.of(new VertexRef(id, name));
                }
            }
        }
        return List.of();
    }

    /**
     * NON_TERMINAL scope: every vertex that some other node consumes, minus the excluded needles.
     *
     * <p>Derived structurally rather than by name: {@code GET /jobs/{jid}} carries a {@code plan.nodes[]} array
     * in which each node lists its {@code inputs[].id}. A vertex id that appears in <i>some</i> node's inputs has
     * a downstream consumer, hence output network buffers, hence a meaningful backpressure ratio. A vertex id
     * that appears in none is terminal (window + sinks here) and reads {@code 0.000} by construction: probing it
     * would only dilute the {@code max()}.
     */
    static List<VertexRef> parseNonTerminalVertices(String json, List<String> excludeNeedles) throws Exception {
        JsonNode root = MAPPER.readTree(json);
        JsonNode vertices = root.path("vertices");
        JsonNode nodes = root.path("plan").path("nodes");
        if (!vertices.isArray() || !nodes.isArray()) {
            return List.of();
        }

        Set<String> consumed = new HashSet<>();
        for (JsonNode node : nodes) {
            for (JsonNode input : node.path("inputs")) {
                String id = input.path("id").asText(null);
                if (id != null) {
                    consumed.add(id);
                }
            }
        }
        if (consumed.isEmpty()) {
            return List.of(); // no plan edges -> cannot tell terminal from non-terminal; caller re-resolves
        }

        List<String> excludes = excludeNeedles == null ? List.of() : excludeNeedles;
        List<VertexRef> probes = new ArrayList<>();
        for (JsonNode vertex : vertices) {
            String id = vertex.path("id").asText(null);
            String name = vertex.path("name").asText("");
            if (id == null || !consumed.contains(id)) {
                continue; // terminal
            }
            if (excludes.stream().anyMatch(name::contains)) {
                continue;
            }
            probes.add(new VertexRef(id, name));
        }
        return probes;
    }

    static OperatorSaturation parseBackpressure(String json) throws Exception {
        JsonNode subtasks = MAPPER.readTree(json).path("subtasks");
        if (!subtasks.isArray() || subtasks.isEmpty()) {
            return null;
        }
        double maxRatio = Double.NaN, maxBusy = Double.NaN, maxIdle = Double.NaN;
        for (JsonNode subtask : subtasks) {
            if (subtask.has("ratio")) {
                maxRatio = nanMax(maxRatio, subtask.path("ratio").asDouble());
            }
            if (subtask.has("busyRatio")) {
                maxBusy = nanMax(maxBusy, subtask.path("busyRatio").asDouble());
            }
            if (subtask.has("idleRatio")) {
                maxIdle = nanMax(maxIdle, subtask.path("idleRatio").asDouble());
            }
        }
        if (Double.isNaN(maxRatio)) {
            return null; // no usable backpressure ratio -> let the caller try the metrics endpoint
        }
        return new OperatorSaturation(clamp01(maxRatio), clamp01OrNaN(maxBusy), clamp01OrNaN(maxIdle));
    }

    static OperatorSaturation parseMetrics(String json) throws Exception {
        JsonNode metrics = MAPPER.readTree(json);
        if (!metrics.isArray() || metrics.isEmpty()) {
            return null;
        }
        double busy = Double.NaN, backPressured = Double.NaN, idle = Double.NaN;
        for (JsonNode metric : metrics) {
            String id = metric.path("id").asText("");
            double value = metric.path("max").asDouble(Double.NaN);
            switch (id) {
                case "busyTimeMsPerSecond" -> busy = value;
                case "backPressuredTimeMsPerSecond" -> backPressured = value;
                case "idleTimeMsPerSecond" -> idle = value;
                default -> { /* ignore */ }
            }
        }
        if (Double.isNaN(backPressured)) {
            return null; // cannot derive the canonical saturation without backpressure time
        }
        return new OperatorSaturation(
                clamp01(backPressured / 1000.0),
                Double.isNaN(busy) ? Double.NaN : clamp01(busy / 1000.0),
                Double.isNaN(idle) ? Double.NaN : clamp01(idle / 1000.0));
    }

    private static double nanMax(double a, double b) {
        if (Double.isNaN(a)) return b;
        if (Double.isNaN(b)) return a;
        return Math.max(a, b);
    }

    private static double clamp01(double v) {
        if (Double.isNaN(v) || v < 0.0) return 0.0;
        return Math.min(1.0, v);
    }

    private static double clamp01OrNaN(double v) {
        return Double.isNaN(v) ? Double.NaN : clamp01(v);
    }
}
